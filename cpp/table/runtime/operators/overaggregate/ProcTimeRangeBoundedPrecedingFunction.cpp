/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * omnistream is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan
 * PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *         http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY
 * KIND, EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 */

#include "ProcTimeRangeBoundedPrecedingFunction.h"

#include <climits>
#include <regex>
#include <utility>

#include "runtime/generated/function/CountFunction.h"
#include "runtime/generated/function/MinMaxFunction.h"
#include "runtime/generated/function/SumFunction.h"
#include "runtime/dataview/PerKeyStateDataViewStore.h"
#include "core/typeutils/LongSerializer.h"
#include "table/typeutils/BinaryRowDataListSerializer.h"
#include "table/typeutils/RowDataSerializer.h"
#include "table/data/binary/StringUtf8Utils.h"

namespace {

const char* const PROCESS_FUNCTION_NAME = "ProcTimeRangeBoundedPrecedingFunction";

// Same shape as ProcTimeUnboundedPrecedingFunction: restricted to the v1
// over-aggregate whitelist SUM / SUM0 / COUNT. MAX / MIN are parsed but
// rejected in parseDescription (CONSTRUCTION time, where the AVG/whitelist
// check lives): MinMaxFunction::retract is a no-op and this bounded window
// retracts evicted buckets, so they would silently compute a stale max/min
// after eviction (2026-11-25 review; no MinMax-retract development plan).
std::string extractAggName(const std::string& input)
{
    std::regex aggRegex(R"((MAX|COUNT|SUM|MIN))", std::regex_constants::icase);
    std::smatch match;
    if (std::regex_search(input, match, aggRegex)) {
        return match.str();
    }
    return "NONE";
}

struct OverAggCallMeta {
    int aggFuncIndex = -1;
    std::string aggTypeStr;
    std::string aggType;
    int filterIndex = -1;
    int aggIndex = -1; // -1: COUNT(*)
    std::vector<int> argIndexes;
    std::string aggDataType;
};

} // namespace

ProcTimeRangeBoundedPrecedingFunction::ProcTimeRangeBoundedPrecedingFunction(
    long stateRetentionTime, const nlohmann::json& config)
    : stateRetentionTime(stateRetentionTime)
{
    parseDescription(config);

    accumulatorArity = static_cast<int>(accTypes.size());
    aggValueArity = static_cast<int>(aggValueTypes.size());

    // Partition key selector over the grouping columns (empty grouping = one
    // global partition; the selector then produces an empty key row).
    std::vector<int32_t> keyedTypes;
    for (int index : groupingIndices) {
        if (index < 0 || index >= static_cast<int>(inputTypes.size())) {
            throw std::runtime_error(
                "ProcTimeRangeBoundedPrecedingFunction: grouping index out of range: " + std::to_string(index));
        }
        keyedTypes.push_back(LogicalType::flinkTypeToOmniTypeId(inputTypes[index]));
    }
    groupByKeySelector = new KeySelector<RowData*>(keyedTypes, groupingIndices);
}

ProcTimeRangeBoundedPrecedingFunction::~ProcTimeRangeBoundedPrecedingFunction()
{
    for (auto* func : functions) {
        delete func;
    }
    for (auto* row : collectedRows) {
        delete row;
    }
    for (auto* value : collectedAggValues) {
        delete value;
    }
    // 2026-11-26 检视项2: timer-registered key rows -- raw pointers the timer
    // service never deletes. Freed here, once nothing can fire any more
    // (TimerHeapInternalTimer destructors never dereference RowData* keys).
    for (auto* keyRow : timerKeyCopies_) {
        delete keyRow;
    }
    delete groupByKeySelector;
    delete resultRow;
    delete reuseAggValue;
}

void ProcTimeRangeBoundedPrecedingFunction::parseDescription(const nlohmann::json& config)
{
    // Defense in depth: the factory only routes here for this very name; a
    // mismatching description must fail fast instead of mis-executing.
    if (!config.contains("processFunction") ||
        config["processFunction"].get<std::string>() != PROCESS_FUNCTION_NAME) {
        throw std::runtime_error(
            "ProcTimeRangeBoundedPrecedingFunction: description processFunction mismatch: " + config.dump());
    }

    // RANGE BETWEEN <interval> PRECEDING: the boundary is a duration in
    // milliseconds (Java precedingTimeBoundary), NOT a row count.
    if (!config.contains("precedingTimeBoundary") || !config["precedingTimeBoundary"].is_number_integer()) {
        throw std::runtime_error("ProcTimeRangeBoundedPrecedingFunction: missing or invalid precedingTimeBoundary");
    }
    precedingTimeBoundary = config["precedingTimeBoundary"].get<long>();
    if (precedingTimeBoundary <= 0) {
        throw std::runtime_error(
            "ProcTimeRangeBoundedPrecedingFunction: precedingTimeBoundary must be positive, got " +
            std::to_string(precedingTimeBoundary));
    }

    if (!config.contains("inputTypes") || !config["inputTypes"].is_array() || config["inputTypes"].empty()) {
        throw std::runtime_error("ProcTimeRangeBoundedPrecedingFunction: missing or empty inputTypes");
    }
    inputTypes = config["inputTypes"].get<std::vector<std::string>>();

    if (!config.contains("outputTypes") || !config["outputTypes"].is_array()) {
        throw std::runtime_error("ProcTimeRangeBoundedPrecedingFunction: missing outputTypes");
    }
    outputTypes = config["outputTypes"].get<std::vector<std::string>>();

    // grouping may be an empty array (OVER () = single global partition).
    if (!config.contains("grouping") || !config["grouping"].is_array()) {
        throw std::runtime_error("ProcTimeRangeBoundedPrecedingFunction: missing or invalid grouping");
    }
    groupingIndices = config["grouping"].get<std::vector<int>>();

    if (!config.contains("aggInfoList") || !config["aggInfoList"].contains("aggregateCalls") ||
        !config["aggInfoList"]["aggregateCalls"].is_array() ||
        config["aggInfoList"]["aggregateCalls"].empty()) {
        throw std::runtime_error(
            "ProcTimeRangeBoundedPrecedingFunction: missing or empty aggInfoList.aggregateCalls");
    }
    aggInfoList = config["aggInfoList"];
    accTypes = aggInfoList["accTypes"].get<std::vector<std::string>>();
    aggValueTypes = aggInfoList["aggValueTypes"].get<std::vector<std::string>>();

    // Over output row = (all input columns || one column per aggregate value).
    if (outputTypes.size() != inputTypes.size() + aggValueTypes.size()) {
        throw std::runtime_error(
            "ProcTimeRangeBoundedPrecedingFunction: outputTypes arity mismatch (expected input + aggValueTypes)");
    }

    // Whitelist check happens here as the last line of defence; the real gate
    // is the OmniAdaptor Validate strategy, which keeps non-whitelisted plans
    // on the Java path so this throw is never reached in production.
    for (const auto& aggCall : aggInfoList["aggregateCalls"]) {
        const std::string name = aggCall["name"].get<std::string>();
        const std::string aggType = extractAggName(name);
        if (aggType == "NONE") {
            throw std::runtime_error("ProcTimeRangeBoundedPrecedingFunction: unsupported aggregate: " + name);
        }
        // 2026-12-29 SIT OverAggregate_009: MAX/MIN are supported on the
        // bounded frames now - MinMaxFunction keeps a keyed value->count
        // multiset (the Flink MaxWithRetract/MinWithRetract MapView shape)
        // so retract() recomputes the extreme after eviction. The multiset is
        // long-keyed, so MAX/MIN stay limited to the numeric orderable
        // argument types; anything else still fails loudly here (this runs
        // in the ctor, unlike initAggFunctions which first runs in open()).
        if (aggType == "MAX" || aggType == "MIN") {
            if (!aggCall.contains("argIndexes") || !aggCall["argIndexes"].is_array() ||
                aggCall["argIndexes"].size() != 1) {
                throw std::runtime_error(
                    "ProcTimeRangeBoundedPrecedingFunction: MAX/MIN require exactly one argument: " + name);
            }
            const int argIndex = aggCall["argIndexes"][0].get<int>();
            if (argIndex < 0 || argIndex >= static_cast<int>(inputTypes.size())) {
                throw std::runtime_error(
                    "ProcTimeRangeBoundedPrecedingFunction: MAX/MIN argument index out of range: " + name);
            }
            const DataTypeId argTypeId = LogicalType::flinkTypeToOmniTypeId(inputTypes[argIndex]);
            switch (argTypeId) {
                case DataTypeId::OMNI_INT:
                case DataTypeId::OMNI_LONG:
                case DataTypeId::OMNI_TIMESTAMP:
                    break;
                default:
                    throw std::runtime_error(
                        "ProcTimeRangeBoundedPrecedingFunction: MAX/MIN on the bounded RANGE window require an "
                        "INT/BIGINT/TIMESTAMP argument (the retract multiset is long-keyed): " +
                        name);
            }
        }
    }
}

void ProcTimeRangeBoundedPrecedingFunction::initAggFunctions(int& accStartingIndex, int& aggValueIndex)
{
    functions.clear();

    std::vector<OverAggCallMeta> metas;
    const auto& aggregateCalls = aggInfoList["aggregateCalls"];
    metas.reserve(aggregateCalls.size());
    for (size_t i = 0; i < aggregateCalls.size(); ++i) {
        const auto& aggCall = aggregateCalls[i];
        if (!aggCall.contains("name") || !aggCall["name"].is_string()) {
            throw std::runtime_error("ProcTimeRangeBoundedPrecedingFunction: aggregateCalls missing 'name'");
        }
        if (!aggCall.contains("filterArg") || !aggCall["filterArg"].is_number_integer()) {
            throw std::runtime_error("ProcTimeRangeBoundedPrecedingFunction: aggregateCalls missing 'filterArg'");
        }
        if (!aggCall.contains("argIndexes") || !aggCall["argIndexes"].is_array()) {
            throw std::runtime_error("ProcTimeRangeBoundedPrecedingFunction: aggregateCalls missing 'argIndexes'");
        }

        OverAggCallMeta meta;
        meta.aggFuncIndex = static_cast<int>(i);
        meta.aggTypeStr = aggCall["name"].get<std::string>();
        meta.aggType = extractAggName(meta.aggTypeStr);
        meta.filterIndex = aggCall["filterArg"].get<int>();
        meta.argIndexes = aggCall["argIndexes"].get<std::vector<int>>();
        meta.aggIndex = meta.argIndexes.empty() ? -1 : meta.argIndexes[0];
        // Same range contract as the grouping indices in the constructor: an
        // argIndex outside inputTypes must fail construction instead of
        // indexing out of bounds below.
        if (meta.aggIndex != -1 &&
            (meta.aggIndex < 0 || meta.aggIndex >= static_cast<int>(inputTypes.size()))) {
            throw std::runtime_error(
                "ProcTimeRangeBoundedPrecedingFunction: aggregate arg index out of range: " +
                std::to_string(meta.aggIndex));
        }

        if (meta.aggType == "COUNT") {
            if (meta.argIndexes.size() > 1) {
                throw std::runtime_error("ProcTimeRangeBoundedPrecedingFunction: COUNT takes at most one argument");
            }
        } else { // SUM / MAX / MIN
            if (meta.argIndexes.size() != 1) {
                throw std::runtime_error(
                    "ProcTimeRangeBoundedPrecedingFunction: " + meta.aggType + " requires exactly one argument");
            }
        }
        meta.aggDataType = meta.aggIndex == -1 ? "BIGINT" : inputTypes[meta.aggIndex];
        metas.emplace_back(std::move(meta));
    }

    for (const auto& meta : metas) {
        AggsHandleFunction* function = nullptr;
        if (meta.aggType == "COUNT") {
            function = new CountFunction(meta.aggIndex, meta.aggDataType, -1, -1, meta.filterIndex);
        } else if (meta.aggType == "MAX") {
            // 2026-12-29 SIT OverAggregate_009: pass the per-call index and
            // wire the keyed value->count multiset the retract path rescan
            // needs (Flink's MaxWithRetract/MinWithRetract shape; the acc row
            // keeps the plain 1-slot layout).
            auto* minMaxFunction = new MinMaxFunction(
                meta.aggIndex, meta.aggDataType, -1, -1, MAX_FUNC, meta.filterIndex, meta.aggFuncIndex);
            minMaxFunction->open(
                new PerKeyStateDataViewStore(dynamic_cast<StreamingRuntimeContext<RowData*>*>(getRuntimeContext())));
            function = minMaxFunction;
        } else if (meta.aggType == "MIN") {
            auto* minMaxFunction = new MinMaxFunction(
                meta.aggIndex, meta.aggDataType, -1, -1, MIN_FUNC, meta.filterIndex, meta.aggFuncIndex);
            minMaxFunction->open(
                new PerKeyStateDataViewStore(dynamic_cast<StreamingRuntimeContext<RowData*>*>(getRuntimeContext())));
            function = minMaxFunction;
        } else if (meta.aggType == "SUM") {
            function = new SumFunction(meta.aggIndex, meta.aggDataType, -1, -1, meta.filterIndex);
        } else {
            throw std::runtime_error(
                "ProcTimeRangeBoundedPrecedingFunction: unsupported aggregate: " + meta.aggTypeStr);
        }
        functions.push_back(function);
    }

    // Slot assignment (mirrors GroupAggFunction::InitAggFunctions): every
    // function occupies accumulatorSlots() slots in the shared accumulator row
    // and, when it produces an output value, one slot in the value row.
    int nextAccIndex = accStartingIndex;
    int nextValueIndex = aggValueIndex;
    for (const auto& meta : metas) {
        AggsHandleFunction* function = functions[meta.aggFuncIndex];
        function->bindAccValueIndex(nextAccIndex, nextValueIndex);
        nextAccIndex += function->accumulatorSlots();
        if (function->hasAggOutput()) {
            nextValueIndex++;
        }
    }

    accStartingIndex = nextAccIndex;
    aggValueIndex = nextValueIndex;
}

void ProcTimeRangeBoundedPrecedingFunction::open(const Configuration& parameters)
{
    LOG("ProcTimeRangeBoundedPrecedingFunction open() running");

    auto* runtimeContext = static_cast<StreamingRuntimeContext<RowData*>*>(getRuntimeContext());

    // ---- three states, names and layouts mirroring the Java operator ----
    omnistream::RowType accRowType(true, this->accTypes);
    auto accRowTypeInfo = InternalTypeInfo::ofRowType(&accRowType);
    auto* accDesc = new ValueStateDescriptor<RowData*>("accState", accRowTypeInfo);
    accDesc->SetStateSerializer(accRowTypeInfo->getTypeSerializer());
    accState = runtimeContext->getState<RowData*>(accDesc);

    auto* cleanupTsDesc = new ValueStateDescriptor<int64_t>("cleanupTsState", new LongSerializer());
    cleanupTsState = runtimeContext->getState<int64_t>(cleanupTsDesc);

    // Java: MapStateDescriptor<Long, List<RowData>> inputState
    // ("inputState", LONG_TYPE_INFO, new ListTypeInfo<>(inputType));
    // The native backends have no BIGINT-key / row-list-value MapState
    // combination, so the timestamp key is wrapped into a one-column
    // BinaryRowData and the state uses the TopN "data-state" shape
    // MapState<RowData, List<RowData>> (ROW_BK + ROW_LIST_BK) — the same
    // shape ProcTimeRowsBoundedPrecedingFunction already merged with.
    omnistream::RowType inputRowType(true, this->inputTypes);
    auto* listSerializer = new BinaryRowDataListSerializer(
        static_cast<int>(inputTypes.size()), new RowDataSerializer(&inputRowType));
    omnistream::RowType tsRowType(false, std::vector<std::string>{"BIGINT"});
    auto* inputDesc = new MapStateDescriptor<RowData*, std::vector<RowData*>*>(
        "inputState", new RowDataSerializer(&tsRowType), listSerializer);
    inputDesc->setKeyValueBackendTypeId(BackendDataType::ROW_BK, BackendDataType::ROW_LIST_BK);
    inputState = runtimeContext->getMapState<RowData*, std::vector<RowData*>*>(inputDesc);

    if (auto* rocksdbState = dynamic_cast<RocksdbValueState<RowData*, VoidNamespace, RowData*>*>(accState)) {
        this->backend = 2;
        // falcon state cache disabled (sizeLimit == 0, the default): value()
        // returns caller-owned copies and update() only serialises them. With
        // the cache enabled value()/update() route through stateCache->get/put
        // and the cache owns the object -- freeing it after update() would
        // double-free. See the stateValueCallerOwned_ comment in the header.
        stateValueCallerOwned_ = rocksdbState->stateCache == nullptr || rocksdbState->stateCache->getSizeLimit() == 0;
    }

    int accStartingIndex = 0;
    int aggValueIndex = 0;
    initAggFunctions(accStartingIndex, aggValueIndex);

    if (accStartingIndex != accumulatorArity) {
        throw std::runtime_error(
            "ProcTimeRangeBoundedPrecedingFunction open: acc slot count " + std::to_string(accStartingIndex) +
            " != accTypes arity " + std::to_string(accumulatorArity));
    }
    if (aggValueIndex != aggValueArity) {
        throw std::runtime_error(
            "ProcTimeRangeBoundedPrecedingFunction open: aggValue slot count " + std::to_string(aggValueIndex) +
            " != aggValueTypes arity " + std::to_string(aggValueArity));
    }

    resultRow = new JoinedRowData();
    reuseAggValue = BinaryRowData::createBinaryRowDataWithMem(aggValueArity);
}

void ProcTimeRangeBoundedPrecedingFunction::processRowForKey(
    RowData* input, long currentTime, omnistream::streaming::TimerService* timerService)
{
    // Java processElement, part 1-3: bucket the row by the current processing
    // millisecond. Never emits; the bucket is drained by onTimer.
    BinaryRowData* tsKey = makeTsKeyRow(currentTime);
    std::vector<RowData*>* bucket = nullptr;
    auto bucketOpt = inputState->get(tsKey);
    if (bucketOpt.has_value()) {
        bucket = *bucketOpt;
    }

    if (bucket == nullptr) {
        // First event of this millisecond: arm the bucket timer...
        timerService->registerProcessingTimeTimer(currentTime + 1);
        // ...and (re)arm the cleanup timer.
        registerCleanupTimer(timerService, currentTime);

        // Buffer an OWNED copy of the row: Java buffers the row object and
        // lets the GC keep it alive; the C++ states keep raw pointers, and
        // this row must survive in the bucket until onTimer emits and later
        // retracts it. Key/vector ownership: the heap backend takes over the
        // key row and the vector on the first put; RocksDB serialises both
        // and retains nothing, so its temporary copies are freed right here.
        auto* newBucket = new std::vector<RowData*>();
        newBucket->push_back(input->copy());
        inputState->put(tsKey, newBucket);
        if (backend == 2) {
            for (auto* row : *newBucket) {
                delete row;
            }
            delete newBucket;
            delete tsKey;
        }
    } else {
        bucket->push_back(input->copy());
        // Heap: key already exists, put() is a value update of the same
        // vector pointer. RocksDB: re-serialises and retains nothing.
        inputState->put(tsKey, bucket);
        // Temporary lookup key: no backend retains it (the heap map only
        // stores pointers for keys it did not have, and this key was present).
        delete tsKey;
        if (backend == 2) {
            for (auto* row : *bucket) {
                delete row;
            }
            delete bucket;
        }
    }
}

void ProcTimeRangeBoundedPrecedingFunction::registerCleanupTimer(
    omnistream::streaming::TimerService* timerService, long timestamp)
{
    // Java registerCleanupTimer, bit-identical maths:
    //   min = timestamp + precedingTimeBoundary + 1
    //   max = timestamp + (long) (precedingTimeBoundary * 1.5) + 1
    long minCleanupTimestamp = timestamp + precedingTimeBoundary + 1;
    long maxCleanupTimestamp = timestamp + static_cast<long>(precedingTimeBoundary * 1.5) + 1;
    // Java: curCleanupTimestamp == null || curCleanupTimestamp < min.
    // The native ValueState<int64_t> has no null; 0 is "never initialized"
    // (real cleanup times are arrivalTime + 1.5 * boundary + 1 > 0, so the
    // marker cannot collide; INT64_MAX would collide with the backend's
    // "absent" sentinel and is never stored).
    long curCleanupTimestamp = cleanupTsState->value();
    if (curCleanupTimestamp < minCleanupTimestamp) {
        // The stale timer is deliberately NOT deleted: it may still be
        // needed for data processing (Java TODO: namespaced timers). An
        // early fire passes the cleanup check (timestamp < stored value)
        // and then hits the null-bucket guard in onTimer: harmless.
        timerService->registerProcessingTimeTimer(maxCleanupTimestamp);
        cleanupTsState->update(maxCleanupTimestamp);
    }
}

void ProcTimeRangeBoundedPrecedingFunction::purgeAllState()
{
    // Java cleanup path: inputState.clear(); accState.clear();
    // cleanupTsState.clear(); function.cleanup();
    // Heap note: clear() drops the entries and orphans whatever was stored
    // inside (buffered rows, key rows, vectors, accumulator row); the native
    // heap backend accepts this bounded per-key leak, the same platform
    // trait the remove() path documents in
    // ProcTimeRowsBoundedPrecedingFunction. RocksDB: clear() deletes the
    // backend entries.
    inputState->clear();
    accState->clear();
    cleanupTsState->clear();
    for (auto* func : functions) {
        func->cleanup();
    }
}

void ProcTimeRangeBoundedPrecedingFunction::onTimer(
    long timestamp, OnTimerContext* ctx, TimestampedCollector* out)
{
    // 1. cleanup timer: purge the whole key's state (Java:
    //    cleanupTimestamp != null && cleanupTimestamp <= timestamp).
    long cleanupTimestamp = cleanupTsState->value();
    if (cleanupTimestamp != 0 && cleanupTimestamp <= timestamp) {
        purgeAllState();
        return;
    }

    // 2. Java erases the timestamp the timer service set on the collector
    //    (((TimestampedCollector) out).eraseTimestamp()). The C++
    //    KeyedProcessOperator::onProcessingTime erases it before dispatching
    //    here, so nothing is left to do — noted for fidelity.

    // 3. the events that armed this timer arrived 1 ms ago.
    long currentTime = timestamp - 1;

    // 4. fetch the bucket of that millisecond. A null bucket means this was
    //    an expired cleanup timer (a newer cleanup time was registered
    //    later): nothing to drain, return.
    BinaryRowData* tsKey = makeTsKeyRow(currentTime);
    std::vector<RowData*>* currentElements = nullptr;
    {
        auto bucketOpt = inputState->get(tsKey);
        if (bucketOpt.has_value()) {
            currentElements = *bucketOpt;
        }
    }
    if (currentElements == nullptr) {
        // Temporary lookup key: never retained by the backends (the heap map
        // stores pointers only for keys it owns, and a missed key is not one
        // of them).
        delete tsKey;
        return;
    }

    // 5. fetch (or create) the key's accumulators and bind the aggregate
    //    slots. Java keeps the freshly created accumulators in memory only;
    //    accState is written back once at the end.
    RowData* accumulators = accState->value();
    if (accumulators == nullptr) {
        accumulators = BinaryRowData::createBinaryRowDataWithMem(accumulatorArity);
        for (auto* func : functions) {
            func->createAccumulators(static_cast<BinaryRowData*>(accumulators));
        }
    }
    RowData* key = ctx->getCurrentKey();
    for (auto* func : functions) {
        func->setAccumulators(accumulators);
        func->setCurrentGroupKey(key);
        func->setBackend(backend);
    }

    // 6. rows buffered in buckets strictly before currentTime -
    //    precedingTimeBoundary have left the RANGE window: retract them and
    //    remove their buckets. Java iterates inputState.keys() and removes in
    //    two steps (mark, then remove) so the state is never mutated while
    //    being iterated.
    long limit = currentTime - precedingTimeBoundary;
    std::vector<int64_t> markToRemove;
    {
        // RocksdbMapStateTable::entries() serves a per-key cache and
        // remove()/put() only touch RocksDB itself — the table's own WARNING
        // states fresh data requires clearEntriesCache(). A stale hit would
        // make this scan retract buckets that were already removed (and
        // double-retract into the accumulators), corrupting every later
        // output. Java iterates the backend directly, so clearing keeps us
        // byte-identical with it (same fix as the RowsBounded drain scan).
        if (backend == 2) {
            auto* rocksInputState =
                dynamic_cast<RocksdbMapState<RowData*, VoidNamespace, RowData*, std::vector<RowData*>*>*>(
                    inputState);
            if (rocksInputState != nullptr) {
                rocksInputState->clearEntriesCache();
            }
        }
        // Ownership of entries()' result on RocksDB -- the contract the
        // platform's own operators implement (2026-11-30 repo scan):
        //   - outer key: the BORROWED current-key pointer (here the
        //     timer key, kept alive by timerKeyCopies_); the cache
        //     hashes its pointer value only -- never freed, by design.
        //   - inner keys: owned by the cache's emhash7 map; ~HashMap
        //     deletes pointer keys (emhash7.hpp), so they are released
        //     exactly once by clearEntriesCache().
        //   - values (bucket vector + buffered rows): CALLER-OWNED, freed
        //     by the operator after use -- the exact pattern of
        //     RetractableTopNFunction::flushPartition and
        //     WindowRankProcessor::fireWindow, whose comments warn that
        //     freeing the KEYS (or deleting the borrowed cache map) is
        //     the double-free that crashes at emhash7.hpp:759.
        // History: the 2026-11-26 review fix freed "the inner graph" and
        // crashed DualBackendConsistencyRocksDB -- probe forensics showed
        // the live step-4 tsKey aliasing an entries()-materialised chunk
        // whose freelist metadata overwrote its vptr (full narrative in
        // the 2026-11-30 section of over_aggregate_test_cases.md). That
        // retracted free's exact scope is unrecoverable, so the crash
        // fits BOTH theories: (a) it freed cache-owned keys/map -- the
        // emhash7 double-free the stock comments warn about; or (b) the
        // platform retains pointers into materialised values. This
        // version frees STRICTLY the caller-owned values, exactly like
        // the stock operators; if it still crashes, theory (b) is proven
        // and the platform escalation stands. (Heap entries() serves the
        // backend's own live objects; the free below is RocksDB-gated.)
        auto* allEntries = inputState->entries();
        if (allEntries != nullptr) {
            for (auto& entry : *allEntries) {
                // entry.first is owned by the state; read the timestamp column.
                int64_t elementKey = *entry.first->getLong(0);
                if (elementKey < limit) {
                    markToRemove.push_back(elementKey);
                }
            }
            if (backend == 2) {
                // Caller-owned values only (rows + bucket vector), the
                // RetractableTopN::flushPartition / WindowRank::fireWindow
                // shape. Keys belong to the cache's emhash7 map (released
                // by its destructor via clearEntriesCache() below) and the
                // borrowed map itself is never deleted here -- see the
                // contract comment above.
                for (auto& entry : *allEntries) {
                    if (entry.second != nullptr) {
                        for (RowData* row : *entry.second) {
                            delete row;
                        }
                        delete entry.second;
                    }
                }
                auto* rocksInputState =
                    dynamic_cast<RocksdbMapState<RowData*, VoidNamespace, RowData*, std::vector<RowData*>*>*>(
                        inputState);
                if (rocksInputState != nullptr) {
                    rocksInputState->clearEntriesCache();
                }
            }
        }
    }

    for (int64_t elementKey : markToRemove) {
        BinaryRowData* removeKey = makeTsKeyRow(elementKey);
        auto bucketOpt = inputState->get(removeKey);
        if (bucketOpt.has_value()) {
            std::vector<RowData*>* bucket = *bucketOpt;
            if (bucket != nullptr) {
                for (auto* retractRow : *bucket) {
                    for (auto* func : functions) {
                        func->retract(retractRow);
                        func->getAccumulators(static_cast<BinaryRowData*>(accumulators));
                    }
                }
            } else {
                // Java LOG.warns and skips the retraction when the bucket is
                // already gone (state cleared); v1 never TTL-clears state,
                // this is purely defensive.
            }
            // Second step of the two-step removal.
            inputState->remove(removeKey);
            // Free the bucket: on RocksDB get() returned a fresh owned copy;
            // on heap remove() just orphaned the backend-stored vector and
            // its buffered rows (nothing references them any more), so
            // freeing them here closes the leak.
            if (bucket != nullptr) {
                for (auto* row : *bucket) {
                    delete row;
                }
                delete bucket;
            }
        } else {
            // Java LOG.warn path: bucket vanished. Defensive only.
        }
        // Temporary lookup key: never retained by the backends (present-key
        // case: the heap map stores pointers only for keys it did not have).
        delete removeKey;
    }

    // 7. accumulate ALL rows of the current bucket BEFORE emitting anything:
    //    they are simultaneous (same millisecond => same window), so they
    //    share ONE aggregate value (Java computes aggValue once).
    for (auto* row : *currentElements) {
        for (auto* func : functions) {
            func->accumulate(row);
            func->getAccumulators(static_cast<BinaryRowData*>(accumulators));
        }
    }

    // 8. one shared aggValue snapshot for the whole bucket, one output row
    //    per buffered input row: (input || aggValue), INSERT.
    materialiseAggValue();
    for (auto* row : *currentElements) {
        collectedRows.push_back(row->copy());
        collectedAggValues.push_back(reuseAggValue->copy());
        collectedRowKinds.push_back(RowKind::INSERT);
    }

    // 9. write the accumulators back for future incremental computation.
    //    Ownership (2026-11-25 review): free our copy ONLY when we own it.
    //    RocksDB + falcon cache disabled: value() handed out a fresh
    //    deserialised copy and update() only serialises it back -- free ours.
    //    Heap: value() returned the backend-owned stored row -- keep alive.
    //    RocksDB + falcon cache ENABLED: value()/update() route through
    //    stateCache->get/put and the CACHE owns the object -- deleting here
    //    would double-free it (stateValueCallerOwned_ detection in open()).
    accState->update(accumulators);
    if (stateValueCallerOwned_) {
        delete accumulators;
    }

    // 10. release the bucket copy: on heap currentElements is the backend's
    //     stored vector (borrowed — it stays in inputState until the window
    //     retracts it later); on RocksDB get() returned a fresh owned copy.
    if (backend == 2) {
        for (auto* row : *currentElements) {
            delete row;
        }
        delete currentElements;
    }
    // Temporary lookup key: the bucket existed, so no backend retained it.
    delete tsKey;

    flushCollected(*out);
}

void ProcTimeRangeBoundedPrecedingFunction::materialiseAggValue()
{
    for (auto* func : functions) {
        if (func->hasAggOutput()) {
            func->getValue(reuseAggValue);
        }
    }
}

BinaryRowData* ProcTimeRangeBoundedPrecedingFunction::makeTsKeyRow(int64_t ts) const
{
    // inputState keys are one-column BIGINT rows holding the ingestion time
    // (the wrapped Java Long key, see the class comment).
    BinaryRowData* key = BinaryRowData::createBinaryRowDataWithMem(1);
    key->setLong(0, ts);
    return key;
}

RowData* ProcTimeRangeBoundedPrecedingFunction::materialiseRow(omnistream::VectorBatch* batch, int rowId)
{
    // Same pattern as ProcTimeUnboundedPrecedingFunction: materialise one
    // owned BinaryRowData from the columnar batch, dispatching on the JSON
    // inputTypes (the same type vocabulary every validation layer checked).
    int colsCount = batch->GetVectorCount();
    // The batch must carry exactly the described input columns: a mismatch
    // would both read inputTypes out of bounds here and shift the
    // input||aggValue column boundary on the output side.
    if (colsCount != static_cast<int>(inputTypes.size())) {
        throw std::runtime_error(
            "ProcTimeRangeBoundedPrecedingFunction: batch column count " + std::to_string(colsCount) +
            " != described inputTypes arity " + std::to_string(inputTypes.size()));
    }
    BinaryRowData* row = BinaryRowData::createBinaryRowDataWithMem(colsCount);
    for (int32_t i = 0; i < colsCount; i++) {
        const std::string& typeStr = inputTypes[i];
        if (typeStr == "BIGINT" || typeStr.find("TIMESTAMP") != std::string::npos) {
            row->setLong(
                i,
                reinterpret_cast<omniruntime::vec::Vector<int64_t>*>(batch->Get(i))->GetValue(rowId));
        } else if (typeStr == "INTEGER") {
            row->setInt(
                i, reinterpret_cast<omniruntime::vec::Vector<int32_t>*>(batch->Get(i))->GetValue(rowId));
        } else if (typeStr == "DOUBLE") {
            // Native 8-byte IEEE754 slot (Java BinaryRowData equivalent):
            // setDouble keeps the exact bits; an arithmetic setLong would
            // silently truncate 3.14 to 3.
            row->setDouble(
                i, reinterpret_cast<omniruntime::vec::Vector<double>*>(batch->Get(i))->GetValue(rowId));
        } else if (typeStr == "BOOLEAN") {
            row->setInt(
                i, reinterpret_cast<omniruntime::vec::Vector<bool>*>(batch->Get(i))->GetValue(rowId));
        } else if (
            typeStr == "STRING" || typeStr == "VARCHAR" ||
            typeStr == "VARCHAR(2147483647)") {
            auto str = reinterpret_cast<
                omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>*>(
                batch->Get(i))
                              ->GetValue(rowId);
            // The bytes are UTF-8. Widening them BYTE-WISE into a u32string
            // (the previous std::u32string(it, it) construction) turns a
            // multi-byte sequence into one code point per byte: 0xC3 0xA9
            // ("é") becomes U+00C3 U+00A9 and re-encodes to 4 mojibake bytes
            // on the output side (BinaryStringData::materialize runs the
            // proper encodeUTF8). decodeUTF8 walks real UTF-8 sequences and
            // returns a heap u32string whose ownership BinaryStringData /
            // LazyBinaryFormat takes over (a unique_ptr's .get() would leave
            // the row holding a dangling string once the guard went out of
            // scope).
            std::u32string* u32Str = StringUtf8Utils::decodeUTF8(
                reinterpret_cast<uint8_t*>(const_cast<char*>(str.data())), 0, static_cast<int>(str.size()));
            row->setString(i, new BinaryStringData(u32Str));
        } else {
            delete row;
            throw std::runtime_error(
                "ProcTimeRangeBoundedPrecedingFunction: unsupported input column type: " + typeStr);
        }
    }
    row->setRowKind(batch->getRowKind(rowId));
    return row;
}

void ProcTimeRangeBoundedPrecedingFunction::processElement(
    RowData* input, Context* ctx, TimestampedCollector* out)
{
    // Single-row entry point (unit tests). The production path is processBatch.
    // Java reads the processing clock through the timer service, which the
    // C++ KeyedProcessOperator now wires into the context.
    omnistream::streaming::TimerService* timerService = ctx->timerService();
    if (timerService == nullptr) {
        throw std::runtime_error(
            "ProcTimeRangeBoundedPrecedingFunction: timer service is not wired (open the KeyedProcessOperator "
            "through the keyed initializeState chain)");
    }

    // Timer-key stability: the internal timer service dedups and fires
    // timers by the CONTENT of the key captured at registration
    // (TimerHeapInternalTimer hashes/compares the RowData). In the element
    // path the operator's current key is the single reused reUseKeyRow
    // (KeyedProcessOperator::setKeyContextElement), which the NEXT element
    // overwrites in place - a timer registered under it would see its key
    // mutate under it and corrupt the timer heap's dedup set (observed as
    // "Element exists in priority queue but not in dedup set"). Hand the
    // backend a fresh copy first, exactly like the platform WindowOperator
    // hands a fresh KeySelector row per element. 2026-11-26 检视项2: the copy
    // is registered in timerKeyCopies_ and freed in the destructor -- the
    // timer service captures the POINTER and never deletes it.
    RowData* currentKey = ctx->getCurrentKey();
    if (currentKey != nullptr) {
        RowData* stableKeyCopy = currentKey->copy();
        ctx->setCurrentKey(stableKeyCopy);
        timerKeyCopies_.push_back(stableKeyCopy);
    }

    long currentTime = timerService->currentProcessingTime();
    // Java's processElement never emits: only buffering + timer registration.
    // The row itself stays caller-owned; the bucket keeps its own copy.
    processRowForKey(input, currentTime, timerService);
    // Nothing was collected - flush is a no-op, kept for shape symmetry.
    flushCollected(*out);
}

void ProcTimeRangeBoundedPrecedingFunction::processBatch(
    omnistream::VectorBatch* inputBatch,
    KeyedProcessFunction<RowData*, RowData*, RowData*>::Context& ctx,
    TimestampedCollector& out)
{
    auto rowCount = inputBatch->GetRowCount();
    if (rowCount < 0) {
        delete inputBatch;
        return;
    }

    omnistream::streaming::TimerService* timerService = ctx.timerService();
    if (timerService == nullptr) {
        delete inputBatch;
        throw std::runtime_error(
            "ProcTimeRangeBoundedPrecedingFunction: timer service is not wired (open the KeyedProcessOperator "
            "through the keyed initializeState chain)");
    }

    // v1: row-at-a-time over the batch. The processing time is re-read per
    // row (like Java processElement): rows of one batch that cross a
    // millisecond boundary land in different buckets, matching Java exactly.
    for (int i = 0; i < rowCount; ++i) {
        long currentTime = timerService->currentProcessingTime();
        // 2026-11-26 检视项2: the KeySelector hands out a fresh key row per
        // row; a new-bucket row is captured as a raw pointer by the timer
        // registration (which never frees it), an existing-bucket row is
        // replaced by the next one. Both are registered in timerKeyCopies_
        // and freed in the destructor -- deleting earlier would dangle the
        // timer's key or the ctx current key.
        RowData* key = groupByKeySelector->getKey(inputBatch, i);
        ctx.setCurrentKey(key);
        timerKeyCopies_.push_back(key);
        RowData* row = materialiseRow(inputBatch, i);
        processRowForKey(row, currentTime, timerService);
        delete row;
    }

    // No output during processBatch - the rows are emitted by onTimer.
    flushCollected(out);
    delete inputBatch;
}

void ProcTimeRangeBoundedPrecedingFunction::flushCollected(TimestampedCollector& out)
{
    if (collectedRows.empty()) {
        return;
    }
    omnistream::VectorBatch* outputBatch = createOutputBatch();
    collectOutputBatch(out, outputBatch);
}

omnistream::VectorBatch* ProcTimeRangeBoundedPrecedingFunction::createOutputBatch()
{
    int numRows = static_cast<int>(collectedRows.size());
    int inputArity = collectedRows[0]->getArity();
    auto* outputBatch = new omnistream::VectorBatch(numRows);

    for (int colIndex = 0; colIndex < static_cast<int>(outputTypes.size()); ++colIndex) {
        // Output row = (input row || aggValue snapshot): the first inputArity
        // columns are read from the collected input rows, the rest from the
        // per-row aggregate-value snapshots.
        bool isValueCol = colIndex >= inputArity;
        int srcCol = isValueCol ? colIndex - inputArity : colIndex;
        std::vector<RowData*>& src = isValueCol ? collectedAggValues : collectedRows;

        switch (LogicalType::flinkTypeToOmniTypeId(outputTypes[colIndex])) {
            case DataTypeId::OMNI_LONG:
            case DataTypeId::OMNI_TIMESTAMP_WITHOUT_TIME_ZONE:
            case DataTypeId::OMNI_TIMESTAMP_WITH_LOCAL_TIME_ZONE:
            case DataTypeId::OMNI_TIMESTAMP: {
                auto* vector = new omniruntime::vec::Vector<int64_t>(numRows);
                for (int rowIndex = 0; rowIndex < numRows; ++rowIndex) {
                    if (src[rowIndex]->isNullAt(srcCol)) {
                        vector->SetNull(rowIndex);
                    } else {
                        vector->SetValue(rowIndex, *src[rowIndex]->getLong(srcCol));
                    }
                }
                outputBatch->Append(vector);
                break;
            }
            case DataTypeId::OMNI_INT: {
                auto* vector = new omniruntime::vec::Vector<int32_t>(numRows);
                for (int rowIndex = 0; rowIndex < numRows; ++rowIndex) {
                    if (src[rowIndex]->isNullAt(srcCol)) {
                        vector->SetNull(rowIndex);
                    } else {
                        vector->SetValue(rowIndex, *src[rowIndex]->getInt(srcCol));
                    }
                }
                outputBatch->Append(vector);
                break;
            }
            case DataTypeId::OMNI_DOUBLE: {
                // The vector type must match the declared DOUBLE column: an
                // int64 vector here would make every downstream reader
                // reinterpret the IEEE754 bits (or worse). Values are read
                // back through the row's native double slot.
                auto* vector = new omniruntime::vec::Vector<double>(numRows);
                for (int rowIndex = 0; rowIndex < numRows; ++rowIndex) {
                    if (src[rowIndex]->isNullAt(srcCol)) {
                        vector->SetNull(rowIndex);
                    } else {
                        vector->SetValue(rowIndex, *src[rowIndex]->getDouble(srcCol));
                    }
                }
                outputBatch->Append(vector);
                break;
            }
            case DataTypeId::OMNI_BOOLEAN: {
                auto* vector = new omniruntime::vec::Vector<bool>(numRows);
                for (int rowIndex = 0; rowIndex < numRows; ++rowIndex) {
                    if (src[rowIndex]->isNullAt(srcCol)) {
                        vector->SetNull(rowIndex);
                    } else {
                        vector->SetValue(rowIndex, *src[rowIndex]->getInt(srcCol));
                    }
                }
                outputBatch->Append(vector);
                break;
            }
            case DataTypeId::OMNI_VARCHAR: {
                using VarcharVector =
                    omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>;
                auto* vector = new VarcharVector(numRows);
                for (int rowIndex = 0; rowIndex < numRows; ++rowIndex) {
                    if (src[rowIndex]->isNullAt(srcCol)) {
                        vector->SetNull(rowIndex);
                    } else {
                        auto value = std::string(src[rowIndex]->getStringView(srcCol));
                        omniruntime::vec::VectorHelper::VectorSetValue<DataTypeId::OMNI_VARCHAR>(
                            vector, rowIndex, (void*)&value);
                    }
                }
                outputBatch->Append(vector);
                break;
            }
            default: {
                delete outputBatch;
                throw std::runtime_error(
                    "ProcTimeRangeBoundedPrecedingFunction: unsupported output column type: " +
                    outputTypes[colIndex]);
            }
        }
    }

    for (int rowIndex = 0; rowIndex < numRows; ++rowIndex) {
        outputBatch->setRowKind(rowIndex, collectedRowKinds[rowIndex]);
    }

    for (auto* row : collectedRows) {
        delete row;
    }
    collectedRows.clear();
    for (auto* value : collectedAggValues) {
        delete value;
    }
    collectedAggValues.clear();
    collectedRowKinds.clear();
    return outputBatch;
}

void ProcTimeRangeBoundedPrecedingFunction::collectOutputBatch(
    TimestampedCollector& out, omnistream::VectorBatch* outputBatch)
{
    out.collect(outputBatch);
}

JoinedRowData* ProcTimeRangeBoundedPrecedingFunction::getResultRow()
{
    return resultRow;
}

ValueState<RowData*>* ProcTimeRangeBoundedPrecedingFunction::getValueState()
{
    return accState;
}

void ProcTimeRangeBoundedPrecedingFunction::close()
{
}

/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You can obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

#include "RowTimeRangeBoundedPrecedingFunction.h"

#include <regex>
#include <utility>

#include "runtime/generated/function/CountFunction.h"
#include "runtime/generated/function/MinMaxFunction.h"
#include "runtime/generated/function/SumFunction.h"
#include "table/runtime/generated/GeneratedAggsHandleFunctionMinMax.h"
#include "runtime/dataview/PerKeyStateDataViewStore.h"
#include "core/typeutils/LongSerializer.h"
#include "table/typeutils/BinaryRowDataListSerializer.h"
#include "table/typeutils/RowDataSerializer.h"

namespace {

const char* const PROCESS_FUNCTION_NAME = "RowTimeRangeBoundedPrecedingFunction";

// Same over-aggregate whitelist as the ProcTime variants: SUM / SUM0 / COUNT /
// MAX / MIN.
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

RowTimeRangeBoundedPrecedingFunction::RowTimeRangeBoundedPrecedingFunction(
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
                "RowTimeRangeBoundedPrecedingFunction: grouping index out of range: " + std::to_string(index));
        }
        keyedTypes.push_back(LogicalType::flinkTypeToOmniTypeId(inputTypes[index]));
    }
    groupByKeySelector = new KeySelector<RowData*>(keyedTypes, groupingIndices);
}

RowTimeRangeBoundedPrecedingFunction::~RowTimeRangeBoundedPrecedingFunction()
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
    delete groupByKeySelector;
    delete resultRow;
    delete reuseAggValue;
}

void RowTimeRangeBoundedPrecedingFunction::parseDescription(const nlohmann::json& config)
{
    // Defense in depth: the factory only routes here for this very name.
    if (!config.contains("processFunction") ||
        config["processFunction"].get<std::string>() != PROCESS_FUNCTION_NAME) {
        throw std::runtime_error(
            "RowTimeRangeBoundedPrecedingFunction: description processFunction mismatch: " + config.dump());
    }

    // RANGE frame boundary in milliseconds (Java: precedingOffset =
    // -boundaryValue, the interval's millis).
    if (!config.contains("precedingTimeBoundary") || !config["precedingTimeBoundary"].is_number_integer()) {
        throw std::runtime_error("RowTimeRangeBoundedPrecedingFunction: missing or invalid precedingTimeBoundary");
    }
    precedingTimeBoundary = config["precedingTimeBoundary"].get<long>();
    if (precedingTimeBoundary <= 0) {
        throw std::runtime_error(
            "RowTimeRangeBoundedPrecedingFunction: precedingTimeBoundary must be positive, got " +
            std::to_string(precedingTimeBoundary));
    }

    // The event-time column index is what separates the RowTime family from
    // the ProcTime one.
    if (!config.contains("rowTimeIdx") || !config["rowTimeIdx"].is_number_integer()) {
        throw std::runtime_error("RowTimeRangeBoundedPrecedingFunction: missing or invalid rowTimeIdx");
    }
    rowTimeIdx = config["rowTimeIdx"].get<int>();
    if (rowTimeIdx < 0) {
        throw std::runtime_error(
            "RowTimeRangeBoundedPrecedingFunction: rowTimeIdx must be a non-negative column index, got " +
            std::to_string(rowTimeIdx));
    }

    if (!config.contains("inputTypes") || !config["inputTypes"].is_array() || config["inputTypes"].empty()) {
        throw std::runtime_error("RowTimeRangeBoundedPrecedingFunction: missing or empty inputTypes");
    }
    inputTypes = config["inputTypes"].get<std::vector<std::string>>();
    if (rowTimeIdx >= static_cast<int>(inputTypes.size())) {
        throw std::runtime_error(
            "RowTimeRangeBoundedPrecedingFunction: rowTimeIdx " + std::to_string(rowTimeIdx) +
            " out of range of inputTypes arity " + std::to_string(inputTypes.size()));
    }

    if (!config.contains("outputTypes") || !config["outputTypes"].is_array()) {
        throw std::runtime_error("RowTimeRangeBoundedPrecedingFunction: missing outputTypes");
    }
    outputTypes = config["outputTypes"].get<std::vector<std::string>>();

    // grouping may be an empty array (OVER () = single global partition).
    if (!config.contains("grouping") || !config["grouping"].is_array()) {
        throw std::runtime_error("RowTimeRangeBoundedPrecedingFunction: missing or invalid grouping");
    }
    groupingIndices = config["grouping"].get<std::vector<int>>();

    if (!config.contains("aggInfoList") || !config["aggInfoList"].contains("aggregateCalls") ||
        !config["aggInfoList"]["aggregateCalls"].is_array() ||
        config["aggInfoList"]["aggregateCalls"].empty()) {
        throw std::runtime_error(
            "RowTimeRangeBoundedPrecedingFunction: missing or empty aggInfoList.aggregateCalls");
    }
    aggInfoList = config["aggInfoList"];
    accTypes = aggInfoList["accTypes"].get<std::vector<std::string>>();
    aggValueTypes = aggInfoList["aggValueTypes"].get<std::vector<std::string>>();

    // Over output row = (all input columns || one column per aggregate value).
    if (outputTypes.size() != inputTypes.size() + aggValueTypes.size()) {
        throw std::runtime_error(
            "RowTimeRangeBoundedPrecedingFunction: outputTypes arity mismatch (expected input + aggValueTypes)");
    }

    // Whitelist check as the last line of defence; the real gate is the
    // OmniAdaptor Validate strategy.
    for (const auto& aggCall : aggInfoList["aggregateCalls"]) {
        const std::string name = aggCall["name"].get<std::string>();
        const std::string aggType = extractAggName(name);
        if (aggType == "NONE") {
            throw std::runtime_error("RowTimeRangeBoundedPrecedingFunction: unsupported aggregate: " + name);
        }
        // 2026-12-29 SIT OverAggregate_009: MAX/MIN are supported on the
        // bounded frames now - MinMaxFunction keeps a keyed value->count
        // multiset (the Flink MaxWithRetract/MinWithRetract MapView shape)
        // so retract() recomputes the extreme after eviction. The multiset is
        // long-keyed, so MAX/MIN stay limited to the numeric orderable
        // argument types; anything else still fails loudly here.
        if (aggType == "MAX" || aggType == "MIN") {
            if (!aggCall.contains("argIndexes") || !aggCall["argIndexes"].is_array() ||
                aggCall["argIndexes"].size() != 1) {
                throw std::runtime_error(
                    "RowTimeRangeBoundedPrecedingFunction: MAX/MIN require exactly one argument: " + name);
            }
            const int argIndex = aggCall["argIndexes"][0].get<int>();
            if (argIndex < 0 || argIndex >= static_cast<int>(inputTypes.size())) {
                throw std::runtime_error(
                    "RowTimeRangeBoundedPrecedingFunction: MAX/MIN argument index out of range: " + name);
            }
            const DataTypeId argTypeId = LogicalType::flinkTypeToOmniTypeId(inputTypes[argIndex]);
            switch (argTypeId) {
                case DataTypeId::OMNI_INT:
                case DataTypeId::OMNI_LONG:
                case DataTypeId::OMNI_TIMESTAMP:
                    break;
                default:
                    throw std::runtime_error(
                        "RowTimeRangeBoundedPrecedingFunction: MAX/MIN on the bounded RANGE window require an "
                        "INT/BIGINT/TIMESTAMP argument (the retract multiset is long-keyed): " +
                        name);
            }
        }
    }
}

void RowTimeRangeBoundedPrecedingFunction::initAggFunctions(int& accStartingIndex, int& aggValueIndex)
{
    functions.clear();

    std::vector<OverAggCallMeta> metas;
    const auto& aggregateCalls = aggInfoList["aggregateCalls"];
    metas.reserve(aggregateCalls.size());
    for (size_t i = 0; i < aggregateCalls.size(); ++i) {
        const auto& aggCall = aggregateCalls[i];
        if (!aggCall.contains("name") || !aggCall["name"].is_string()) {
            throw std::runtime_error("RowTimeRangeBoundedPrecedingFunction: aggregateCalls missing 'name'");
        }
        if (!aggCall.contains("filterArg") || !aggCall["filterArg"].is_number_integer()) {
            throw std::runtime_error("RowTimeRangeBoundedPrecedingFunction: aggregateCalls missing 'filterArg'");
        }
        if (!aggCall.contains("argIndexes") || !aggCall["argIndexes"].is_array()) {
            throw std::runtime_error("RowTimeRangeBoundedPrecedingFunction: aggregateCalls missing 'argIndexes'");
        }

        OverAggCallMeta meta;
        meta.aggFuncIndex = static_cast<int>(i);
        meta.aggTypeStr = aggCall["name"].get<std::string>();
        meta.aggType = extractAggName(meta.aggTypeStr);
        meta.filterIndex = aggCall["filterArg"].get<int>();
        meta.argIndexes = aggCall["argIndexes"].get<std::vector<int>>();
        meta.aggIndex = meta.argIndexes.empty() ? -1 : meta.argIndexes[0];
        if (meta.aggIndex != -1 &&
            (meta.aggIndex < 0 || meta.aggIndex >= static_cast<int>(inputTypes.size()))) {
            throw std::runtime_error(
                "RowTimeRangeBoundedPrecedingFunction: aggregate arg index out of range: " +
                std::to_string(meta.aggIndex));
        }

        if (meta.aggType == "COUNT") {
            if (meta.argIndexes.size() > 1) {
                throw std::runtime_error("RowTimeRangeBoundedPrecedingFunction: COUNT takes at most one argument");
            }
        } else { // SUM / MAX / MIN
            if (meta.argIndexes.size() != 1) {
                throw std::runtime_error(
                    "RowTimeRangeBoundedPrecedingFunction: " + meta.aggType + " requires exactly one argument");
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
                "RowTimeRangeBoundedPrecedingFunction: unsupported aggregate: " + meta.aggTypeStr);
        }
        functions.push_back(function);
    }

    // Slot assignment (mirrors GroupAggFunction::InitAggFunctions).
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

void RowTimeRangeBoundedPrecedingFunction::open(const Configuration& parameters)
{
    LOG("RowTimeRangeBoundedPrecedingFunction open() running");

    auto* runtimeContext = static_cast<StreamingRuntimeContext<RowData*>*>(getRuntimeContext());

    // ---- four states, names and layouts mirroring the Java operator ----
    omnistream::RowType accRowType(true, this->accTypes);
    auto accRowTypeInfo = InternalTypeInfo::ofRowType(&accRowType);
    auto* accDesc = new ValueStateDescriptor<RowData*>("accState", accRowTypeInfo);
    accDesc->SetStateSerializer(accRowTypeInfo->getTypeSerializer());
    accState = runtimeContext->getState<RowData*>(accDesc);

    auto* lastTriggeringTsDesc = new ValueStateDescriptor<int64_t>("lastTriggeringTsState", new LongSerializer());
    lastTriggeringTsState = runtimeContext->getState<int64_t>(lastTriggeringTsDesc);

    auto* cleanupTsDesc = new ValueStateDescriptor<int64_t>("cleanupTsState", new LongSerializer());
    cleanupTsState = runtimeContext->getState<int64_t>(cleanupTsDesc);

    // Java: MapStateDescriptor<Long, List<RowData>> inputState
    // ("inputState", LONG_TYPE_INFO, new ListTypeInfo<>(inputType)); the
    // timestamp key is wrapped into a one-column BinaryRowData (the TopN
    // "data-state" shape, ROW_BK + ROW_LIST_BK), same convention as the other
    // over variants.
    omnistream::RowType inputRowType(true, this->inputTypes);
    auto* listSerializer = new BinaryRowDataListSerializer(
        static_cast<int>(inputTypes.size()), new RowDataSerializer(&inputRowType));
    omnistream::RowType tsRowType(false, std::vector<std::string>{"BIGINT"});
    auto* inputDesc = new MapStateDescriptor<RowData*, std::vector<RowData*>*>(
        "inputState", new RowDataSerializer(&tsRowType), listSerializer);
    inputDesc->setKeyValueBackendTypeId(BackendDataType::ROW_BK, BackendDataType::ROW_LIST_BK);
    inputState = runtimeContext->getMapState<RowData*, std::vector<RowData*>*>(inputDesc);

    if (dynamic_cast<RocksdbValueState<RowData*, VoidNamespace, RowData*>*>(accState)) {
        this->backend = 2;
    }

    int accStartingIndex = 0;
    int aggValueIndex = 0;
    initAggFunctions(accStartingIndex, aggValueIndex);

    if (accStartingIndex != accumulatorArity) {
        throw std::runtime_error(
            "RowTimeRangeBoundedPrecedingFunction open: acc slot count " + std::to_string(accStartingIndex) +
            " != accTypes arity " + std::to_string(accumulatorArity));
    }
    if (aggValueIndex != aggValueArity) {
        throw std::runtime_error(
            "RowTimeRangeBoundedPrecedingFunction open: aggValue slot count " + std::to_string(aggValueIndex) +
            " != aggValueTypes arity " + std::to_string(aggValueArity));
    }

    resultRow = new JoinedRowData();
    reuseAggValue = BinaryRowData::createBinaryRowDataWithMem(aggValueArity);
}

void RowTimeRangeBoundedPrecedingFunction::clearRocksEntriesCacheIfNecessary()
{
    if (backend == 2) {
        auto* rocksInputState =
            dynamic_cast<RocksdbMapState<RowData*, VoidNamespace, RowData*, std::vector<RowData*>*>*>(inputState);
        if (rocksInputState != nullptr) {
            rocksInputState->clearEntriesCache();
        }
    }
}

void RowTimeRangeBoundedPrecedingFunction::registerCleanupTimer(Context* ctx, int64_t timestamp)
{
    // Java registerCleanupTimer: calculate the safe timestamp to cleanup
    // states. The cleanup timer shares the event-time domain with the
    // calculation timers, so onTimer discriminates via the cleanupTsState
    // value (a firing at or beyond it is a cleanup). An existing earlier
    // data timer is NOT deleted - it may still be a calculation timer
    // (Java TODO: timer namespaces).
    const int64_t minCleanupTimestamp = timestamp + precedingTimeBoundary + 1;
    const int64_t maxCleanupTimestamp = timestamp + static_cast<int64_t>(precedingTimeBoundary * 1.5) + 1;
    // 0 reads back for Java's null (the native ValueState<int64_t> default).
    const int64_t curCleanupTimestamp = cleanupTsState->value();
    if (curCleanupTimestamp == 0 || curCleanupTimestamp < minCleanupTimestamp) {
        ctx->timerService()->registerEventTimeTimer(maxCleanupTimestamp);
        cleanupTsState->update(maxCleanupTimestamp);
    }
}

void RowTimeRangeBoundedPrecedingFunction::processRowForKey(RowData* input, int64_t triggeringTs, Context* ctx)
{
    // triggering timestamp for trigger calculation; lateness is judged
    // against the last FIRED timestamp (Java: null -> 0L; the native
    // ValueState<int64_t> reads 0 when absent).
    const int64_t lastTriggeringTs = lastTriggeringTsState->value();

    if (triggeringTs > lastTriggeringTs) {
        // The bucket keeps its OWN copy of the row (same ownership reasoning
        // as the ROWS-bounded variant).
        BinaryRowData* tsKey = makeTsKeyRow(triggeringTs);
        auto bucketOpt = inputState->get(tsKey);
        if (bucketOpt.has_value()) {
            std::vector<RowData*>* bucket = *bucketOpt;
            bucket->push_back(input->copy());
            inputState->put(tsKey, bucket);
            delete tsKey;
            if (backend == 2) {
                for (auto* row : *bucket) {
                    delete row;
                }
                delete bucket;
            }
        } else {
            auto* bucket = new std::vector<RowData*>();
            bucket->push_back(input->copy());
            inputState->put(tsKey, bucket);
            if (backend == 2) {
                for (auto* row : *bucket) {
                    delete row;
                }
                delete bucket;
                delete tsKey;
            }
            // register event time timer on the timestamp's first appearance
            ctx->timerService()->registerEventTimeTimer(triggeringTs);
        }
        registerCleanupTimer(ctx, triggeringTs);
    } else {
        // discard late record (Java: numLateRecordsDropped.inc())
        ++numLateRecordsDropped;
        LOG("RowTimeRangeBoundedPrecedingFunction: late record dropped, ts=" << triggeringTs
                                                                            << ", lastTriggeringTs=" << lastTriggeringTs);
    }
}

void RowTimeRangeBoundedPrecedingFunction::processElement(
    RowData* input, Context* ctx, TimestampedCollector* out)
{
    (void)out; // buffering path: nothing is emitted here
    const int64_t triggeringTs = *input->getLong(rowTimeIdx);
    processRowForKey(input, triggeringTs, ctx);
}

void RowTimeRangeBoundedPrecedingFunction::processBatch(
    omnistream::VectorBatch* inputBatch,
    KeyedProcessFunction<RowData*, RowData*, RowData*>::Context& ctx,
    TimestampedCollector& out)
{
    (void)out; // buffering path: outputs happen in onTimer only
    auto rowCount = inputBatch->GetRowCount();
    if (rowCount < 0) {
        delete inputBatch;
        return;
    }

    // v1: row-at-a-time over the batch; the event timestamp is read from the
    // rowTimeIdx column of each row (Java: input.getLong(rowTimeIdx)).
    for (int i = 0; i < rowCount; ++i) {
        RowData* key = groupByKeySelector->getKey(inputBatch, i);
        ctx.setCurrentKey(key);
        RowData* row = materialiseRow(inputBatch, i);
        const int64_t triggeringTs = *row->getLong(rowTimeIdx);
        processRowForKey(row, triggeringTs, &ctx);
        delete row;
        delete key;
    }

    delete inputBatch;
}

void RowTimeRangeBoundedPrecedingFunction::onTimer(
    long timestamp, OnTimerContext* ctx, TimestampedCollector* out)
{
    // All timers here are event-time (both cleanup and calculation); the
    // processing-time branch is defensive only (v1 registers none).
    if (ctx->timeDomain() == TimeDomain::PROCESSING_TIME) {
        return;
    }

    // if cleanupTsState has been updated and the firing reached it, it is
    // safe to clean up every state (Java: null -> nothing to clean).
    const int64_t cleanupTimestamp = cleanupTsState->value();
    if (cleanupTimestamp != 0 && cleanupTimestamp <= timestamp) {
        inputState->clear();
        accState->clear();
        lastTriggeringTsState->clear();
        cleanupTsState->clear();
        clearRocksEntriesCacheIfNecessary();
        for (auto* func : functions) {
            func->cleanup();
        }
        return;
    }

    // gets all window data from state for the calculation
    std::vector<RowData*>* inputs = nullptr;
    {
        BinaryRowData* tsKey = makeTsKeyRow(timestamp);
        auto bucketOpt = inputState->get(tsKey);
        if (bucketOpt.has_value()) {
            inputs = *bucketOpt;
        }
        delete tsKey;
    }

    if (inputs != nullptr) {
        RowData* accumulators = accState->value();
        if (accumulators == nullptr) {
            accumulators = BinaryRowData::createBinaryRowDataWithMem(accumulatorArity);
            for (auto* func : functions) {
                func->createAccumulators(static_cast<BinaryRowData*>(accumulators));
            }
        }
        for (auto* func : functions) {
            func->setAccumulators(accumulators);
            func->setCurrentGroupKey(ctx->getCurrentKey());
            func->setBackend(backend);
        }

        // keep up timestamps of retract data
        std::vector<int64_t> retractTsList;

        // do retraction: every buffered timestamp farther than the boundary
        // from the fired timestamp slides out of the window.
        // entries() hands out the state's own map (heap: the live map,
        // RocksDB: the per-key entriesCache) - read-only traversal.
        {
            clearRocksEntriesCacheIfNecessary();
            auto* entries = inputState->entries();
            if (entries != nullptr) {
                for (auto& entry : *entries) {
                    const int64_t dataTs = *entry.first->getLong(0);
                    if (timestamp - dataTs > precedingTimeBoundary) {
                        // the same-timestamp bucket of the firing may also
                        // appear here when it lies outside its own window
                        // (Java: offset > precedingOffset covers dataTs >
                        // timestamp only when precedingTimeBoundary < 0,
                        // which cannot happen - the branch is purely the
                        // "older than the window" side).
                        BinaryRowData* retractKey = makeTsKeyRow(dataTs);
                        std::vector<RowData*>* retractDataList = nullptr;
                        auto retractOpt = inputState->get(retractKey);
                        if (retractOpt.has_value()) {
                            retractDataList = *retractOpt;
                        }
                        delete retractKey;
                        if (retractDataList != nullptr) {
                            for (RowData* retractRow : *retractDataList) {
                                for (auto* func : functions) {
                                    func->retract(retractRow);
                                }
                            }
                            retractTsList.push_back(dataTs);
                            // Heap: retractDataList is the state-owned
                            // vector, freed by the remove below. RocksDB: the
                            // get() copy is ours - the remove only touches
                            // the backend, so free it here.
                            if (backend == 2) {
                                for (auto* row : *retractDataList) {
                                    delete row;
                                }
                                delete retractDataList;
                            }
                        } else {
                            // Does not retract values which are outside of
                            // window if the state is cleared already (Java
                            // LOG.warns about state ttl).
                            LOG("RowTimeRangeBoundedPrecedingFunction: state already cleared for ts=" << dataTs);
                        }
                    }
                }
            }
        }

        // do accumulation: ALL rows of the fired timestamp (RANGE: they are
        // peers and share one window).
        for (RowData* curRow : *inputs) {
            for (auto* func : functions) {
                func->accumulate(curRow);
            }
        }

        // get aggregate result (once - every row of the timestamp shares it)
        materialiseAggValue();

        // copy forwarded fields to output row and emit output row
        for (RowData* curRow : *inputs) {
            collectedRows.push_back(curRow->copy());
            collectedAggValues.push_back(reuseAggValue->copy());
            collectedRowKinds.push_back(RowKind::INSERT);
        }

        // remove the data that has been retracted
        for (int64_t retractTs : retractTsList) {
            BinaryRowData* retractKey = makeTsKeyRow(retractTs);
            std::vector<RowData*>* bucket = nullptr;
            auto bucketOpt = inputState->get(retractKey);
            if (bucketOpt.has_value()) {
                bucket = *bucketOpt;
            }
            inputState->remove(retractKey);
            delete retractKey;
            if (bucket != nullptr) {
                for (auto* row : *bucket) {
                    delete row;
                }
                delete bucket;
            }
            clearRocksEntriesCacheIfNecessary();
        }

        // update the value of accumulators for future incremental computation
        for (auto* func : functions) {
            func->getAccumulators(static_cast<BinaryRowData*>(accumulators));
        }
        accState->update(accumulators);
        // RocksDB: the accumulator row is a caller-owned copy; heap keeps the
        // backend-owned stored row.
        if (backend == 2) {
            delete accumulators;
        }

        // The inputs bucket stays in inputState (its rows belong to the
        // window until they slide out); on RocksDB the get() copy is ours.
        if (backend == 2) {
            for (auto* row : *inputs) {
                delete row;
            }
            delete inputs;
        }
    }

    lastTriggeringTsState->update(timestamp);

    flushCollected(*out);
}

void RowTimeRangeBoundedPrecedingFunction::materialiseAggValue()
{
    for (auto* func : functions) {
        if (func->hasAggOutput()) {
            func->getValue(reuseAggValue);
        }
    }
}

BinaryRowData* RowTimeRangeBoundedPrecedingFunction::makeTsKeyRow(int64_t ts) const
{
    // inputState keys are one-column BIGINT rows holding the event timestamp
    // (the wrapped Java Long key).
    BinaryRowData* key = BinaryRowData::createBinaryRowDataWithMem(1);
    key->setLong(0, ts);
    return key;
}

RowData* RowTimeRangeBoundedPrecedingFunction::materialiseRow(omnistream::VectorBatch* batch, int rowId)
{
    // Same pattern as the ProcTime variants: materialise one owned
    // BinaryRowData from the columnar batch, dispatching on the JSON
    // inputTypes. Covers the v1 rowtime over whitelist: BIGINT / INTEGER /
    // DOUBLE / BOOLEAN / STRING / VARCHAR / CHAR / DATE / TIME / TIMESTAMP.
    int colsCount = batch->GetVectorCount();
    if (colsCount != static_cast<int>(inputTypes.size())) {
        throw std::runtime_error(
            "RowTimeRangeBoundedPrecedingFunction: batch column count " + std::to_string(colsCount) +
            " != described inputTypes arity " + std::to_string(inputTypes.size()));
    }
    BinaryRowData* row = BinaryRowData::createBinaryRowDataWithMem(colsCount);
    for (int32_t i = 0; i < colsCount; i++) {
        // Preserve the input NULL bit BEFORE any setter: every setter marks
        // its field non-null, so skipping this check would materialise SQL
        // NULLs as default values - COUNT(col) would then count NULL rows and
        // pass-through columns would lose their NULLs. Same shape as
        // VectorBatch::extractRowData.
        if (batch->Get(i)->IsNull(rowId)) {
            row->setNullAt(i);
            continue;
        }
        const std::string& typeStr = inputTypes[i];
        const DataTypeId typeId = LogicalType::flinkTypeToOmniTypeId(typeStr);
        switch (typeId) {
            case DataTypeId::OMNI_LONG:
            case DataTypeId::OMNI_DECIMAL64:
            case DataTypeId::OMNI_TIME_WITHOUT_TIME_ZONE:
            case DataTypeId::OMNI_TIMESTAMP_WITHOUT_TIME_ZONE:
            case DataTypeId::OMNI_TIMESTAMP_WITH_TIME_ZONE:
            case DataTypeId::OMNI_TIMESTAMP_WITH_LOCAL_TIME_ZONE:
            case DataTypeId::OMNI_TIMESTAMP: {
                row->setLong(
                    i, reinterpret_cast<omniruntime::vec::Vector<int64_t>*>(batch->Get(i))->GetValue(rowId));
                break;
            }
            case DataTypeId::OMNI_INT:
            case DataTypeId::OMNI_DATE32: {
                row->setInt(
                    i, reinterpret_cast<omniruntime::vec::Vector<int32_t>*>(batch->Get(i))->GetValue(rowId));
                break;
            }
            case DataTypeId::OMNI_DOUBLE: {
                // Native 8-byte IEEE754 slot (Java BinaryRowData equivalent):
                // setDouble keeps the exact bits; an arithmetic setLong would
                // silently truncate 3.14 to 3.
                row->setDouble(
                    i, reinterpret_cast<omniruntime::vec::Vector<double>*>(batch->Get(i))->GetValue(rowId));
                break;
            }
            case DataTypeId::OMNI_BOOLEAN: {
                row->setBool(i, reinterpret_cast<omniruntime::vec::Vector<bool>*>(batch->Get(i))->GetValue(rowId));
                break;
            }
            case DataTypeId::OMNI_CHAR:
            case DataTypeId::OMNI_VARCHAR: {
                std::string_view str = reinterpret_cast<
                    omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>*>(
                    batch->Get(i))
                              ->GetValue(rowId);
                // 2026-12-28 SIT over007 coredump fix: the old code wrapped a
                // unique_ptr-owned std::u32string in a stack BinaryStringData,
                // but ~LazyBinaryFormat deletes `object` -- the unique_ptr
                // then freed the same string again (double free -> SIGSEGV in
                // free(), taking down the whole taskexecutor). The
                // string_view overload instead wraps the batch's own UTF-8
                // bytes non-owning: no double free and no extra allocation;
                // it also stops the u32string path from re-encoding every
                // UTF-8 byte as its own code point (non-ASCII was mangled).
                BinaryStringData strData(str);
                row->setString(i, &strData);
                break;
            }
            default: {
                delete row;
                throw std::runtime_error(
                    "RowTimeRangeBoundedPrecedingFunction: unsupported input column type: " + typeStr);
            }
        }
    }
    row->setRowKind(batch->getRowKind(rowId));
    return row;
}

void RowTimeRangeBoundedPrecedingFunction::flushCollected(TimestampedCollector& out)
{
    if (collectedRows.empty()) {
        return;
    }
    omnistream::VectorBatch* outputBatch = createOutputBatch();
    out.collect(outputBatch);
}

omnistream::VectorBatch* RowTimeRangeBoundedPrecedingFunction::createOutputBatch()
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
            case DataTypeId::OMNI_DECIMAL64: {
                // DECIMAL64 shares the int64 physical slot but must keep its
                // own vector type id: downstream readers dispatch on
                // GetTypeId() (e.g. decimal sink formatting) and would treat
                // a default-constructed int64 vector as a plain LONG. Same
                // explicit-id convention as StreamCalcBatch/StreamingJoinOperator.
                auto* vector = new omniruntime::vec::Vector<int64_t>(numRows, DataTypeId::OMNI_DECIMAL64);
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
            case DataTypeId::OMNI_LONG:
            case DataTypeId::OMNI_TIME_WITHOUT_TIME_ZONE:
            case DataTypeId::OMNI_TIMESTAMP_WITHOUT_TIME_ZONE:
            case DataTypeId::OMNI_TIMESTAMP_WITH_TIME_ZONE:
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
            case DataTypeId::OMNI_INT:
            case DataTypeId::OMNI_DATE32: {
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
                // reinterpret the IEEE754 bits.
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
                        vector->SetValue(rowIndex, *src[rowIndex]->getBool(srcCol));
                    }
                }
                outputBatch->Append(vector);
                break;
            }
            case DataTypeId::OMNI_CHAR:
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
                    "RowTimeRangeBoundedPrecedingFunction: unsupported output column type: " +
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

JoinedRowData* RowTimeRangeBoundedPrecedingFunction::getResultRow()
{
    return resultRow;
}

ValueState<RowData*>* RowTimeRangeBoundedPrecedingFunction::getValueState()
{
    return accState;
}

void RowTimeRangeBoundedPrecedingFunction::close()
{
}

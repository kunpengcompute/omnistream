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

#include "AbstractRowTimeUnboundedPrecedingOver.h"

#include <regex>
#include <utility>

#include "runtime/generated/function/CountFunction.h"
#include "runtime/generated/function/MinMaxFunction.h"
#include "runtime/generated/function/SumFunction.h"
#include "table/runtime/generated/GeneratedAggsHandleFunctionMinMax.h"
#include "core/typeutils/LongSerializer.h"
#include "table/typeutils/BinaryRowDataListSerializer.h"
#include "table/typeutils/RowDataSerializer.h"

namespace {

// Same over-aggregate whitelist as the ProcTime variants: SUM / SUM0 / COUNT /
// MAX / MIN (see ProcTimeRowsBoundedPrecedingFunction).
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

AbstractRowTimeUnboundedPrecedingOver::AbstractRowTimeUnboundedPrecedingOver(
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
                "AbstractRowTimeUnboundedPrecedingOver: grouping index out of range: " + std::to_string(index));
        }
        keyedTypes.push_back(LogicalType::flinkTypeToOmniTypeId(inputTypes[index]));
    }
    groupByKeySelector = new KeySelector<RowData*>(keyedTypes, groupingIndices);
}

AbstractRowTimeUnboundedPrecedingOver::~AbstractRowTimeUnboundedPrecedingOver()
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

void AbstractRowTimeUnboundedPrecedingOver::parseDescription(const nlohmann::json& config)
{
    // Defense in depth: the factory only routes the two UNBOUNDED markers
    // (RowTimeRowsUnboundedPrecedingFunction / RowTimeRangeUnboundedPreceding-
    // Function) here; anything else must fail fast instead of mis-executing.
    if (!config.contains("processFunction") || !config["processFunction"].is_string()) {
        throw std::runtime_error(
            "AbstractRowTimeUnboundedPrecedingOver: description has no processFunction marker: " + config.dump());
    }
    const std::string processFunction = config["processFunction"].get<std::string>();
    if (processFunction != "RowTimeRowsUnboundedPrecedingFunction" &&
        processFunction != "RowTimeRangeUnboundedPrecedingFunction") {
        throw std::runtime_error(
            "AbstractRowTimeUnboundedPrecedingOver: unexpected processFunction: " + processFunction);
    }

    // The event-time column index is what separates the RowTime family from
    // the ProcTime one (Java: rowTimeIdx >= 0 selects the RowTime functions).
    if (!config.contains("rowTimeIdx") || !config["rowTimeIdx"].is_number_integer()) {
        throw std::runtime_error("AbstractRowTimeUnboundedPrecedingOver: missing or invalid rowTimeIdx");
    }
    rowTimeIdx = config["rowTimeIdx"].get<int>();
    if (rowTimeIdx < 0 || rowTimeIdx > 1000) {
        throw std::runtime_error(
            "AbstractRowTimeUnboundedPrecedingOver: rowTimeIdx must be a non-negative column index, got " +
            std::to_string(rowTimeIdx));
    }

    if (!config.contains("inputTypes") || !config["inputTypes"].is_array() || config["inputTypes"].empty()) {
        throw std::runtime_error("AbstractRowTimeUnboundedPrecedingOver: missing or empty inputTypes");
    }
    inputTypes = config["inputTypes"].get<std::vector<std::string>>();
    if (rowTimeIdx >= static_cast<int>(inputTypes.size())) {
        throw std::runtime_error(
            "AbstractRowTimeUnboundedPrecedingOver: rowTimeIdx " + std::to_string(rowTimeIdx) +
            " out of range of inputTypes arity " + std::to_string(inputTypes.size()));
    }

    if (!config.contains("outputTypes") || !config["outputTypes"].is_array()) {
        throw std::runtime_error("AbstractRowTimeUnboundedPrecedingOver: missing outputTypes");
    }
    outputTypes = config["outputTypes"].get<std::vector<std::string>>();

    // grouping may be an empty array (OVER () = single global partition).
    if (!config.contains("grouping") || !config["grouping"].is_array()) {
        throw std::runtime_error("AbstractRowTimeUnboundedPrecedingOver: missing or invalid grouping");
    }
    groupingIndices = config["grouping"].get<std::vector<int>>();

    if (!config.contains("aggInfoList") || !config["aggInfoList"].contains("aggregateCalls") ||
        !config["aggInfoList"]["aggregateCalls"].is_array() ||
        config["aggInfoList"]["aggregateCalls"].empty()) {
        throw std::runtime_error(
            "AbstractRowTimeUnboundedPrecedingOver: missing or empty aggInfoList.aggregateCalls");
    }
    aggInfoList = config["aggInfoList"];
    accTypes = aggInfoList["accTypes"].get<std::vector<std::string>>();
    aggValueTypes = aggInfoList["aggValueTypes"].get<std::vector<std::string>>();

    // Over output row = (all input columns || one column per aggregate value).
    if (outputTypes.size() != inputTypes.size() + aggValueTypes.size()) {
        throw std::runtime_error(
            "AbstractRowTimeUnboundedPrecedingOver: outputTypes arity mismatch (expected input + aggValueTypes)");
    }

    // Whitelist check as the last line of defence; the real gate is the
    // OmniAdaptor Validate strategy, which keeps non-whitelisted plans on the
    // Java path so this throw is never reached in production.
    for (const auto& aggCall : aggInfoList["aggregateCalls"]) {
        const std::string name = aggCall["name"].get<std::string>();
        const std::string aggType = extractAggName(name);
        if (aggType == "NONE") {
            throw std::runtime_error("AbstractRowTimeUnboundedPrecedingOver: unsupported aggregate: " + name);
        }
    }
}

void AbstractRowTimeUnboundedPrecedingOver::initAggFunctions(int& accStartingIndex, int& aggValueIndex)
{
    functions.clear();

    std::vector<OverAggCallMeta> metas;
    const auto& aggregateCalls = aggInfoList["aggregateCalls"];
    metas.reserve(aggregateCalls.size());
    for (size_t i = 0; i < aggregateCalls.size(); ++i) {
        const auto& aggCall = aggregateCalls[i];
        if (!aggCall.contains("name") || !aggCall["name"].is_string()) {
            throw std::runtime_error("AbstractRowTimeUnboundedPrecedingOver: aggregateCalls missing 'name'");
        }
        if (!aggCall.contains("filterArg") || !aggCall["filterArg"].is_number_integer()) {
            throw std::runtime_error("AbstractRowTimeUnboundedPrecedingOver: aggregateCalls missing 'filterArg'");
        }
        if (!aggCall.contains("argIndexes") || !aggCall["argIndexes"].is_array()) {
            throw std::runtime_error("AbstractRowTimeUnboundedPrecedingOver: aggregateCalls missing 'argIndexes'");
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
                "AbstractRowTimeUnboundedPrecedingOver: aggregate arg index out of range: " +
                std::to_string(meta.aggIndex));
        }

        if (meta.aggType == "COUNT") {
            if (meta.argIndexes.size() > 1) {
                throw std::runtime_error("AbstractRowTimeUnboundedPrecedingOver: COUNT takes at most one argument");
            }
        } else { // SUM / MAX / MIN
            if (meta.argIndexes.size() != 1) {
                throw std::runtime_error(
                    "AbstractRowTimeUnboundedPrecedingOver: " + meta.aggType + " requires exactly one argument");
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
            function = new MinMaxFunction(meta.aggIndex, meta.aggDataType, -1, -1, MAX_FUNC, meta.filterIndex);
        } else if (meta.aggType == "MIN") {
            function = new MinMaxFunction(meta.aggIndex, meta.aggDataType, -1, -1, MIN_FUNC, meta.filterIndex);
        } else if (meta.aggType == "SUM") {
            function = new SumFunction(meta.aggIndex, meta.aggDataType, -1, -1, meta.filterIndex);
        } else {
            throw std::runtime_error(
                "AbstractRowTimeUnboundedPrecedingOver: unsupported aggregate: " + meta.aggTypeStr);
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

void AbstractRowTimeUnboundedPrecedingOver::open(const Configuration& parameters)
{
    LOG("AbstractRowTimeUnboundedPrecedingOver open() running");

    auto* runtimeContext = static_cast<StreamingRuntimeContext<RowData*>*>(getRuntimeContext());

    // ---- two states, names and layouts mirroring the Java base class ----
    omnistream::RowType accRowType(true, this->accTypes);
    auto accRowTypeInfo = InternalTypeInfo::ofRowType(&accRowType);
    auto* accDesc = new ValueStateDescriptor<RowData*>("accState", accRowTypeInfo);
    accDesc->SetStateSerializer(accRowTypeInfo->getTypeSerializer());
    accState = runtimeContext->getState<RowData*>(accDesc);

    // Java: MapStateDescriptor<Long, List<RowData>> inputState
    // ("inputState", LONG_TYPE_INFO, new ListTypeInfo<>(inputType)). The
    // native backends have no BIGINT-key / row-list-value MapState, so the
    // timestamp key is wrapped into a one-column BinaryRowData and the state
    // uses the TopN "data-state" shape MapState<RowData, List<RowData>>
    // (ROW_BK + ROW_LIST_BK), same convention as the ProcTime variants.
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
            "AbstractRowTimeUnboundedPrecedingOver open: acc slot count " + std::to_string(accStartingIndex) +
            " != accTypes arity " + std::to_string(accumulatorArity));
    }
    if (aggValueIndex != aggValueArity) {
        throw std::runtime_error(
            "AbstractRowTimeUnboundedPrecedingOver open: aggValue slot count " + std::to_string(aggValueIndex) +
            " != aggValueTypes arity " + std::to_string(aggValueArity));
    }

    sortedTimestamps.clear();
    resultRow = new JoinedRowData();
    reuseAggValue = BinaryRowData::createBinaryRowDataWithMem(aggValueArity);
}

void AbstractRowTimeUnboundedPrecedingOver::bindFunctions(RowData* accumulators, RowData* key)
{
    for (auto* func : functions) {
        func->setAccumulators(accumulators);
        func->setCurrentGroupKey(key);
        func->setBackend(backend);
    }
}

void AbstractRowTimeUnboundedPrecedingOver::bufferRow(RowData* input, int64_t timestamp)
{
    // The bucket keeps its OWN copy of the row: the onTimer output path
    // snapshots buffered rows into collectedRows and the removal below frees
    // the originals, so sharing the caller's pointer would dangle.
    // Key/vector ownership: the heap backend takes over the key row and the
    // vector on the first put (they live until the bucket is drained); the
    // RocksDB backend serialises both and retains nothing, so its temporary
    // copies are freed right here.
    BinaryRowData* tsKey = makeTsKeyRow(timestamp);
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
    }
}

void AbstractRowTimeUnboundedPrecedingOver::removeBucketAndFree(int64_t ts)
{
    // Drain one timestamp bucket: drop the state entry and free its rows.
    // Heap: the entry's stored key row is orphaned by remove() (accepted
    // bounded leak, same as the ProcTime variants); the vector and its rows
    // are ours to free. RocksDB: the get() copy is ours; remove() only
    // touches RocksDB, and the entries() cache must be cleared so a later
    // rescan does not serve the stale bucket.
    BinaryRowData* tsKey = makeTsKeyRow(ts);
    std::vector<RowData*>* bucket = nullptr;
    auto bucketOpt = inputState->get(tsKey);
    if (bucketOpt.has_value()) {
        bucket = *bucketOpt;
    }
    inputState->remove(tsKey);
    delete tsKey;
    if (bucket != nullptr) {
        for (auto* row : *bucket) {
            delete row;
        }
        delete bucket;
    }
    if (backend == 2) {
        auto* rocksInputState =
            dynamic_cast<RocksdbMapState<RowData*, VoidNamespace, RowData*, std::vector<RowData*>*>*>(inputState);
        if (rocksInputState != nullptr) {
            rocksInputState->clearEntriesCache();
        }
    }
}

void AbstractRowTimeUnboundedPrecedingOver::processElement(
    RowData* input, Context* ctx, TimestampedCollector* out)
{
    (void)out; // buffering path: nothing is emitted here
    // Java: registerProcessingCleanupTimer - not modelled in v1
    // (stateCleaningEnabled == false, factory passes 0).

    const int64_t timestamp = *input->getLong(rowTimeIdx);
    const int64_t curWatermark = ctx->timerService()->currentWatermark();

    if (timestamp > curWatermark) {
        // ensure every key just registers one timer
        // default watermark is Long.MIN, avoid overflow we use zero when watermark < 0
        const int64_t triggerTs = curWatermark < 0 ? 0 : curWatermark + 1;
        ctx->timerService()->registerEventTimeTimer(triggerTs);

        // put row into state
        bufferRow(input, timestamp);
    } else {
        // discard late record (Java: numLateRecordsDropped.inc())
        ++numLateRecordsDropped;
        LOG("AbstractRowTimeUnboundedPrecedingOver: late record dropped, ts=" << timestamp
                                                                             << ", watermark=" << curWatermark);
    }
}

void AbstractRowTimeUnboundedPrecedingOver::processBatch(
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
        processElement(row, &ctx, nullptr);
        delete row;
        delete key;
    }

    delete inputBatch;
}

void AbstractRowTimeUnboundedPrecedingOver::onTimer(
    long timestamp, OnTimerContext* ctx, TimestampedCollector* out)
{
    (void)timestamp;
    // v1: no processing-time TTL timers exist (stateCleaningEnabled == false),
    // so a processing-time firing is defensive-only.
    if (ctx->timeDomain() == TimeDomain::PROCESSING_TIME) {
        return;
    }

    auto* entries = inputState->entries();
    const bool hasKeys = entries != nullptr && !entries->empty();
    if (hasKeys) {
        const int64_t curWatermark = ctx->timerService()->currentWatermark();
        bool existEarlyRecord = false;

        // sort the record timestamps (only those <= the watermark).
        // entries() hands out the state's own map (heap: the live map, RocksDB:
        // the per-key entriesCache) - read-only traversal, never freed here.
        for (auto& entry : *entries) {
            // entry.first is owned by the state; read the timestamp column.
            const int64_t recordTime = *entry.first->getLong(0);
            if (recordTime <= curWatermark) {
                insertToSortedList(recordTime);
            } else {
                existEarlyRecord = true;
            }
        }

        // get last accumulator
        RowData* accumulators = accState->value();
        if (accumulators == nullptr) {
            accumulators = BinaryRowData::createBinaryRowDataWithMem(accumulatorArity);
            for (auto* func : functions) {
                func->createAccumulators(static_cast<BinaryRowData*>(accumulators));
            }
        }
        bindFunctions(accumulators, ctx->getCurrentKey());

        // emit the rows in order
        while (!sortedTimestamps.empty()) {
            const int64_t curTimestamp = sortedTimestamps.front();
            sortedTimestamps.pop_front();

            std::vector<RowData*>* curRowList = nullptr;
            {
                BinaryRowData* tsKey = makeTsKeyRow(curTimestamp);
                auto bucketOpt = inputState->get(tsKey);
                if (bucketOpt.has_value()) {
                    curRowList = *bucketOpt;
                }
                delete tsKey;
            }
            if (curRowList != nullptr) {
                // process the same-timestamp rows; ROWS or RANGE semantics
                // differ only inside the subclass hook.
                processElementsWithSameTimestamp(*curRowList);
                if (backend == 2) {
                    for (auto* row : *curRowList) {
                        delete row;
                    }
                    delete curRowList;
                }
            } else {
                // Ignore the same-timestamp rows if the state is cleared
                // already (Java LOG.warns about state ttl).
                LOG("AbstractRowTimeUnboundedPrecedingOver: state already cleared for ts=" << curTimestamp);
            }
            removeBucketAndFree(curTimestamp);
        }

        // update acc state
        for (auto* func : functions) {
            func->getAccumulators(static_cast<BinaryRowData*>(accumulators));
        }
        accState->update(accumulators);
        // RocksDB: the accumulator row is a caller-owned copy - value() hands
        // out a fresh deserialised row and update() only serialises it back.
        // Heap: value() returns the backend-owned stored row, so it stays.
        if (backend == 2) {
            delete accumulators;
        }

        // if there are rows with timestamp > watermark, register a timer for
        // the next watermark
        if (existEarlyRecord) {
            ctx->timerService()->registerEventTimeTimer(curWatermark + 1);
        }
    }

    flushCollected(*out);
}

void AbstractRowTimeUnboundedPrecedingOver::insertToSortedList(int64_t recordTimestamp)
{
    // Java: list-iterator scan from the tail, insert after the first element
    // <= recordTimestamp (equals keep arrival order = stable ascending).
    // Equivalent forward scan: insert before the first element > ts.
    auto it = sortedTimestamps.begin();
    while (it != sortedTimestamps.end() && *it <= recordTimestamp) {
        ++it;
    }
    sortedTimestamps.insert(it, recordTimestamp);
}

void AbstractRowTimeUnboundedPrecedingOver::materialiseAggValue()
{
    for (auto* func : functions) {
        if (func->hasAggOutput()) {
            func->getValue(reuseAggValue);
        }
    }
}

BinaryRowData* AbstractRowTimeUnboundedPrecedingOver::makeTsKeyRow(int64_t ts) const
{
    // inputState keys are one-column BIGINT rows holding the event timestamp
    // (the wrapped Java Long key, see the class comment).
    BinaryRowData* key = BinaryRowData::createBinaryRowDataWithMem(1);
    key->setLong(0, ts);
    return key;
}

RowData* AbstractRowTimeUnboundedPrecedingOver::materialiseRow(omnistream::VectorBatch* batch, int rowId)
{
    // Same pattern as the ProcTime variants: materialise one owned
    // BinaryRowData from the columnar batch, dispatching on the JSON
    // inputTypes. Covers the v1 rowtime over whitelist: BIGINT / INTEGER /
    // DOUBLE / BOOLEAN / STRING / VARCHAR / CHAR / DATE / TIME / TIMESTAMP.
    int colsCount = batch->GetVectorCount();
    if (colsCount != static_cast<int>(inputTypes.size())) {
        throw std::runtime_error(
            "AbstractRowTimeUnboundedPrecedingOver: batch column count " + std::to_string(colsCount) +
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
                    "AbstractRowTimeUnboundedPrecedingOver: unsupported input column type: " + typeStr);
            }
        }
    }
    row->setRowKind(batch->getRowKind(rowId));
    return row;
}

void AbstractRowTimeUnboundedPrecedingOver::flushCollected(TimestampedCollector& out)
{
    if (collectedRows.empty()) {
        return;
    }
    omnistream::VectorBatch* outputBatch = createOutputBatch();
    out.collect(outputBatch);
}

omnistream::VectorBatch* AbstractRowTimeUnboundedPrecedingOver::createOutputBatch()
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
                    "AbstractRowTimeUnboundedPrecedingOver: unsupported output column type: " +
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

JoinedRowData* AbstractRowTimeUnboundedPrecedingOver::getResultRow()
{
    return resultRow;
}

ValueState<RowData*>* AbstractRowTimeUnboundedPrecedingOver::getValueState()
{
    return accState;
}

void AbstractRowTimeUnboundedPrecedingOver::close()
{
}

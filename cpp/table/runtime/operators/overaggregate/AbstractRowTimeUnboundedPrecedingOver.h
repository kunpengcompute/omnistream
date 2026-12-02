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

#ifndef FLINK_TNEL_ABSTRACT_ROW_TIME_UNBOUNDED_PRECEDING_OVER_H
#define FLINK_TNEL_ABSTRACT_ROW_TIME_UNBOUNDED_PRECEDING_OVER_H

#include <list>
#include <nlohmann/json.hpp>
#include <string>
#include <vector>

#include "table/data/RowData.h"
#include "table/data/JoinedRowData.h"
#include "data/binary/BinaryRowData.h"
#include "table/runtime/generated/AggsHandleFunction.h"
#include "table/types/logical/LogicalType.h"
#include "core/api/common/state/MapState.h"
#include "core/api/common/state/MapStateDescriptor.h"
#include "core/api/common/state/ValueState.h"
#include "core/api/common/state/ValueStateDescriptor.h"
#include "functions/OpenContext.h"
#include "functions/RuntimeContext.h"
#include "streaming/api/functions/KeyedProcessFunction.h"
#include "streaming/api/operators/StreamingRuntimeContext.h"
#include "streaming/api/operators/TimestampedCollector.h"
#include "table/data/RowKind.h"
#include "table/runtime/keyselector/KeySelector.h"
#include "table/typeutils/InternalTypeInfo.h"

using namespace omniruntime::type;

/**
 * C++ native counterpart of Flink's
 * org.apache.flink.table.runtime.operators.over.AbstractRowTimeUnboundedPrecedingOver
 * (template-method base of the two event-time UNBOUNDED PRECEDING variants:
 * RowTimeRowsUnboundedPrecedingFunction and RowTimeRangeUnboundedPrecedingFunction).
 *
 *   SELECT ..., SUM(price) OVER (PARTITION BY bidder ORDER BY rowtime
 *          RANGE/ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM bid
 *
 * This base class owns buffering, the watermark lateness check, the sorted
 * timestamp list and the per-timestamp dispatch, exactly like the Java base;
 * subclasses only implement processElementsWithSameTimestamp (Java keeps the
 * same split - it is the ONLY difference between the ROWS and RANGE variants).
 *
 * State layout mirrors the Java operator exactly (names included):
 *   - ValueState<RowData> "accState"               accumulator row
 *   - MapState<Long, List<RowData>> "inputState"    rows until the watermark
 *     passes their timestamp. (C++ note: the native state backends have no
 *     BIGINT-key / row-list-value MapState combination, so the Java Long key
 *     is wrapped into a one-column BinaryRowData and the state is created as
 *     the TopN "data-state" shape MapState<RowData, List<RowData>> - the key
 *     content is the timestamp.)
 *   - LinkedList<Long> sortedTimestamps              in-memory, transient
 *     (NOT keyed state, same as Java).
 *
 * processElement: a row with timestamp > current watermark is buffered in
 * inputState[timestamp] and the key's single watermark+1 event-time timer is
 * (re-)registered (the timer service dedups identical (key, ts) registrations);
 * rows at or before the watermark are late and only bump the
 * numLateRecordsDropped metric (a log counter here - the native runtime has
 * no metric plumbing for user functions).
 *
 * onTimer (event time): every buffered timestamp <= current watermark is
 * inserted into sortedTimestamps, the accumulator is restored from accState,
 * and each timestamp's rows are handed to processElementsWithSameTimestamp
 * (which accumulates and collects the output rows). If any buffered timestamp
 * is still ahead of the watermark (existEarlyRecord), the next watermark+1
 * timer is registered.
 *
 * Java's KeyedProcessFunctionWithCleanupState processing-time TTL cleanup is
 * not modelled in v1 (stateCleaningEnabled == false, the factory passes 0,
 * same boundary as the ProcTime over functions), so onTimer never sees a
 * processing-time timer and the isProcessingTimeTimer branch reduces to a
 * defensive early return.
 */
class AbstractRowTimeUnboundedPrecedingOver : public KeyedProcessFunction<RowData*, RowData*, RowData*> {
public:
    AbstractRowTimeUnboundedPrecedingOver(long stateRetentionTime, const nlohmann::json& config);
    ~AbstractRowTimeUnboundedPrecedingOver() override;

    void open(const Configuration& parameters) override;

    /** Single-row entry point (also used by the unit tests). */
    void processElement(RowData* input, Context* ctx, TimestampedCollector* out) override;

    /** Vectorised entry point used by the KeyedProcessOperator. */
    void processBatch(
        omnistream::VectorBatch* inputBatch,
        KeyedProcessFunction<RowData*, RowData*, RowData*>::Context& ctx,
        TimestampedCollector& out) override;

    /** Event-time timer: drains every buffered timestamp <= current watermark. */
    void onTimer(long timestamp, OnTimerContext* ctx, TimestampedCollector* out) override;

    JoinedRowData* getResultRow() override;

    ValueState<RowData*>* getValueState() override;

    void close() override;

protected:
    /**
     * Java's abstract hook (List<RowData>, Collector): processes every row of
     * one timestamp in order. ROWS: accumulate -> getValue -> collect per row;
     * RANGE: accumulate all -> getValue once -> all rows share the value. The
     * C++ hook collects into the operator's output buffers instead of taking
     * a Collector (rows are emitted as one batch at the end of onTimer).
     */
    virtual void processElementsWithSameTimestamp(std::vector<RowData*>& curRowList) = 0;

    /** Validates and extracts rowTimeIdx / inputTypes / grouping / aggInfoList. */
    void parseDescription(const nlohmann::json& config);

    /** Builds the aggregate functions for aggInfoList.aggregateCalls. */
    void initAggFunctions(int& accStartingIndex, int& aggValueIndex);

    /** Inserts a timestamp in ascending order (Java: insertToSortedList). */
    void insertToSortedList(int64_t recordTimestamp);

    /** Copies the aggregated values into the reusable aggValue row. */
    void materialiseAggValue();

    /** Wraps an event timestamp as a one-column key row for inputState. */
    BinaryRowData* makeTsKeyRow(int64_t ts) const;

    /** Materialises row @p rowId of @p batch as an owned BinaryRowData. */
    RowData* materialiseRow(omnistream::VectorBatch* batch, int rowId);

    /** Turns the collected rows into a VectorBatch and emits it; frees the rows. */
    void flushCollected(TimestampedCollector& out);

    /** Removes a timestamp bucket from inputState and frees its rows. */
    void removeBucketAndFree(int64_t ts);

    /** Buffers @p input under @p timestamp (row copied into the bucket). */
    void bufferRow(RowData* input, int64_t timestamp);

    /** Binds every aggregate function to @p accumulators / current key / backend. */
    void bindFunctions(RowData* accumulators, RowData* key);

    // ---- description (parsed once in the constructor) ----
    std::vector<std::string> inputTypes;
    std::vector<std::string> outputTypes;
    std::vector<std::string> accTypes;
    std::vector<std::string> aggValueTypes;
    std::vector<int> groupingIndices;
    nlohmann::json aggInfoList;
    int rowTimeIdx = -1; // index of the TIMESTAMP(3) event-time column
    long stateRetentionTime;

    // ---- aggregate machinery ----
    std::vector<AggsHandleFunction*> functions;
    int accumulatorArity = 0;
    int aggValueArity = 0;
    KeySelector<RowData*>* groupByKeySelector = nullptr;

    // ---- runtime state ----
    int backend = 0; // 0: heap/memory, 1: bss, 2: rocksdb
    ValueState<RowData*>* accState = nullptr;
    MapState<RowData*, std::vector<RowData*>*>* inputState = nullptr;
    std::list<int64_t> sortedTimestamps; // in-memory, mirrors Java's LinkedList
    BinaryRowData* reuseAggValue = nullptr; // reusable "aggregate values" row
    JoinedRowData* resultRow = nullptr;    // (input || aggValue) output row

    // ---- late-row metric (log counter; native has no metric plumbing) ----
    int64_t numLateRecordsDropped = 0;

    // ---- output collection (batched, TopN-style) ----
    std::vector<RowData*> collectedRows;      // owned snapshots of the input rows
    std::vector<RowData*> collectedAggValues; // owned per-row aggValue snapshots
    std::vector<RowKind> collectedRowKinds;
    omnistream::VectorBatch* createOutputBatch();
};

#endif // FLINK_TNEL_ABSTRACT_ROW_TIME_UNBOUNDED_PRECEDING_OVER_H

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

#ifndef FLINK_TNEL_ROW_TIME_ROWS_BOUNDED_PRECEDING_FUNCTION_H
#define FLINK_TNEL_ROW_TIME_ROWS_BOUNDED_PRECEDING_FUNCTION_H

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
 * org.apache.flink.table.runtime.operators.over.RowTimeRowsBoundedPrecedingFunction
 * (event-time ROWS-bounded OVER window):
 *
 *   SELECT ..., SUM(price) OVER (PARTITION BY bidder ORDER BY rowtime
 *          ROWS BETWEEN <n> PRECEDING AND CURRENT ROW) FROM bid
 *
 * processElement buffers each not-late row under its event timestamp in
 * inputState and registers an event-time timer on the timestamp's first
 * appearance. Lateness is judged against lastTriggeringTsState (the last
 * timestamp already fired), NOT against the watermark: a row at or before
 * the last fired timestamp can no longer be merged into its window.
 *
 * onTimer (event time) processes every row of the fired timestamp as its own
 * window endpoint (ROWS): when the window already holds precedingOffset rows,
 * the oldest buffered row is retracted first; every row is emitted with the
 * aggregate value that includes itself.
 *
 * State layout mirrors the Java operator exactly (names included):
 *   - ValueState<RowData> "accState"             accumulator row
 *   - MapState<Long, List<RowData>> "inputState" window rows, bucketed by
 *     event timestamp (same one-column-row key wrapping as the ProcTime and
 *     unbounded variants).
 *   - ValueState<Long> "lastTriggeringTsState"   last fired timestamp
 *   - ValueState<Long> "processedCountState"     buffered-row counter
 *     (capped at precedingOffset)
 *
 * Java extends KeyedProcessFunctionWithCleanupState for the processing-time
 * TTL cleanup timer; v1 keeps stateCleaningEnabled == false (factory passes
 * 0, same boundary as the ProcTime variants), so no processing-time timer is
 * ever registered and the onTimer processing-time branch reduces to a
 * defensive early return.
 */
class RowTimeRowsBoundedPrecedingFunction : public KeyedProcessFunction<RowData*, RowData*, RowData*> {
public:
    RowTimeRowsBoundedPrecedingFunction(long stateRetentionTime, const nlohmann::json& config);
    ~RowTimeRowsBoundedPrecedingFunction() override;

    void open(const Configuration& parameters) override;

    /** Single-row entry point (also used by the unit tests). */
    void processElement(RowData* input, Context* ctx, TimestampedCollector* out) override;

    /** Vectorised entry point used by the KeyedProcessOperator. */
    void processBatch(
        omnistream::VectorBatch* inputBatch,
        KeyedProcessFunction<RowData*, RowData*, RowData*>::Context& ctx,
        TimestampedCollector& out) override;

    /** Event-time timer: processes the fired timestamp's rows (and cleans up
     *  state on a processing-time firing - defensive, v1 never registers one). */
    void onTimer(long timestamp, OnTimerContext* ctx, TimestampedCollector* out) override;

    JoinedRowData* getResultRow() override;

    ValueState<RowData*>* getValueState() override;

    void close() override;

private:
    /** Validates and extracts rowTimeIdx / precedingOffset / types / aggInfoList. */
    void parseDescription(const nlohmann::json& config);

    /** Builds the aggregate functions for aggInfoList.aggregateCalls. */
    void initAggFunctions(int& accStartingIndex, int& aggValueIndex);

    /** Buffers @p input under @p timestamp, registering the event-time timer on first appearance. */
    void processRowForKey(RowData* input, int64_t triggeringTs, Context* ctx);

    /** Copies the aggregated values into the reusable aggValue row. */
    void materialiseAggValue();

    /** Wraps an event timestamp as a one-column key row for inputState. */
    BinaryRowData* makeTsKeyRow(int64_t ts) const;

    /** Materialises row @p rowId of @p batch as an owned BinaryRowData. */
    RowData* materialiseRow(omnistream::VectorBatch* batch, int rowId);

    /** Turns the collected rows into a VectorBatch and emits it; frees the rows. */
    void flushCollected(TimestampedCollector& out);

    /** Clears the RocksDB entries() cache when on that backend. */
    void clearRocksEntriesCacheIfNecessary();

    // ---- description (parsed once in the constructor) ----
    std::vector<std::string> inputTypes;
    std::vector<std::string> outputTypes;
    std::vector<std::string> accTypes;
    std::vector<std::string> aggValueTypes;
    std::vector<int> groupingIndices;
    nlohmann::json aggInfoList;
    long precedingOffset = 0; // ROWS BETWEEN <n> PRECEDING AND CURRENT ROW, n > 0
    int rowTimeIdx = -1;     // index of the TIMESTAMP(3) event-time column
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
    ValueState<int64_t>* lastTriggeringTsState = nullptr;
    ValueState<int64_t>* counterState = nullptr;
    BinaryRowData* reuseAggValue = nullptr; // reusable "aggregate values" row
    JoinedRowData* resultRow = nullptr;     // (input || aggValue) output row

    // ---- late-row metric (log counter; native has no metric plumbing) ----
    int64_t numLateRecordsDropped = 0;

    // ---- output collection (batched, TopN-style) ----
    std::vector<RowData*> collectedRows;      // owned snapshots of the input rows
    std::vector<RowData*> collectedAggValues; // owned per-row aggValue snapshots
    std::vector<RowKind> collectedRowKinds;
    omnistream::VectorBatch* createOutputBatch();
};

#endif // FLINK_TNEL_ROW_TIME_ROWS_BOUNDED_PRECEDING_FUNCTION_H

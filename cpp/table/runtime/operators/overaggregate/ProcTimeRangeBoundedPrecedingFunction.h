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

#ifndef FLINK_TNEL_PROCTIME_RANGE_BOUNDED_PRECEDING_FUNCTION_H
#define FLINK_TNEL_PROCTIME_RANGE_BOUNDED_PRECEDING_FUNCTION_H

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
#include "streaming/api/TimerService.h"
#include "streaming/api/functions/KeyedProcessFunction.h"
#include "streaming/api/operators/StreamingRuntimeContext.h"
#include "streaming/api/operators/TimestampedCollector.h"
#include "table/data/RowKind.h"
#include "table/runtime/keyselector/KeySelector.h"
#include "table/typeutils/InternalTypeInfo.h"

using namespace omniruntime::type;

/**
 * C++ native counterpart of Flink's
 * org.apache.flink.table.runtime.operators.over.ProcTimeRangeBoundedPrecedingFunction
 * (processing-time RANGE-bounded OVER window):
 *
 *   SELECT ..., SUM(price) OVER (PARTITION BY bidder ORDER BY proctime
 *          RANGE BETWEEN <interval> PRECEDING AND CURRENT ROW) FROM bid
 *
 * The window covers every buffered row whose ingestion time is in
 * (currentTime - precedingTimeBoundary, currentTime], with
 * precedingTimeBoundary in milliseconds.
 *
 * Unlike the ROWS variant this is a TIMER-DRIVEN operator, exactly like the
 * Java original:
 *   processElement never emits. It only
 *     1. reads the processing clock (ctx.timerService().currentProcessingTime
 *        ()),
 *     2. buffers the row in its ingestion-millisecond bucket in inputState,
 *     3. if the bucket is new, registers a processing-time timer at
 *        currentTime + 1 (this timer drains the bucket once the millisecond
 *        has passed) and registers the cleanup timer (see
 *        registerCleanupTimer),
 *   onTimer does all the work:
 *     a. a timer at/after the registered cleanup time purges the whole key's
 *        state (inputState, accState, cleanupTsState + function.cleanup) and
 *        returns — Java: cleanupTimestamp != null && cleanupTimestamp <=
 *        timestamp,
 *     b. a bucket timer (timestamp == arrival time + 1) treats
 *        currentTime = timestamp - 1 as the bucket it must drain; a null
 *        bucket means an expired cleanup timer fired — return without doing
 *        anything,
 *     c. rows buffered in buckets strictly before currentTime -
 *        precedingTimeBoundary have left the window: retract them (they leave
 *        the window as the RANGE window is time-bounded), remove their
 *        buckets (two-step: mark then remove, never mutate the state while
 *        iterating it),
 *     d. ALL rows of the current bucket are accumulated BEFORE anything is
 *        emitted, and every row of the bucket then shares the SAME aggregate
 *        value (they are simultaneous: same millisecond => same window),
 *     e. write the accumulators back.
 *
 * State layout mirrors the Java operator exactly (names included) so the
 * native state backend stays structurally equivalent to native Flink:
 *   - ValueState<RowData> "accState"              accumulator row
 *   - MapState<Long, List<RowData>> "inputState"  window rows, bucketed by
 *     ingestion time; same-millisecond rows keep FIFO order inside a bucket.
 *     (C++ note: the native state backends have no BIGINT-key / row-list-value
 *     MapState combination, so the Java Long key is wrapped into a one-column
 *     BinaryRowData and the state is created as the TopN "data-state" shape
 *     MapState<RowData, List<RowData>> — the key content is the timestamp,
 *     identical to ProcTimeRowsBoundedPrecedingFunction.)
 *   - ValueState<Long> "cleanupTsState"           the currently registered
 *     cleanup time (real milliseconds). The native ValueState<int64_t> has
 *     no null: 0 means "never initialized" (Java null). Real cleanup times
 *     are arrivalTime + 1.5 * precedingTimeBoundary + 1 > 0, so the marker
 *     cannot collide, and INT64_MAX is never stored (the native ValueState
 *     reserves it as its "absent" sentinel, which value() maps back to 0 —
 *     HeapValueState.h).
 *
 * Cleanup timer maths (Java registerCleanupTimer, kept bit-identical):
 *   minCleanupTimestamp = timestamp + precedingTimeBoundary + 1;
 *   maxCleanupTimestamp = timestamp + (long) (precedingTimeBoundary * 1.5) + 1;
 *   register(maxCleanupTimestamp) only when the stored value is null
 *   (C++: 0) or < minCleanupTimestamp; the stale timer is deliberately NOT
 *   deleted — it may still be needed for data processing (Java TODO:
 *   namespace-scoped timers).
 */
class ProcTimeRangeBoundedPrecedingFunction : public KeyedProcessFunction<RowData*, RowData*, RowData*> {
public:
    ProcTimeRangeBoundedPrecedingFunction(long stateRetentionTime, const nlohmann::json& config);
    ~ProcTimeRangeBoundedPrecedingFunction() override;

    void open(const Configuration& parameters) override;

    /** Single-row entry point (also used by the unit tests). Never emits. */
    void processElement(RowData* input, Context* ctx, TimestampedCollector* out) override;

    /** Vectorised entry point used by the KeyedProcessOperator. Never emits. */
    void processBatch(
        omnistream::VectorBatch* inputBatch,
        KeyedProcessFunction<RowData*, RowData*, RowData*>::Context& ctx,
        TimestampedCollector& out) override;

    /**
     * Timer entry point: drains one ingestion-millisecond bucket or purges
     * the key's state at cleanup time (see the class comment). This is the
     * ONLY place the operator emits output rows.
     */
    void onTimer(long timestamp, OnTimerContext* ctx, TimestampedCollector* out) override;

    JoinedRowData* getResultRow() override;

    ValueState<RowData*>* getValueState() override;

    void close() override;

private:
    /** Validates and extracts inputTypes / grouping / aggInfoList / precedingTimeBoundary. */
    void parseDescription(const nlohmann::json& config);

    /**
     * Same slot-assignment scheme as ProcTimeUnboundedPrecedingFunction:
     * builds the aggregate functions for aggInfoList.aggregateCalls
     * (SUM/SUM0/COUNT/MAX/MIN) and assigns accumulator / output-value slots.
     */
    void initAggFunctions(int& accStartingIndex, int& aggValueIndex);

    /**
     * Java processElement: buffer the row in its ingestion-millisecond bucket
     * and register the bucket timer (+ the cleanup timer for a new bucket).
     * Never emits; the bucket is drained by onTimer. The partition key is
     * implicit: the operator sets the current key, so the keyed states and
     * the registered timers are already scoped to it.
     */
    void processRowForKey(RowData* input, long currentTime, omnistream::streaming::TimerService* timerService);

    /** Java registerCleanupTimer, see the class comment for the maths. */
    void registerCleanupTimer(omnistream::streaming::TimerService* timerService, long timestamp);

    /**
     * The onTimer cleanup path: purge inputState / accState /
     * cleanupTsState of the current key and reset every aggregate function.
     */
    void purgeAllState();

    /** Copies the aggregated values into the reusable aggValue row. */
    void materialiseAggValue();

    /** Wraps an ingestion timestamp as a one-column key row for inputState. */
    BinaryRowData* makeTsKeyRow(int64_t ts) const;

    /** Materialises row @p rowId of @p batch as an owned BinaryRowData. */
    RowData* materialiseRow(omnistream::VectorBatch* batch, int rowId);

    /** Turns the collected rows into a VectorBatch and emits it; frees the rows. */
    void flushCollected(TimestampedCollector& out);

    // ---- description (parsed once in the constructor) ----
    std::vector<std::string> inputTypes;
    std::vector<std::string> outputTypes;
    std::vector<std::string> accTypes;
    std::vector<std::string> aggValueTypes;
    std::vector<int> groupingIndices;
    nlohmann::json aggInfoList;
    long precedingTimeBoundary = 0; // RANGE BETWEEN <interval> PRECEDING, in milliseconds, > 0
    long stateRetentionTime;

    // ---- aggregate machinery ----
    std::vector<AggsHandleFunction*> functions;
    int accumulatorArity = 0;
    int aggValueArity = 0;
    KeySelector<RowData*>* groupByKeySelector = nullptr;

    // ---- runtime state ----
    int backend = 0; // 0: heap/memory, 1: bss, 2: rocksdb
    // accState value ownership (2026-11-25 review): RocksDB with the falcon
    // state cache DISABLED (stateCache sizeLimit == 0, the default) hands out
    // caller-owned copies from value() and update() only serialises them --
    // the caller frees after the final write-back. Heap and falcon-ENABLED
    // RocksDB own the object themselves (backend store / stateCache->put), so
    // it must NOT be freed there. GroupTableAggregateFunction::
    // stateValueCallerOwned_ precedent; gates the accumulator delete in onTimer.
    bool stateValueCallerOwned_ = false;
    ValueState<RowData*>* accState = nullptr;
    MapState<RowData*, std::vector<RowData*>*>* inputState = nullptr;
    ValueState<int64_t>* cleanupTsState = nullptr;
    BinaryRowData* reuseAggValue = nullptr;        // reusable "aggregate values" row
    JoinedRowData* resultRow = nullptr;            // (input || aggValue) output row

    // Key rows handed to setCurrentKey before the timer-registration window
    // (2026-11-26 review). The timer service captures raw key POINTERS and
    // never frees them (platform gap: TimerHeapInternalTimer destructors only
    // manage Object* keys), while timer-key stability requires a fresh row
    // per registration that no later element overwrites in place. Every fresh
    // key row is recorded here and freed in the destructor: timers can fire
    // until teardown, so nothing shorter-lived than the operator instance is
    // safe. This also keeps the borrowed current-key pointers stored in
    // RocksdbMapStateTable::entriesCache valid for the cache's whole life.
    std::vector<RowData*> timerKeyCopies_;

    // ---- output collection (batched, TopN-style) ----
    std::vector<RowData*> collectedRows;           // owned materialised input rows
    std::vector<RowData*> collectedAggValues;      // owned per-row aggValue snapshots
    std::vector<RowKind> collectedRowKinds;
    omnistream::VectorBatch* createOutputBatch();
    void collectOutputBatch(TimestampedCollector& out, omnistream::VectorBatch* outputBatch);
};

#endif // FLINK_TNEL_PROCTIME_RANGE_BOUNDED_PRECEDING_FUNCTION_H

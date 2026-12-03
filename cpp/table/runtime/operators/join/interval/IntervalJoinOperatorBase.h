/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <nlohmann/json.hpp>

#include "core/api/common/state/MapState.h"
#include "core/api/common/state/MapStateDescriptor.h"
#include "core/api/common/state/ValueState.h"
#include "core/api/common/state/ValueStateDescriptor.h"
#include "runtime/state/VoidNamespace.h"
#include "runtime/watermark/WatermarkStatus.h"
#include "streaming/api/operators/Triggerable.h"
#include "streaming/api/operators/TwoInputStreamOperator.h"
#include "streaming/api/watermark/Watermark.h"
#include "streaming/runtime/streamrecord/StreamRecord.h"
#include "table/data/RowData.h"
#include "table/data/vectorbatch/VectorBatch.h"
#include "table/runtime/keyselector/KeySelector.h"
#include "table/runtime/operators/InternalTimerServiceImpl.h"
#include "table/runtime/operators/TableStreamOperator.h"
#include "table/runtime/operators/join/interval/IntervalJoinCache.h"
#include "table/runtime/operators/join/interval/RowTimeIntervalJoinFunction.h"

/**
 * Shared native implementation of Flink's TimeIntervalJoin.
 *
 * <p>Both RowTimeIntervalJoinOperator and ProcTimeIntervalJoinOperator delegate the join
 * algorithm (cache layout, qualification bounds, expiration, outer padding and cleanup timers)
 * to this base. Subclasses only provide the time domain specific hooks:
 *
 * <ul>
 *   <li>operator time source (watermark based row time vs processing time clock),</li>
 *   <li>per-row time lookup (row time column vs operator time),</li>
 *   <li>timer registration (event time vs processing time),</li>
 *   <li>cache state serializer; both time domains share the Flink-compatible
 *       {@code List<Tuple2<RowData, Boolean>>} value serializer.</li>
 * </ul>
 *
 * This mirrors Flink's {@code TimeIntervalJoin} abstraction, so the row-time and processing-time
 * variants cannot drift apart when the join algorithm changes.
 */
template <typename K>
class IntervalJoinOperatorBase : public TableStreamOperator<K>,
                                 public Triggerable<K, VoidNamespace>,
                                 public TwoInputStreamOperator {
public:
    IntervalJoinOperatorBase(const nlohmann::json& config, Output* output);

    ~IntervalJoinOperatorBase() override;

    void open() override;

    void close() override;

    void processBatch1(StreamRecord* element) override;

    void processBatch2(StreamRecord* element) override;

    void processElement1(StreamRecord* element) override;

    void processElement2(StreamRecord* element) override;

    void ProcessWatermark1(Watermark* watermark) override;

    void ProcessWatermark2(Watermark* watermark) override;

    void ProcessWatermarkStatus1(WatermarkStatus* watermarkStatus) override;

    void ProcessWatermarkStatus2(WatermarkStatus* watermarkStatus) override;

    void onEventTime(TimerHeapInternalTimer<K, VoidNamespace>* timer) override;

    void onProcessingTime(TimerHeapInternalTimer<K, VoidNamespace>* timer) override;

    void initializeState(StreamTaskStateInitializerImpl* initializer, TypeSerializer* keySerializer) override;

    std::shared_ptr<omnistream::TaskMetricGroup> GetMectrics() override;

    virtual int64_t getMaxOutputDelay() const = 0;

    std::string getTypeName() override = 0;

protected:
    static std::vector<int32_t> ParseTypes(const nlohmann::json& types);

    /** Whether this operator consumes event-time timers (row time) or processing-time timers. */
    virtual bool UsesEventTime() const = 0;

    virtual void UpdateOperatorTime() = 0;

    virtual int64_t GetTimeForLeftRow(RowData* row) const = 0;

    virtual int64_t GetTimeForRightRow(RowData* row) const = 0;

    /** Register a cleanup timer in the subclass time domain. */
    virtual void RegisterTimer(int64_t cleanupTime) = 0;

    virtual TypeSerializer* CreateLeftCacheSerializer() = 0;

    virtual TypeSerializer* CreateRightCacheSerializer() = 0;

    void ProcessWatermarkInternal(int32_t index, Watermark* watermark);

    void ProcessWatermarkStatusInternal(int32_t index, WatermarkStatus* watermarkStatus);

    void HandleCleanupTimer(TimerHeapInternalTimer<K, VoidNamespace>* timer);

    int64_t CalculateExpirationTime(int64_t operatorTime, int64_t relativeSize) const;

    void EmitMatches(
        std::vector<std::pair<RowData*, RowData*>>& matches,
        int64_t outputTimestamp,
        bool hasOutputTimestamp);

    void processBatch(omnistream::VectorBatch* batch, bool isLeft);

    void ProcessLeftRow(const std::shared_ptr<RowData>& leftRow, int64_t triggerTimestamp);

    void ProcessRightRow(const std::shared_ptr<RowData>& rightRow, int64_t triggerTimestamp);

    void RegisterCleanUpTimer(int64_t rowTime, bool leftRow);

    void RemoveExpiredRows(
        MapState<int64_t, std::shared_ptr<IntervalJoinCache>>* cache,
        ValueState<int64_t>* timerState,
        bool removeLeft,
        int64_t outputTimestamp,
        bool hasOutputTimestamp);

    std::vector<int32_t> leftTypes_;
    std::vector<int32_t> rightTypes_;
    std::vector<int32_t> leftJoinKey_;
    std::vector<int32_t> rightJoinKey_;
    std::string joinType_;
    bool leftOuter_ = false;
    bool rightOuter_ = false;
    int64_t leftLowerBound_ = 0;
    int64_t leftUpperBound_ = 0;
    int64_t leftRelativeSize_ = 0;
    int64_t rightRelativeSize_ = 0;
    int64_t minCleanUpInterval_ = 0;
    int64_t allowedLateness_ = 0;
    int64_t leftExpirationTime_ = 0;
    int64_t rightExpirationTime_ = 0;
    int64_t leftOperatorTime_ = 0;
    int64_t rightOperatorTime_ = 0;
    std::unique_ptr<RowTimeIntervalJoinFunction> joinFunction_;
    InternalTimerServiceImpl<K, VoidNamespace>* internalTimerService_ = nullptr;
    MapState<int64_t, std::shared_ptr<IntervalJoinCache>>* leftCache_ = nullptr;
    MapState<int64_t, std::shared_ptr<IntervalJoinCache>>* rightCache_ = nullptr;
    ValueState<int64_t>* leftTimerState_ = nullptr;
    ValueState<int64_t>* rightTimerState_ = nullptr;
    std::unique_ptr<KeySelector<K>> keySelectorLeft_;
    std::unique_ptr<KeySelector<K>> keySelectorRight_;
};

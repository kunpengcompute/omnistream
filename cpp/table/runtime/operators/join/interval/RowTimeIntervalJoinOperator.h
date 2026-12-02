/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

#pragma once

#include <algorithm>
#include <cstdint>
#include <exception>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "OmniOperatorJIT/core/src/vector/large_string_container.h"
#include "OmniOperatorJIT/core/src/vector/unsafe_vector.h"
#include "core/api/common/state/MapState.h"
#include "core/api/common/state/MapStateDescriptor.h"
#include "core/api/common/state/ValueState.h"
#include "core/api/common/state/ValueStateDescriptor.h"
#include "core/typeutils/LongSerializer.h"
#include "runtime/state/VoidNamespace.h"
#include "runtime/state/VoidNamespaceSerializer.h"
#include "streaming/api/operators/Triggerable.h"
#include "streaming/api/operators/TwoInputStreamOperator.h"
#include "runtime/watermark/WatermarkStatus.h"
#include "streaming/runtime/streamrecord/StreamRecord.h"
#include "table/data/RowData.h"
#include "table/data/RowKind.h"
#include "table/data/vectorbatch/VectorBatch.h"
#include "table/runtime/keyselector/KeySelector.h"
#include "table/runtime/operators/InternalTimerServiceImpl.h"
#include "table/runtime/operators/TableStreamOperator.h"
#include "table/runtime/operators/join/interval/IntervalJoinCache.h"
#include "table/runtime/operators/join/interval/IntervalJoinCacheSerializer.h"
#include "table/runtime/operators/join/interval/RowTimeIntervalJoinFunction.h"
#include "table/types/logical/LogicalType.h"

template <typename K>
class RowTimeIntervalJoinOperator : public TableStreamOperator<K>,
                                    public Triggerable<K, VoidNamespace>,
                                    public TwoInputStreamOperator {
public:
    RowTimeIntervalJoinOperator(const nlohmann::json& config, Output* output);

    ~RowTimeIntervalJoinOperator() override;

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

    std::string getTypeName() override;

    std::shared_ptr<omnistream::TaskMetricGroup> GetMectrics() override;

    int64_t getMaxOutputDelay() const;

private:
    static std::vector<int32_t> ParseTypes(const nlohmann::json& types);

    void ProcessWatermarkInternal(int32_t index, Watermark* watermark);

    // Mirrors the idle handling of Flink's StatusWatermarkValve + KeyedCoProcessOperatorWithWatermarkDelay:
    // an idle input no longer holds back the combined watermark, so the other input can advance
    // timers and emit the (delayed) watermark; when all inputs become idle the combined watermark is
    // flushed to the max, and the overall idle/active transition is propagated downstream.
    void ProcessWatermarkStatusInternal(int32_t index, WatermarkStatus* watermarkStatus);

    void UpdateOperatorTime();

    int64_t CalculateExpirationTime(int64_t operatorTime, int64_t relativeSize) const;

    void EmitMatches(std::vector<std::pair<RowData*, RowData*>>& matches, int64_t outputTimestamp);

    void processBatch(omnistream::VectorBatch* batch, bool isLeft);

    void ProcessLeftRow(const std::shared_ptr<RowData>& leftRow, int64_t triggerTimestamp);

    void ProcessRightRow(const std::shared_ptr<RowData>& rightRow, int64_t triggerTimestamp);

    void RegisterCleanUpTimer(int64_t rowTime, bool leftRow);

    void RemoveExpiredRows(
        MapState<int64_t, std::shared_ptr<IntervalJoinCache>>* cache,
        ValueState<int64_t>* timerState,
        bool removeLeft,
        int64_t outputTimestamp);

    std::vector<int32_t> leftTypes_;
    std::vector<int32_t> rightTypes_;
    std::vector<int32_t> leftJoinKey_;
    std::vector<int32_t> rightJoinKey_;
    std::string joinType_;
    bool leftOuter_ = false;
    bool rightOuter_ = false;
    int32_t leftTimeIdx_ = 0;
    int32_t rightTimeIdx_ = 0;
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

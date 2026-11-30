/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
 * Licensed under the Mulan PSL v2.
 */
#pragma once

#include <memory>
#include <set>
#include <vector>

#include "table/runtime/operators/TableStreamOperator.h"
#include "table/runtime/operators/InternalTimerServiceImpl.h"
#include "core/api/common/state/ValueState.h"
#include "table/runtime/keyselector/KeySelector.h"
#include "table/data/RowData.h"
#include "table/typeutils/RowDataSerializer.h"
#include "table/types/logical/LogicalType.h"
#include "streaming/api/operators/Triggerable.h"
#include "streaming/api/operators/TwoInputStreamOperator.h"
#include "OmniOperatorJIT/core/src/expression/jsonparser/jsonparser.h"
#include "OmniOperatorJIT/core/src/codegen/simple_filter_codegen.h"

template <typename KeyType>
class TemporalProcessTimeJoinOperator final : public TableStreamOperator<KeyType>,
                                              public Triggerable<KeyType, int64_t>,
                                              public TwoInputStreamOperator {
public:
    TemporalProcessTimeJoinOperator(const nlohmann::json& config, Output* output);

    std::string getTypeName() override;
    void initializeState(StreamTaskStateInitializerImpl* initializer, TypeSerializer* keySerializer) override;
    void open() override;
    void close() override;
    void processElement1(StreamRecord*) override;
    void processElement2(StreamRecord*) override;
    void processBatch1(StreamRecord* record) override;
    void processBatch2(StreamRecord* record) override;
    void ProcessWatermark1(Watermark* watermark) override;
    void ProcessWatermark2(Watermark* watermark) override;
    void onProcessingTime(TimerHeapInternalTimer<KeyType, int64_t>* timer) override;
    void onEventTime(TimerHeapInternalTimer<KeyType, int64_t>* timer) override;
    std::shared_ptr<omnistream::TaskMetricGroup> GetMectrics() override;

private:
    static constexpr int64_t TIMER_NAMESPACE = 0;
    std::vector<int32_t> leftKeyIndex_, rightKeyIndex_;
    bool leftOuter_;
    int64_t minRetentionTime_, maxRetentionTime_;
    bool stateCleaningEnabled_;
    std::vector<bool> filterNullKeys_;
    std::set<int> conditionFields_;
    nlohmann::json conditionDescription_;
    std::unique_ptr<omniruntime::expressions::Expr> conditionExpr_;
    std::unique_ptr<omniruntime::codegen::SimpleFilterCodeGen> conditionCodegen_;
    using FilterFunc = bool (*)(int64_t*, bool*, int32_t*, bool*, int32_t*, int64_t);
    FilterFunc generatedCondition_ = nullptr;
    std::vector<omniruntime::type::DataTypeId> leftTypes_, rightTypes_, outputTypes_;
    std::unique_ptr<KeySelector<KeyType>> leftSelector_, rightSelector_;
    std::unique_ptr<RowDataSerializer> rightSerializer_;
    ValueState<RowData*>* rightState_ = nullptr;
    ValueState<int64_t>* latestRegisteredCleanupTimer_ = nullptr;
    ValueState<int64_t>* hasRegisteredCleanupTimer_ = nullptr;
    InternalTimerServiceImpl<KeyType, int64_t>* timers_ = nullptr;
    omnistream::StateType stateType_ = omnistream::StateType::HEAP;

    void processBatch(StreamRecord* element, bool leftSide);
    void collectJoinedRow(RowData* left, RowData* right);
    void collectConditionFields(const nlohmann::json& expression);
    bool joinCondition(RowData* left, RowData* right);
    void registerProcessingCleanupTimer();
    void cleanupLastTimer();
    void cleanupState(int64_t time);
};

extern template class TemporalProcessTimeJoinOperator<int32_t>;
extern template class TemporalProcessTimeJoinOperator<int64_t>;
extern template class TemporalProcessTimeJoinOperator<std::shared_ptr<RowData>>;

/* Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved. */
#pragma once
#include "BaseTemporalSortOperator.h"
#include "core/api/common/state/ListState.h"

class ProcTimeSortOperator final : public BaseTemporalSortOperator {
public:
    ProcTimeSortOperator(const nlohmann::json& description, Output* output);
    void open() override;
    void close() override;
    void processBatch(StreamRecord* input) override;
    void onProcessingTime(TimerHeapInternalTimer<RowData*, VoidNamespace>* timer) override;
    void onEventTime(TimerHeapInternalTimer<RowData*, VoidNamespace>*) override
    {
        throw std::logic_error("ProcTimeSortOperator does not support event time timers");
    }

private:
    ListState<RowData*>* sortState_ = nullptr;
};

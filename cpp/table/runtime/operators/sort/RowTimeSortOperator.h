/* Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved. */
#pragma once
#include "BaseTemporalSortOperator.h"
#include "core/api/common/state/MapState.h"
#include "core/api/common/state/ValueState.h"

class RowTimeSortOperator final : public BaseTemporalSortOperator {
public:
    RowTimeSortOperator(const nlohmann::json& description, Output* output);
    void open() override;
    void close() override;
    void processBatch(StreamRecord* input) override;
    void onEventTime(TimerHeapInternalTimer<RowData*, VoidNamespace>* timer) override;
    void onProcessingTime(TimerHeapInternalTimer<RowData*, VoidNamespace>*) override
    {
        throw std::logic_error("RowTimeSortOperator does not support processing time timers");
    }

private:
    int rowTimeIndex_;
    MapState<int64_t, std::vector<RowData*>*>* dataState_ = nullptr;
    ValueState<int64_t>* lastTriggeringTsState_ = nullptr;
};

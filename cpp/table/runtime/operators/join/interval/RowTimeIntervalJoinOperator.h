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

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include <nlohmann/json.hpp>

#include "table/runtime/operators/join/interval/IntervalJoinOperatorBase.h"

/**
 * Event-time (row-time) interval join operator.
 *
 * <p>The join algorithm lives in {@link IntervalJoinOperatorBase}; this class only supplies the
 * row-time hooks: the watermark based operator clock, the per-row time column lookup and
 * event-time cleanup timers.
 */
template <typename K>
class RowTimeIntervalJoinOperator : public IntervalJoinOperatorBase<K> {
public:
    RowTimeIntervalJoinOperator(const nlohmann::json& config, Output* output);

    ~RowTimeIntervalJoinOperator() override;

    int64_t getMaxOutputDelay() const override;

    std::string getTypeName() override;

protected:
    bool UsesEventTime() const override;

    void UpdateOperatorTime() override;

    int64_t GetTimeForLeftRow(RowData* row) const override;

    int64_t GetTimeForRightRow(RowData* row) const override;

    void RegisterTimer(int64_t cleanupTime) override;

    TypeSerializer* CreateLeftCacheSerializer() override;

    TypeSerializer* CreateRightCacheSerializer() override;

private:
    int32_t leftTimeIdx_ = 0;
    int32_t rightTimeIdx_ = 0;
    // Logical types used for the Flink-compatible state RowDataSerializer snapshot.
    std::vector<std::string> leftStateTypes_;
    std::vector<std::string> rightStateTypes_;
};

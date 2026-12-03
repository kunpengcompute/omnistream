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
#include <string>
#include <vector>

#include <nlohmann/json.hpp>

#include "table/runtime/operators/join/interval/IntervalJoinOperatorBase.h"

/**
 * Processing-time interval join operator.
 *
 * <p>The join algorithm lives in {@link IntervalJoinOperatorBase}; this class only supplies the
 * processing-time hooks: the task processing clock, operator-time based row timestamps and
 * processing-time cleanup timers. It mirrors Flink's ProcTimeIntervalJoin, which is also a thin
 * subclass of TimeIntervalJoin providing only the time-domain hooks.
 */
template <typename K>
class ProcTimeIntervalJoinOperator : public IntervalJoinOperatorBase<K> {
public:
    ProcTimeIntervalJoinOperator(const nlohmann::json& config, Output* output);

    ~ProcTimeIntervalJoinOperator() override;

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
    std::vector<std::string> leftStateTypes_;
    std::vector<std::string> rightStateTypes_;
};

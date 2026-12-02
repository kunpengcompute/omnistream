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

#ifndef FLINK_TNEL_ROW_TIME_RANGE_UNBOUNDED_PRECEDING_FUNCTION_H
#define FLINK_TNEL_ROW_TIME_RANGE_UNBOUNDED_PRECEDING_FUNCTION_H

#include <nlohmann/json.hpp>

#include "table/runtime/operators/overaggregate/AbstractRowTimeUnboundedPrecedingOver.h"

/**
 * C++ native counterpart of Flink's
 * org.apache.flink.table.runtime.operators.over.RowTimeRangeUnboundedPrecedingFunction
 * (event-time RANGE UNBOUNDED PRECEDING OVER window):
 *
 *   SELECT ..., SUM(price) OVER (PARTITION BY bidder ORDER BY rowtime
 *          RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM bid
 *
 * RANGE semantics inside one timestamp: peers - all rows with the same
 * ORDER BY value are in the same window. Accumulate every row of the
 * timestamp first, read the aggregate value once, then emit (row || value)
 * for each row: rows sharing a timestamp all see the same aggregate value.
 */
class RowTimeRangeUnboundedPrecedingFunction : public AbstractRowTimeUnboundedPrecedingOver {
public:
    RowTimeRangeUnboundedPrecedingFunction(long stateRetentionTime, const nlohmann::json& config);

protected:
    void processElementsWithSameTimestamp(std::vector<RowData*>& curRowList) override;
};

#endif // FLINK_TNEL_ROW_TIME_RANGE_UNBOUNDED_PRECEDING_FUNCTION_H

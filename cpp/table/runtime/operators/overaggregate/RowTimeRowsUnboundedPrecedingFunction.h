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

#ifndef FLINK_TNEL_ROW_TIME_ROWS_UNBOUNDED_PRECEDING_FUNCTION_H
#define FLINK_TNEL_ROW_TIME_ROWS_UNBOUNDED_PRECEDING_FUNCTION_H

#include <nlohmann/json.hpp>

#include "table/runtime/operators/overaggregate/AbstractRowTimeUnboundedPrecedingOver.h"

/**
 * C++ native counterpart of Flink's
 * org.apache.flink.table.runtime.operators.over.RowTimeRowsUnboundedPrecedingFunction
 * (event-time ROWS UNBOUNDED PRECEDING OVER window):
 *
 *   SELECT ..., SUM(price) OVER (PARTITION BY bidder ORDER BY rowtime
 *          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM bid
 *
 * ROWS semantics inside one timestamp: every row is its own window endpoint -
 * accumulate the row, read the aggregate value, emit (row || value) for this
 * row only, then move to the next row. Rows sharing a timestamp therefore
 * see strictly growing prefix aggregates (each row includes itself).
 */
class RowTimeRowsUnboundedPrecedingFunction : public AbstractRowTimeUnboundedPrecedingOver {
public:
    RowTimeRowsUnboundedPrecedingFunction(long stateRetentionTime, const nlohmann::json& config);

protected:
    void processElementsWithSameTimestamp(std::vector<RowData*>& curRowList) override;
};

#endif // FLINK_TNEL_ROW_TIME_ROWS_UNBOUNDED_PRECEDING_FUNCTION_H

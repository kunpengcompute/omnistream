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

#include "RowTimeRowsUnboundedPrecedingFunction.h"

namespace {
const char* const PROCESS_FUNCTION_NAME = "RowTimeRowsUnboundedPrecedingFunction";
} // namespace

RowTimeRowsUnboundedPrecedingFunction::RowTimeRowsUnboundedPrecedingFunction(
    long stateRetentionTime, const nlohmann::json& config)
    : AbstractRowTimeUnboundedPrecedingOver(stateRetentionTime, config)
{
    // Defense in depth: the factory routes on the exact marker name.
    if (!config.contains("processFunction") ||
        config["processFunction"].get<std::string>() != PROCESS_FUNCTION_NAME) {
        throw std::runtime_error(
            "RowTimeRowsUnboundedPrecedingFunction: description processFunction mismatch: " + config.dump());
    }
}

void RowTimeRowsUnboundedPrecedingFunction::processElementsWithSameTimestamp(std::vector<RowData*>& curRowList)
{
    // Java: per row accumulate -> getValue -> collect (each row has its own
    // window). The accumulator is exported to accState once at the end of
    // onTimer (the aggregate functions maintain their internal state across
    // consecutive accumulate calls, same as the Java codegen handlers).
    for (RowData* curRow : curRowList) {
        for (auto* func : functions) {
            func->accumulate(curRow);
        }
        materialiseAggValue();
        collectedRows.push_back(curRow->copy());
        collectedAggValues.push_back(reuseAggValue->copy());
        collectedRowKinds.push_back(RowKind::INSERT);
    }
}

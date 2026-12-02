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
#include <vector>

#include <nlohmann/json.hpp>

namespace omniruntime {
namespace expressions {
class Expr;
} // namespace expressions
namespace codegen {
class SimpleFilterCodeGen;
} // namespace codegen
} // namespace omniruntime

class RowData;

namespace interval_join_detail {

using JoinFilterFunc = bool (*)(int64_t*, bool*, int32_t*, bool*, int32_t*, int64_t);

} // namespace interval_join_detail

/**
 * Native counterpart of Flink's IntervalJoinFunction: owns the non-equi join condition and the
 * planner-declared null-key filtering, so RowTimeIntervalJoinOperator itself has no non-equi
 * condition state (matching Flink's RowTimeIntervalJoin, which only holds a join function).
 */
class RowTimeIntervalJoinFunction {
public:
    RowTimeIntervalJoinFunction(
        const nlohmann::json& joinFunctionConfig,
        const std::vector<int32_t>& leftTypes,
        const std::vector<int32_t>& rightTypes,
        const std::vector<int32_t>& leftCharLengths,
        const std::vector<int32_t>& rightCharLengths,
        const std::vector<int32_t>& leftJoinKey,
        const std::vector<int32_t>& rightJoinKey);

    // Defined out-of-line so the unique_ptr members can use forward-declared pointee types.
    ~RowTimeIntervalJoinFunction();

    // Mirrors Flink IntervalJoinFunction#open: validate the expression/columns and JIT-compile the
    // non-equi condition lazily, after construction.
    void open();

    // Mirrors Flink IntervalJoinFunction#setJoinKey: the null-key filter is evaluated against the
    // key of the element currently being processed, not against arbitrary cached rows.
    void setJoinKey(RowData* currentKeyRow, bool currentIsLeft);

    // Mirrors Flink IntervalJoinFunction#join: returns true only when the pair satisfies the
    // planner-declared null-key filter and the non-equi condition.
    bool join(RowData* leftRow, RowData* rightRow) const;

private:
    bool isFilteredNullKey(RowData* row, bool isLeft) const;

    bool applyNonEquiFilter(RowData* leftRow, RowData* rightRow) const;

    nlohmann::json joinFunctionConfig_;
    std::vector<int32_t> leftTypes_;
    std::vector<int32_t> rightTypes_;
    std::vector<int32_t> leftCharLengths_;
    std::vector<int32_t> rightCharLengths_;
    std::vector<int32_t> leftJoinKey_;
    std::vector<int32_t> rightJoinKey_;
    std::vector<bool> filterNullKeys_;
    int32_t totalColumns_ = 0;
    bool isNonEquiCondition_ = false;
    // `expr_` is referenced by `codegen_`; declare it first so codegen_ is destroyed before it.
    std::unique_ptr<omniruntime::expressions::Expr> expr_;
    std::unique_ptr<omniruntime::codegen::SimpleFilterCodeGen> codegen_;
    interval_join_detail::JoinFilterFunc generatedFilter_ = nullptr;
    RowData* currentKeyRow_ = nullptr;
    bool currentIsLeft_ = false;
};

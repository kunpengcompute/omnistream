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

#include "OmniOperatorJIT/core/src/codegen/simple_filter_codegen.h"
#include "OmniOperatorJIT/core/src/expression/jsonparser/jsonparser.h"
#include "OmniOperatorJIT/core/src/operator/execution_context.h"
#include "core/include/common.h"
#include "table/data/RowData.h"
#include "table/types/logical/LogicalType.h"

namespace interval_join_detail {

using JoinFilterFunc = bool (*)(int64_t*, bool*, int32_t*, bool*, int32_t*, int64_t);

// Number of Unicode code points in a UTF-8 buffer (matches Flink StringData#numChars, which
// counts characters rather than bytes).
inline int32_t CountUtf8CodePoints(std::string_view sv)
{
    int32_t count = 0;
    for (unsigned char c : sv) {
        if ((c & 0xC0) != 0x80) {
            ++count;
        }
    }
    return count;
}

// Byte offset of the first byte of the code point at `codePointIndex`, or sv.size() if shorter.
inline size_t Utf8ByteOffsetForCodePoint(std::string_view sv, int32_t codePointIndex)
{
    int32_t count = 0;
    for (size_t i = 0; i < sv.size(); ++i) {
        unsigned char c = static_cast<unsigned char>(sv[i]);
        if ((c & 0xC0) != 0x80) {
            if (count == codePointIndex) {
                return i;
            }
            ++count;
        }
    }
    return sv.size();
}

// Align a CHAR value to its declared length the same way Flink's CHAR cast (
// CharVarCharTrimPadCastRule) does: truncate to the first `targetLength` characters when longer,
// right-pad with blanks when shorter.
inline std::string AdjustCharValue(std::string_view sv, int32_t targetLength)
{
    int32_t charCount = CountUtf8CodePoints(sv);
    if (charCount > targetLength) {
        return std::string(sv.substr(0, Utf8ByteOffsetForCodePoint(sv, targetLength)));
    }
    std::string result(sv);
    result.append(static_cast<size_t>(targetLength - charCount), ' ');
    return result;
}

// NOTE: WindowJoinOperator has a similar `extractRowValueToFilterArray` helper. They are
// intentionally kept separate for now; a later change should unify both into one shared utility.
inline void FillFilterArrays(
    RowData* row,
    const std::vector<int32_t>& types,
    int32_t base,
    const std::vector<int32_t>& charLengths,
    int64_t* vals,
    int32_t* lengths,
    uint8_t* nulls,
    int32_t* boolValues,
    std::vector<std::string>& charBuffers,
    int64_t nullValueAddress)
{
    for (int32_t col = 0; col < static_cast<int32_t>(types.size()); ++col) {
        int32_t out = base + col;
        if (row == nullptr || row->isNullAt(col)) {
            // The JIT filter unconditionally loads the value stored at the address in `vals`
            // before applying the null flag, so null columns must still reference readable
            // memory. Writing a null pointer here would make that load fault; point at a
            // zeroed scratch slot instead and let the null flag mask the value out.
            nulls[out] = 1;
            vals[out] = nullValueAddress;
            lengths[out] = 0;
            continue;
        }
        nulls[out] = 0;
        switch (static_cast<omniruntime::type::DataTypeId>(types[col])) {
            case omniruntime::type::DataTypeId::OMNI_INT:
            case omniruntime::type::DataTypeId::OMNI_DATE32:
                vals[out] = reinterpret_cast<int64_t>(row->getInt(col));
                break;
            case omniruntime::type::DataTypeId::OMNI_LONG:
            case omniruntime::type::DataTypeId::OMNI_TIMESTAMP:
            case omniruntime::type::DataTypeId::OMNI_TIMESTAMP_WITHOUT_TIME_ZONE:
            case omniruntime::type::DataTypeId::OMNI_TIMESTAMP_WITH_LOCAL_TIME_ZONE:
            case omniruntime::type::DataTypeId::OMNI_TIME_WITHOUT_TIME_ZONE:
                vals[out] = reinterpret_cast<int64_t>(row->getLong(col));
                break;
            case omniruntime::type::DataTypeId::OMNI_BOOLEAN:
                // Boolean non-equi operands are normalized to INT on the planner side because the
                // native codegen has no boolean comparison kernel. Expose the 1-byte boolean value
                // through a stable int32 slot so the generated filter reads it as OMNI_INT.
                boolValues[out] = (*row->getBool(col)) ? 1 : 0;
                vals[out] = reinterpret_cast<int64_t>(&boolValues[out]);
                break;
            case omniruntime::type::DataTypeId::OMNI_CHAR:
            case omniruntime::type::DataTypeId::OMNI_VARCHAR: {
                std::string_view sv = row->getStringView(col);
                // CHAR is fixed-length and blank-padded in Flink. Align the value to its declared
                // length (truncate when longer, pad when shorter) before handing it to codegen.
                if (static_cast<int32_t>(types[col]) ==
                        static_cast<int32_t>(omniruntime::type::DataTypeId::OMNI_CHAR) &&
                    col < static_cast<int32_t>(charLengths.size()) &&
                    out < static_cast<int32_t>(charBuffers.size())) {
                    int32_t declared = charLengths[col];
                    if (declared >= 0 && CountUtf8CodePoints(sv) != declared) {
                        charBuffers[out] = AdjustCharValue(sv, declared);
                        sv = std::string_view(charBuffers[out].data(), charBuffers[out].size());
                    }
                }
                vals[out] = reinterpret_cast<int64_t>(sv.data());
                lengths[out] = static_cast<int32_t>(sv.size());
                break;
            }
            default:
                THROW_LOGIC_EXCEPTION(
                    "Unsupported interval join filter type: " +
                    std::to_string(static_cast<int32_t>(types[col])));
        }
    }
}

// Keep this in sync with the type switch in FillFilterArrays. The validator is expected to reject
// anything else at planning time; this preflight makes a missed case fail before the first batch
// instead of throwing from FillFilterArrays mid-stream.
//
// This list is intentionally limited to the types covered by the planner whitelist:
// INTEGER, BIGINT, VARCHAR/STRING, CHAR, BOOLEAN, DATE, TIME(p<=3), TIMESTAMP(p<=3),
// TIMESTAMP_LTZ(p<=3). DOUBLE/DECIMAL and all other types fall back to stock Flink.
inline bool IsFillFilterArraySupportedType(int32_t typeId)
{
    switch (static_cast<omniruntime::type::DataTypeId>(typeId)) {
        case omniruntime::type::DataTypeId::OMNI_INT:
        case omniruntime::type::DataTypeId::OMNI_DATE32:
        case omniruntime::type::DataTypeId::OMNI_LONG:
        case omniruntime::type::DataTypeId::OMNI_TIMESTAMP:
        case omniruntime::type::DataTypeId::OMNI_TIMESTAMP_WITHOUT_TIME_ZONE:
        case omniruntime::type::DataTypeId::OMNI_TIMESTAMP_WITH_LOCAL_TIME_ZONE:
        case omniruntime::type::DataTypeId::OMNI_TIME_WITHOUT_TIME_ZONE:
        case omniruntime::type::DataTypeId::OMNI_BOOLEAN:
        case omniruntime::type::DataTypeId::OMNI_CHAR:
        case omniruntime::type::DataTypeId::OMNI_VARCHAR:
            return true;
        default:
            return false;
    }
}

// Walk the non-equi expression tree and fail fast if any FIELD_REFERENCE points at a column type
// that FillFilterArrays cannot materialize.
inline void ValidateNonEquiFieldReferenceTypes(
    const nlohmann::json& node,
    const std::vector<int32_t>& leftTypes,
    const std::vector<int32_t>& rightTypes)
{
    if (node.is_object()) {
        if (node.contains("exprType") && node["exprType"].is_string() &&
            node["exprType"].get<std::string>() == "FIELD_REFERENCE") {
            if (!node.contains("colVal") || !node["colVal"].is_number_integer()) {
                THROW_LOGIC_EXCEPTION(
                    "RowTimeIntervalJoin non-equi FIELD_REFERENCE is missing a valid colVal");
            }
            int32_t index = node["colVal"].get<int32_t>();
            int32_t leftSize = static_cast<int32_t>(leftTypes.size());
            int32_t typeId = 0;
            if (index >= 0 && index < leftSize) {
                typeId = leftTypes[index];
            } else if (index >= leftSize && index - leftSize < static_cast<int32_t>(rightTypes.size())) {
                typeId = rightTypes[index - leftSize];
            } else {
                THROW_LOGIC_EXCEPTION(
                    "RowTimeIntervalJoin non-equi FIELD_REFERENCE index is out of range: " +
                    std::to_string(index));
            }
            if (!IsFillFilterArraySupportedType(typeId)) {
                THROW_LOGIC_EXCEPTION(
                    "RowTimeIntervalJoin non-equi column type is not supported by FillFilterArrays: " +
                    std::to_string(typeId));
            }
        }
        for (auto it = node.begin(); it != node.end(); ++it) {
            ValidateNonEquiFieldReferenceTypes(it.value(), leftTypes, rightTypes);
        }
    } else if (node.is_array()) {
        for (const auto& child : node) {
            ValidateNonEquiFieldReferenceTypes(child, leftTypes, rightTypes);
        }
    }
}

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
        const std::vector<int32_t>& rightJoinKey)
        : joinFunctionConfig_(joinFunctionConfig),
          leftTypes_(leftTypes),
          rightTypes_(rightTypes),
          leftCharLengths_(leftCharLengths),
          rightCharLengths_(rightCharLengths),
          leftJoinKey_(leftJoinKey),
          rightJoinKey_(rightJoinKey)
    {
        leftCharLengths_.resize(leftTypes_.size(), -1);
        rightCharLengths_.resize(rightTypes_.size(), -1);
        filterNullKeys_ = joinFunctionConfig_.contains("filterNulls")
                              ? joinFunctionConfig_["filterNulls"].get<std::vector<bool>>()
                              : std::vector<bool>(leftJoinKey_.size(), true);
        isNonEquiCondition_ =
            joinFunctionConfig_.contains("nonEquiCondition") &&
            !joinFunctionConfig_["nonEquiCondition"].is_null();
        totalColumns_ = static_cast<int32_t>(leftTypes_.size() + rightTypes_.size());
    }

    ~RowTimeIntervalJoinFunction() = default;

    // Mirrors Flink IntervalJoinFunction#open: validate the expression/columns and JIT-compile the
    // non-equi condition lazily, after construction.
    void open()
    {
        if (!isNonEquiCondition_) {
            return;
        }
        interval_join_detail::ValidateNonEquiFieldReferenceTypes(
            joinFunctionConfig_["nonEquiCondition"], leftTypes_, rightTypes_);

        expr_.reset(JSONParser::ParseJSON(joinFunctionConfig_["nonEquiCondition"]));
        if (expr_ == nullptr) {
            THROW_LOGIC_EXCEPTION(
                "RowTimeIntervalJoin non-equi condition could not be parsed by native JSONParser");
        }
        codegen_ = std::make_unique<omniruntime::codegen::SimpleFilterCodeGen>(
            "nonEquiCondition", *expr_, nullptr);
        int64_t functionAddress = codegen_->GetFunction();
        if (functionAddress == 0) {
            THROW_LOGIC_EXCEPTION(
                "RowTimeIntervalJoin non-equi condition failed native codegen");
        }
        void* functionRef = &functionAddress;
        generatedFilter_ = *static_cast<interval_join_detail::JoinFilterFunc*>(functionRef);
    }

    // Mirrors Flink IntervalJoinFunction#setJoinKey: the null-key filter is evaluated against the
    // key of the element currently being processed, not against arbitrary cached rows.
    void setJoinKey(RowData* currentKeyRow, bool currentIsLeft)
    {
        currentKeyRow_ = currentKeyRow;
        currentIsLeft_ = currentIsLeft;
    }

    // Mirrors Flink IntervalJoinFunction#join: returns true only when the pair satisfies the
    // planner-declared null-key filter and the non-equi condition.
    bool join(RowData* leftRow, RowData* rightRow) const
    {
        if (currentKeyRow_ != nullptr) {
            if (isFilteredNullKey(currentKeyRow_, currentIsLeft_)) {
                return false;
            }
        } else if (isFilteredNullKey(leftRow, true) || isFilteredNullKey(rightRow, false)) {
            // Defensive fallback for callers that did not set a current key.
            return false;
        }
        if (!isNonEquiCondition_) {
            return true;
        }
        return applyNonEquiFilter(leftRow, rightRow);
    }

private:
    bool isFilteredNullKey(RowData* row, bool isLeft) const
    {
        if (row == nullptr) {
            return false;
        }
        const auto& keyIndexes = isLeft ? leftJoinKey_ : rightJoinKey_;
        for (size_t i = 0; i < keyIndexes.size(); ++i) {
            if (i < filterNullKeys_.size() && filterNullKeys_[i] && row->isNullAt(keyIndexes[i])) {
                return true;
            }
        }
        return false;
    }

    bool applyNonEquiFilter(RowData* leftRow, RowData* rightRow) const
    {
        if (!isNonEquiCondition_) {
            return true;
        }
        std::vector<int64_t> values(totalColumns_, 0);
        std::vector<int32_t> lengths(totalColumns_, 0);
        std::vector<uint8_t> nulls(totalColumns_, 0);
        std::vector<int32_t> boolValues(totalColumns_, 0);
        // Owns blank-padded/truncated CHAR operands so the pointers stored in `values` stay valid
        // until generatedFilter_ returns.
        std::vector<std::string> charBuffers(totalColumns_);
        // Valid readable storage for null operands. 16-byte alignment keeps a potential i128 load
        // for DECIMAL128 safe, and the zero content is discarded by the null flag anyway.
        alignas(16) uint64_t nullScratch[2] = {0, 0};
        const int64_t nullValueAddress = reinterpret_cast<int64_t>(nullScratch);
        interval_join_detail::FillFilterArrays(
            leftRow,
            leftTypes_,
            0,
            leftCharLengths_,
            values.data(),
            lengths.data(),
            nulls.data(),
            boolValues.data(),
            charBuffers,
            nullValueAddress);
        interval_join_detail::FillFilterArrays(
            rightRow,
            rightTypes_,
            static_cast<int32_t>(leftTypes_.size()),
            rightCharLengths_,
            values.data(),
            lengths.data(),
            nulls.data(),
            boolValues.data(),
            charBuffers,
            nullValueAddress);
        bool isResultNull = false;
        omniruntime::op::ExecutionContext context;
        bool result = generatedFilter_(
            values.data(),
            reinterpret_cast<bool*>(nulls.data()),
            lengths.data(),
            &isResultNull,
            nullptr,
            reinterpret_cast<int64_t>(&context));
        return !isResultNull && result;
    }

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

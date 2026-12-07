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

// Ported from Flink's RowTimeIntervalJoinTest. The time column is TIMESTAMP(3) (not BIGINT like
// the Flink fixture) because RowTimeIntervalJoinOperator validates the event-time column type.
// Values are epoch millis stored as int64; the join key is column 1 (VARCHAR).

#include <gtest/gtest.h>
#include <cstdint>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "OmniOperatorJIT/core/src/vector/large_string_container.h"
#include "OmniOperatorJIT/core/src/vector/vector.h"
#include "core/api/common/state/MapState.h"
#include "core/api/common/state/MapStateDescriptor.h"
#include "core/typeutils/LongSerializer.h"
#include "runtime/taskmanager/OmniRuntimeEnvironment.h"
#include "streaming/api/watermark/Watermark.h"
#include "runtime/watermark/WatermarkStatus.h"
#include "table/data/RowData.h"
#include "table/data/RowKind.h"
#include "table/data/binary/BinaryRowData.h"
#include "table/data/vectorbatch/VectorBatch.h"
#include "table/runtime/operators/join/interval/IntervalJoinCache.h"
#include "table/runtime/operators/join/interval/IntervalJoinCacheSerializer.h"
#include "table/runtime/operators/join/interval/RowTimeIntervalJoinOperator.h"
#include "table/typeutils/BinaryRowDataSerializer.h"
#include "test/core/operators/OutputTest.h"

using namespace omnistream;

namespace {

using KeyType = std::shared_ptr<RowData>;
using JoinOperator = RowTimeIntervalJoinOperator<KeyType>;
using VarcharVector = omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>;

const char* const kTimeType = "TIMESTAMP(3)";
const char* const kKeyType = "VARCHAR(2147483647)";

std::string makeDesc(
    const std::string& joinType,
    int64_t lowerBound,
    int64_t upperBound,
    int64_t allowedLateness = 0,
    const std::string& timeType = kTimeType)
{
    nlohmann::json desc;
    desc["originDescription"] = nullptr;
    desc["leftInputTypes"] = {timeType, kKeyType};
    desc["rightInputTypes"] = {timeType, kKeyType};
    desc["leftJoinKey"] = {1};
    desc["rightJoinKey"] = {1};
    desc["joinFunction"] = {
        {"nonEquiCondition", nullptr},
        {"filterNulls", nlohmann::json::array({true})},
    };
    desc["joinType"] = joinType;
    desc["leftTimeIndex"] = 0;
    desc["rightTimeIndex"] = 0;
    desc["leftLowerBound"] = lowerBound;
    desc["leftUpperBound"] = upperBound;
    desc["allowedLateness"] = allowedLateness;
    return desc.dump();
}

struct TestContext {
    JoinOperator* op = nullptr;
    OutputTestVectorBatch* out = nullptr;
    StreamTaskStateInitializerImpl* initializer = nullptr;
    omnistream::RuntimeEnvironmentV2* env = nullptr;
    TaskInformationPOD* taskInfo = nullptr;
};

TestContext createOperator(const std::string& description)
{
    TestContext ctx;
    ctx.out = new OutputTestVectorBatch();
    ctx.env = new omnistream::RuntimeEnvironmentV2();
    ctx.taskInfo = new TaskInformationPOD();
    ctx.taskInfo->setStateBackend("HashMapStateBackend");
    {
        auto configPOD = ctx.taskInfo->getStreamConfigPOD();
        auto operatorDesc = configPOD.getOperatorDescription();
        operatorDesc.setOperatorId("deadbeefdeadbeefdeadbeefdeadbeef");
        configPOD.setOperatorDescription(operatorDesc);
        ctx.taskInfo->setStreamConfigPOD(configPOD);
    }
    ctx.env->SetTaskStateManager(std::make_shared<omnistream::TaskStateManager>());
    ctx.env->setTaskConfiguration(*ctx.taskInfo);
    ctx.initializer = new StreamTaskStateInitializerImpl(ctx.env);

    nlohmann::json parsed = nlohmann::json::parse(description);
    ctx.op = new JoinOperator(parsed, ctx.out);
    ctx.op->setup();
    ctx.op->initializeState(ctx.initializer, new BinaryRowDataSerializer(1));
    ctx.op->open();
    return ctx;
}

void destroyOperator(TestContext& ctx)
{
    if (ctx.op != nullptr) {
        ctx.op->close();
        delete ctx.op;
        ctx.op = nullptr;
    }
    if (ctx.out != nullptr) {
        for (auto* batch : ctx.out->getAll()) {
            delete batch;
        }
        delete ctx.out;
        ctx.out = nullptr;
    }
    delete ctx.initializer;
    ctx.initializer = nullptr;
}

omnistream::VectorBatch* makeSingleRowBatch(int64_t time, const std::string& key)
{
    auto* batch = new omnistream::VectorBatch(1);
    auto* timeColumn = new omniruntime::vec::Vector<int64_t>(1);
    timeColumn->SetValue(0, time);
    batch->Append(timeColumn);
    auto* keyColumn = new VarcharVector(1);
    keyColumn->SetValue(0, std::string_view(key));
    batch->Append(keyColumn);
    batch->setTimestamp(0, time);
    batch->setRowKind(0, RowKind::INSERT);
    return batch;
}

void processLeft(JoinOperator* op, int64_t time, const std::string& key)
{
    op->processBatch1(new StreamRecord(makeSingleRowBatch(time, key)));
}

void processRight(JoinOperator* op, int64_t time, const std::string& key)
{
    op->processBatch2(new StreamRecord(makeSingleRowBatch(time, key)));
}

void processWatermark(JoinOperator* op, int64_t timestamp)
{
    op->ProcessWatermark1(new Watermark(timestamp));
    op->ProcessWatermark2(new Watermark(timestamp));
}

void processRightStatus(JoinOperator* op, WatermarkStatus* status)
{
    op->ProcessWatermarkStatus2(status);
}

struct OutRow {
    std::optional<int64_t> leftTime;
    std::optional<std::string> leftKey;
    std::optional<int64_t> rightTime;
    std::optional<std::string> rightKey;

    bool operator==(const OutRow& other) const
    {
        return leftTime == other.leftTime && leftKey == other.leftKey && rightTime == other.rightTime &&
               rightKey == other.rightKey;
    }
};

OutRow match(int64_t leftTime, const std::string& leftKey, int64_t rightTime, const std::string& rightKey)
{
    return OutRow{leftTime, leftKey, rightTime, rightKey};
}

OutRow leftPadded(int64_t leftTime, const std::string& leftKey)
{
    return OutRow{leftTime, leftKey, std::nullopt, std::nullopt};
}

OutRow rightPadded(int64_t rightTime, const std::string& rightKey)
{
    return OutRow{std::nullopt, std::nullopt, rightTime, rightKey};
}

std::optional<int64_t> readLong(omniruntime::vec::BaseVector* column, int row)
{
    if (column->IsNull(row)) {
        return std::nullopt;
    }
    return static_cast<omniruntime::vec::Vector<int64_t>*>(column)->GetValue(row);
}

std::optional<std::string> readString(omniruntime::vec::BaseVector* column, int row)
{
    if (column->IsNull(row)) {
        return std::nullopt;
    }
    return std::string(static_cast<VarcharVector*>(column)->GetValue(row));
}

std::vector<OutRow> collectRows(OutputTestVectorBatch* out)
{
    std::vector<OutRow> rows;
    for (auto* batch : out->getAll()) {
        for (int row = 0; row < batch->GetRowCount(); ++row) {
            rows.push_back(OutRow{
                readLong(batch->Get(0), row),
                readString(batch->Get(1), row),
                readLong(batch->Get(2), row),
                readString(batch->Get(3), row)});
        }
    }
    return rows;
}

std::string rowToString(const OutRow& row)
{
    auto value = [](const auto& opt) -> std::string {
        std::ostringstream oss;
        if (opt.has_value()) {
            oss << opt.value();
        } else {
            oss << "null";
        }
        return oss.str();
    };
    std::ostringstream oss;
    oss << "(" << value(row.leftTime) << "," << value(row.leftKey) << "," << value(row.rightTime) << ","
        << value(row.rightKey) << ")";
    return oss.str();
}

::testing::AssertionResult expectRowsMultiset(
    const std::vector<OutRow>& actual, const std::vector<OutRow>& expected)
{
    if (actual.size() != expected.size()) {
        std::ostringstream oss;
        oss << "row count mismatch: actual=" << actual.size() << " expected=" << expected.size();
        return ::testing::AssertionFailure() << oss.str();
    }
    std::vector<bool> used(actual.size(), false);
    for (const auto& want : expected) {
        bool found = false;
        for (size_t i = 0; i < actual.size(); ++i) {
            if (!used[i] && actual[i] == want) {
                used[i] = true;
                found = true;
                break;
            }
        }
        if (!found) {
            return ::testing::AssertionFailure() << "missing expected row " << rowToString(want);
        }
    }
    return ::testing::AssertionSuccess();
}

void expectWatermark(OutputTestVectorBatch* out, int64_t expected)
{
    ASSERT_NE(out->getWatermark(), nullptr);
    EXPECT_EQ(expected, out->getWatermark()->getTimestamp());
}

KeyType makeKey(const std::string& key)
{
    auto* row = BinaryRowData::createBinaryRowDataWithMem(1);
    row->setStringView(0, std::string_view(key));
    return KeyType(row);
}

size_t cacheSize(JoinOperator* op, const std::string& stateName, const std::string& key)
{
    op->setCurrentKey(makeKey(key));
    auto* descriptor = new MapStateDescriptor<int64_t, std::shared_ptr<IntervalJoinCache>>(
        stateName, new LongSerializer(), new IntervalJoinCacheSerializer(2, {kTimeType, kKeyType}));
    descriptor->setKeyValueBackendTypeId(BackendDataType::BIGINT_BK, BackendDataType::INTERVAL_JOIN_CACHE_BK);
    auto* state = op->getRuntimeContext()->template getMapState<int64_t, std::shared_ptr<IntervalJoinCache>>(descriptor);
    auto* entries = state->entries();
    return entries == nullptr ? 0u : entries->size();
}

size_t leftCacheSize(JoinOperator* op, const std::string& key)
{
    return cacheSize(op, "IntervalJoinLeftCache", key);
}

size_t rightCacheSize(JoinOperator* op, const std::string& key)
{
    return cacheSize(op, "IntervalJoinRightCache", key);
}

void constructOperatorExpectingThrow(const nlohmann::json& description)
{
    JoinOperator op(description, nullptr);
    (void)op;
}

// ---------------------------------------------------------------------------
// Generic helpers for non-equi condition tests (3 input columns:
// [event time, join key, extra value]).
// ---------------------------------------------------------------------------

std::string makeNonEquiDesc(
    const std::string& joinType,
    int64_t lowerBound,
    int64_t upperBound,
    const std::vector<std::string>& leftTypes,
    const std::vector<std::string>& rightTypes,
    const std::vector<int>& leftJoinKey,
    const std::vector<int>& rightJoinKey,
    int leftTimeIdx,
    int rightTimeIdx,
    const nlohmann::json& nonEquiCondition,
    const std::vector<int>& leftCharLengths = {},
    const std::vector<int>& rightCharLengths = {})
{
    nlohmann::json desc;
    desc["originDescription"] = nullptr;
    desc["leftInputTypes"] = leftTypes;
    desc["rightInputTypes"] = rightTypes;
    desc["leftJoinKey"] = leftJoinKey;
    desc["rightJoinKey"] = rightJoinKey;
    nlohmann::json filterNulls = nlohmann::json::array();
    for (size_t i = 0; i < leftJoinKey.size(); ++i) {
        filterNulls.push_back(true);
    }
    desc["joinFunction"] = {
        {"nonEquiCondition", nonEquiCondition},
        {"filterNulls", filterNulls},
    };
    desc["joinType"] = joinType;
    desc["leftTimeIndex"] = leftTimeIdx;
    desc["rightTimeIndex"] = rightTimeIdx;
    desc["leftLowerBound"] = lowerBound;
    desc["leftUpperBound"] = upperBound;
    desc["allowedLateness"] = 0;
    if (!leftCharLengths.empty()) {
        desc["leftCharLengths"] = leftCharLengths;
    }
    if (!rightCharLengths.empty()) {
        desc["rightCharLengths"] = rightCharLengths;
    }
    return desc.dump();
}

nlohmann::json fieldRef(int dataType, int colVal)
{
    return nlohmann::json{
        {"exprType", "FIELD_REFERENCE"}, {"dataType", dataType}, {"colVal", colVal}};
}

nlohmann::json intLiteral(int32_t value)
{
    return nlohmann::json{
        {"exprType", "LITERAL"}, {"dataType", 1}, {"isNull", false}, {"value", value}};
}

nlohmann::json comparison(const std::string& op, int dataType, int leftCol, int rightCol)
{
    return nlohmann::json{
        {"exprType", "BINARY"},
        {"returnType", 4},
        {"operator", op},
        {"left", fieldRef(dataType, leftCol)},
        {"right", fieldRef(dataType, rightCol)}};
}

nlohmann::json comparisonWithLiteral(const std::string& op, int dataType, int leftCol, int32_t literalValue)
{
    return nlohmann::json{
        {"exprType", "BINARY"},
        {"returnType", 4},
        {"operator", op},
        {"left", fieldRef(dataType, leftCol)},
        {"right", intLiteral(literalValue)}};
}

nlohmann::json logical(const std::string& op, const nlohmann::json& left, const nlohmann::json& right)
{
    return nlohmann::json{
        {"exprType", "BINARY"}, {"returnType", 4}, {"operator", op}, {"left", left}, {"right", right}};
}

nlohmann::json logicalNot(const nlohmann::json& expr)
{
    return nlohmann::json{
        {"exprType", "UNARY"}, {"returnType", 4}, {"operator", "NOT"}, {"expr", expr}};
}

omnistream::VectorBatch* makeIntRowBatch(int64_t time, const std::string& key, std::optional<int32_t> value)
{
    auto* batch = makeSingleRowBatch(time, key);
    auto* valueColumn = new omniruntime::vec::Vector<int32_t>(1);
    if (value.has_value()) {
        valueColumn->SetValue(0, *value);
    } else {
        valueColumn->SetNull(0);
    }
    batch->Append(valueColumn);
    return batch;
}

omnistream::VectorBatch* makeCharRowBatch(int64_t time, const std::string& key, const std::string& value)
{
    auto* batch = makeSingleRowBatch(time, key);
    auto* valueColumn = new VarcharVector(1);
    valueColumn->SetValue(0, std::string_view(value));
    batch->Append(valueColumn);
    return batch;
}

void processLeftInt(JoinOperator* op, int64_t time, const std::string& key, std::optional<int32_t> value)
{
    op->processBatch1(new StreamRecord(makeIntRowBatch(time, key, value)));
}

void processRightInt(JoinOperator* op, int64_t time, const std::string& key, std::optional<int32_t> value)
{
    op->processBatch2(new StreamRecord(makeIntRowBatch(time, key, value)));
}

omnistream::VectorBatch* makeLongRowBatch(int64_t time, const std::string& key, std::optional<int64_t> value)
{
    auto* batch = makeSingleRowBatch(time, key);
    auto* valueColumn = new omniruntime::vec::Vector<int64_t>(1);
    if (value.has_value()) {
        valueColumn->SetValue(0, *value);
    } else {
        valueColumn->SetNull(0);
    }
    batch->Append(valueColumn);
    return batch;
}

void processLeftLong(JoinOperator* op, int64_t time, const std::string& key, std::optional<int64_t> value)
{
    op->processBatch1(new StreamRecord(makeLongRowBatch(time, key, value)));
}

void processRightLong(JoinOperator* op, int64_t time, const std::string& key, std::optional<int64_t> value)
{
    op->processBatch2(new StreamRecord(makeLongRowBatch(time, key, value)));
}

void processLeftChar(JoinOperator* op, int64_t time, const std::string& key, const std::string& value)
{
    op->processBatch1(new StreamRecord(makeCharRowBatch(time, key, value)));
}

void processRightChar(JoinOperator* op, int64_t time, const std::string& key, const std::string& value)
{
    op->processBatch2(new StreamRecord(makeCharRowBatch(time, key, value)));
}

std::string formatCell(omniruntime::vec::BaseVector* column, int row)
{
    if (column->IsNull(row)) {
        return "null";
    }
    switch (column->GetTypeId()) {
        case omniruntime::type::DataTypeId::OMNI_INT:
        case omniruntime::type::DataTypeId::OMNI_DATE32:
        case omniruntime::type::DataTypeId::OMNI_TIME32:
            return std::to_string(
                static_cast<omniruntime::vec::Vector<int32_t>*>(column)->GetValue(row));
        case omniruntime::type::DataTypeId::OMNI_LONG:
        case omniruntime::type::DataTypeId::OMNI_TIMESTAMP:
        case omniruntime::type::DataTypeId::OMNI_TIMESTAMP_WITHOUT_TIME_ZONE:
        case omniruntime::type::DataTypeId::OMNI_TIMESTAMP_WITH_LOCAL_TIME_ZONE:
        case omniruntime::type::DataTypeId::OMNI_TIME_WITHOUT_TIME_ZONE:
            return std::to_string(
                static_cast<omniruntime::vec::Vector<int64_t>*>(column)->GetValue(row));
        case omniruntime::type::DataTypeId::OMNI_VARCHAR:
        case omniruntime::type::DataTypeId::OMNI_CHAR:
            return std::string(static_cast<VarcharVector*>(column)->GetValue(row));
        default:
            return "<unsupported>";
    }
}

std::vector<std::vector<std::string>> collectCellRows(OutputTestVectorBatch* out)
{
    std::vector<std::vector<std::string>> rows;
    for (auto* batch : out->getAll()) {
        for (int row = 0; row < batch->GetRowCount(); ++row) {
            std::vector<std::string> cells;
            for (int column = 0; column < batch->GetVectorCount(); ++column) {
                cells.push_back(formatCell(batch->Get(column), row));
            }
            rows.push_back(std::move(cells));
        }
    }
    return rows;
}

::testing::AssertionResult expectCellRowsMultiset(
    const std::vector<std::vector<std::string>>& actual,
    const std::vector<std::vector<std::string>>& expected)
{
    if (actual.size() != expected.size()) {
        return ::testing::AssertionFailure()
               << "row count mismatch: actual=" << actual.size() << " expected=" << expected.size();
    }
    std::vector<bool> used(actual.size(), false);
    for (const auto& want : expected) {
        bool found = false;
        for (size_t i = 0; i < actual.size(); ++i) {
            if (!used[i] && actual[i] == want) {
                used[i] = true;
                found = true;
                break;
            }
        }
        if (!found) {
            return ::testing::AssertionFailure() << "missing expected row";
        }
    }
    return ::testing::AssertionSuccess();
}

} // namespace

TEST(RowTimeIntervalJoinOperatorTest, RowTimeInnerJoinWithCommonBounds)
{
    auto ctx = createOperator(makeDesc("InnerJoin", -10, 20));

    processWatermark(ctx.op, 1);
    expectWatermark(ctx.out, -19);

    processLeft(ctx.op, 1, "k1");
    processLeft(ctx.op, 2, "k1");
    processRight(ctx.op, 2, "k1");
    processLeft(ctx.op, 5, "k1");
    processRight(ctx.op, 15, "k1");

    processWatermark(ctx.op, 20);
    expectWatermark(ctx.out, 0);

    processLeft(ctx.op, 35, "k1");

    processWatermark(ctx.op, 38);
    expectWatermark(ctx.out, 18);

    processLeft(ctx.op, 40, "k2");
    processRight(ctx.op, 39, "k2");

    processWatermark(ctx.op, 61);
    expectWatermark(ctx.out, 41);

    std::vector<OutRow> expected = {
        match(1, "k1", 2, "k1"),
        match(2, "k1", 2, "k1"),
        match(5, "k1", 2, "k1"),
        match(5, "k1", 15, "k1"),
        match(35, "k1", 15, "k1"),
        match(40, "k2", 39, "k2"),
    };
    EXPECT_TRUE(expectRowsMultiset(collectRows(ctx.out), expected));

    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, RowTimeInnerJoinWithNegativeBounds)
{
    auto ctx = createOperator(makeDesc("InnerJoin", -10, -7));

    processWatermark(ctx.op, 1);
    expectWatermark(ctx.out, -9);

    processRight(ctx.op, 2, "k1");

    processWatermark(ctx.op, 2);
    expectWatermark(ctx.out, -8);

    processLeft(ctx.op, 3, "k1");
    processRight(ctx.op, 3, "k1");
    processRight(ctx.op, 13, "k1");
    processLeft(ctx.op, 6, "k1");

    processWatermark(ctx.op, 10);
    expectWatermark(ctx.out, 0);

    processWatermark(ctx.op, 18);
    expectWatermark(ctx.out, 8);

    std::vector<OutRow> expected = {
        match(3, "k1", 13, "k1"),
        match(6, "k1", 13, "k1"),
    };
    EXPECT_TRUE(expectRowsMultiset(collectRows(ctx.out), expected));

    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, RowTimeLeftOuterJoin)
{
    auto ctx = createOperator(makeDesc("LeftOuterJoin", -5, 9));

    processLeft(ctx.op, 1, "k1");
    processRight(ctx.op, 1, "k2");

    processWatermark(ctx.op, 14);
    expectWatermark(ctx.out, 5);

    processWatermark(ctx.op, 18);
    expectWatermark(ctx.out, 9);

    processLeft(ctx.op, 2, "k1");
    processRight(ctx.op, 2, "k2");

    processLeft(ctx.op, 19, "k1");
    processLeft(ctx.op, 20, "k1");
    processRight(ctx.op, 26, "k1");
    processRight(ctx.op, 25, "k1");
    processLeft(ctx.op, 21, "k1");

    processRight(ctx.op, 39, "k2");
    processRight(ctx.op, 40, "k2");
    processLeft(ctx.op, 50, "k2");
    processLeft(ctx.op, 49, "k2");
    processRight(ctx.op, 41, "k2");

    processWatermark(ctx.op, 100);
    expectWatermark(ctx.out, 91);

    std::vector<OutRow> expected = {
        leftPadded(1, "k1"),
        leftPadded(2, "k1"),
        match(20, "k1", 25, "k1"),
        match(21, "k1", 25, "k1"),
        match(21, "k1", 26, "k1"),
        match(49, "k2", 40, "k2"),
        match(49, "k2", 41, "k2"),
        match(50, "k2", 41, "k2"),
        leftPadded(19, "k1"),
    };
    EXPECT_TRUE(expectRowsMultiset(collectRows(ctx.out), expected));

    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, RowTimeRightOuterJoin)
{
    auto ctx = createOperator(makeDesc("RightOuterJoin", -5, 9));

    processLeft(ctx.op, 1, "k1");
    processRight(ctx.op, 1, "k2");

    processWatermark(ctx.op, 14);
    expectWatermark(ctx.out, 5);

    processWatermark(ctx.op, 18);
    expectWatermark(ctx.out, 9);

    processLeft(ctx.op, 2, "k1");
    processRight(ctx.op, 2, "k2");

    processLeft(ctx.op, 19, "k1");
    processLeft(ctx.op, 20, "k1");
    processRight(ctx.op, 26, "k1");
    processRight(ctx.op, 25, "k1");
    processLeft(ctx.op, 21, "k1");

    processRight(ctx.op, 39, "k2");
    processRight(ctx.op, 40, "k2");
    processLeft(ctx.op, 50, "k2");
    processLeft(ctx.op, 49, "k2");
    processRight(ctx.op, 41, "k2");

    processWatermark(ctx.op, 100);
    expectWatermark(ctx.out, 91);

    std::vector<OutRow> expected = {
        rightPadded(1, "k2"),
        rightPadded(2, "k2"),
        match(20, "k1", 25, "k1"),
        match(21, "k1", 25, "k1"),
        match(21, "k1", 26, "k1"),
        match(49, "k2", 40, "k2"),
        match(49, "k2", 41, "k2"),
        match(50, "k2", 41, "k2"),
        rightPadded(39, "k2"),
    };
    EXPECT_TRUE(expectRowsMultiset(collectRows(ctx.out), expected));

    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, RowTimeFullOuterJoin)
{
    auto ctx = createOperator(makeDesc("FullOuterJoin", -5, 9));

    processLeft(ctx.op, 1, "k1");
    processRight(ctx.op, 1, "k2");

    processWatermark(ctx.op, 14);
    expectWatermark(ctx.out, 5);

    processWatermark(ctx.op, 18);
    expectWatermark(ctx.out, 9);

    processLeft(ctx.op, 2, "k1");
    processRight(ctx.op, 2, "k2");

    processLeft(ctx.op, 19, "k1");
    processLeft(ctx.op, 20, "k1");
    processRight(ctx.op, 26, "k1");
    processRight(ctx.op, 25, "k1");
    processLeft(ctx.op, 21, "k1");

    processRight(ctx.op, 39, "k2");
    processRight(ctx.op, 40, "k2");
    processLeft(ctx.op, 50, "k2");
    processLeft(ctx.op, 49, "k2");
    processRight(ctx.op, 41, "k2");

    processWatermark(ctx.op, 100);
    expectWatermark(ctx.out, 91);

    std::vector<OutRow> expected = {
        leftPadded(1, "k1"),
        rightPadded(1, "k2"),
        leftPadded(2, "k1"),
        rightPadded(2, "k2"),
        match(20, "k1", 25, "k1"),
        match(21, "k1", 25, "k1"),
        match(21, "k1", 26, "k1"),
        match(49, "k2", 40, "k2"),
        match(49, "k2", 41, "k2"),
        match(50, "k2", 41, "k2"),
        leftPadded(19, "k1"),
        rightPadded(39, "k2"),
    };
    EXPECT_TRUE(expectRowsMultiset(collectRows(ctx.out), expected));

    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, StateCachingAndCleanup)
{
    auto ctx = createOperator(makeDesc("InnerJoin", -5, 9));

    processLeft(ctx.op, 1, "k1");
    processLeft(ctx.op, 2, "k1");
    processRight(ctx.op, 1, "k1");

    EXPECT_EQ(2u, leftCacheSize(ctx.op, "k1"));
    EXPECT_EQ(1u, rightCacheSize(ctx.op, "k1"));

    processWatermark(ctx.op, 6);
    EXPECT_EQ(2u, leftCacheSize(ctx.op, "k1"));
    EXPECT_EQ(1u, rightCacheSize(ctx.op, "k1"));

    processWatermark(ctx.op, 14);
    EXPECT_EQ(0u, leftCacheSize(ctx.op, "k1"));
    EXPECT_EQ(1u, rightCacheSize(ctx.op, "k1"));

    processWatermark(ctx.op, 18);
    EXPECT_EQ(0u, leftCacheSize(ctx.op, "k1"));
    EXPECT_EQ(0u, rightCacheSize(ctx.op, "k1"));

    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, IdleInputDoesNotHoldBackWatermarkAndTimers)
{
    auto ctx = createOperator(makeDesc("LeftOuterJoin", -5, 9));

    processWatermark(ctx.op, 1);
    // Cached until the cleanup timer at 1 + leftRelativeSize(5) + minCleanUpInterval(7) + 1 = 14.
    processLeft(ctx.op, 1, "k1");

    // The left channel already advanced to 100, but the combined watermark is still pinned to the
    // right channel's 1. Once the right input is marked idle it must stop holding the combined
    // watermark back: it jumps to 100, the cleanup timer fires and the outer-join NULL row is
    // emitted, and the delayed watermark (100 - max(5, 9)) is forwarded.
    ctx.op->ProcessWatermark1(new Watermark(100));
    processRightStatus(ctx.op, WatermarkStatus::idle());

    std::vector<OutRow> expected = {leftPadded(1, "k1")};
    EXPECT_TRUE(expectRowsMultiset(collectRows(ctx.out), expected));
    expectWatermark(ctx.out, 91);

    // Reactivating the right input must not move the combined watermark backwards.
    processRightStatus(ctx.op, WatermarkStatus::active());
    expectWatermark(ctx.out, 91);

    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, OutputTimestampFollowsTriggeringRow)
{
    auto ctx = createOperator(makeDesc("InnerJoin", -10, 20));

    processLeft(ctx.op, 1, "k1");
    processRight(ctx.op, 5, "k1");

    // The emitted join batch carries the timestamp of the input row that triggered it, matching
    // Flink's TimestampedCollector behaviour (the right row here has record timestamp 5).
    ASSERT_FALSE(ctx.out->getAll().empty());
    auto* lastBatch = ctx.out->getAll().back();
    ASSERT_EQ(1, lastBatch->GetRowCount());
    EXPECT_EQ(5, lastBatch->getTimestamp(0));

    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, RejectsInvertedWindowBounds)
{
    nlohmann::json parsed = nlohmann::json::parse(makeDesc("InnerJoin", 9, 5));
    EXPECT_THROW(constructOperatorExpectingThrow(parsed), std::logic_error);
}

TEST(RowTimeIntervalJoinOperatorTest, RejectsNonTimestampTimeColumn)
{
    nlohmann::json parsed = nlohmann::json::parse(makeDesc("InnerJoin", -5, 9, 0, "BIGINT"));
    EXPECT_THROW(constructOperatorExpectingThrow(parsed), std::logic_error);
}

TEST(RowTimeIntervalJoinOperatorTest, RejectsZonedTimestampTimeColumn)
{
    nlohmann::json parsed =
        nlohmann::json::parse(makeDesc("InnerJoin", -5, 9, 0, "TIMESTAMP_WITH_TIME_ZONE(3)"));
    EXPECT_THROW(constructOperatorExpectingThrow(parsed), std::logic_error);
}

TEST(RowTimeIntervalJoinOperatorTest, RejectsTimestampPrecisionOutOfRange)
{
    nlohmann::json parsed = nlohmann::json::parse(makeDesc("InnerJoin", -5, 9, 0, "TIMESTAMP(6)"));
    EXPECT_THROW(constructOperatorExpectingThrow(parsed), std::logic_error);
}

TEST(RowTimeIntervalJoinOperatorTest, RejectsNegativeAllowedLateness)
{
    nlohmann::json parsed = nlohmann::json::parse(makeDesc("InnerJoin", -5, 9, -1));
    EXPECT_THROW(constructOperatorExpectingThrow(parsed), std::logic_error);
}

TEST(RowTimeIntervalJoinOperatorTest, RejectsLegacyTopLevelNonEquiCondition)
{
    nlohmann::json parsed = nlohmann::json::parse(makeDesc("InnerJoin", -10, 20));
    parsed.erase("joinFunction");
    parsed["nonEquiCondition"] = comparison("LESS_THAN", 1, 2, 5);
    EXPECT_THROW(constructOperatorExpectingThrow(parsed), std::logic_error);
}

// ---------------------------------------------------------------------------
// Non-equi condition coverage: single comparison, AND/OR/NOT, NULL operands.
// ---------------------------------------------------------------------------

TEST(RowTimeIntervalJoinOperatorTest, NonEquiIntLessThan)
{
    auto ctx = createOperator(makeNonEquiDesc(
        "InnerJoin",
        -10,
        20,
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "INTEGER"},
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "INTEGER"},
        {1},
        {1},
        0,
        0,
        comparison("LESS_THAN", 1, 2, 5)));

    processLeftInt(ctx.op, 1, "k1", 5);
    processLeftInt(ctx.op, 1, "k1", 20);
    processRightInt(ctx.op, 1, "k1", 10);

    std::vector<std::vector<std::string>> expected = {{"1", "k1", "5", "1", "k1", "10"}};
    EXPECT_TRUE(expectCellRowsMultiset(collectCellRows(ctx.out), expected));
    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, NonEquiBigIntLessThan)
{
    auto ctx = createOperator(makeNonEquiDesc(
        "InnerJoin",
        -10,
        20,
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "BIGINT"},
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "BIGINT"},
        {1},
        {1},
        0,
        0,
        comparison("LESS_THAN", 2, 2, 5)));

    processLeftLong(ctx.op, 1, "k1", 5);
    processLeftLong(ctx.op, 1, "k1", 20);
    processRightLong(ctx.op, 1, "k1", 10);

    std::vector<std::vector<std::string>> expected = {{"1", "k1", "5", "1", "k1", "10"}};
    EXPECT_TRUE(expectCellRowsMultiset(collectCellRows(ctx.out), expected));
    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, NonEquiVarcharLessThan)
{
    auto ctx = createOperator(makeNonEquiDesc(
        "InnerJoin",
        -10,
        20,
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "VARCHAR(2147483647)"},
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "VARCHAR(2147483647)"},
        {1},
        {1},
        0,
        0,
        comparison("LESS_THAN", 15, 2, 5)));

    processLeftChar(ctx.op, 1, "k1", "a");
    processLeftChar(ctx.op, 1, "k1", "z");
    processRightChar(ctx.op, 1, "k1", "m");

    std::vector<std::vector<std::string>> expected = {{"1", "k1", "a", "1", "k1", "m"}};
    EXPECT_TRUE(expectCellRowsMultiset(collectCellRows(ctx.out), expected));
    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, NonEquiDateLessThan)
{
    auto ctx = createOperator(makeNonEquiDesc(
        "InnerJoin",
        -10,
        20,
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "DATE"},
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "DATE"},
        {1},
        {1},
        0,
        0,
        comparison("LESS_THAN", 1, 2, 5)));

    processLeftInt(ctx.op, 1, "k1", 5);
    processLeftInt(ctx.op, 1, "k1", 20);
    processRightInt(ctx.op, 1, "k1", 10);

    std::vector<std::vector<std::string>> expected = {{"1", "k1", "5", "1", "k1", "10"}};
    EXPECT_TRUE(expectCellRowsMultiset(collectCellRows(ctx.out), expected));
    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, NonEquiTimeLessThan)
{
    auto ctx = createOperator(makeNonEquiDesc(
        "InnerJoin",
        -10,
        20,
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "TIME_WITHOUT_TIME_ZONE(3)"},
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "TIME_WITHOUT_TIME_ZONE(3)"},
        {1},
        {1},
        0,
        0,
        comparison("LESS_THAN", 2, 2, 5)));

    processLeftLong(ctx.op, 1, "k1", 5);
    processLeftLong(ctx.op, 1, "k1", 20);
    processRightLong(ctx.op, 1, "k1", 10);

    std::vector<std::vector<std::string>> expected = {{"1", "k1", "5", "1", "k1", "10"}};
    EXPECT_TRUE(expectCellRowsMultiset(collectCellRows(ctx.out), expected));
    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, NonEquiTimestampLessThan)
{
    auto ctx = createOperator(makeNonEquiDesc(
        "InnerJoin",
        -10,
        20,
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "TIMESTAMP_WITHOUT_TIME_ZONE(3)"},
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "TIMESTAMP_WITHOUT_TIME_ZONE(3)"},
        {1},
        {1},
        0,
        0,
        comparison("LESS_THAN", 2, 2, 5)));

    processLeftLong(ctx.op, 1, "k1", 5);
    processLeftLong(ctx.op, 1, "k1", 20);
    processRightLong(ctx.op, 1, "k1", 10);

    std::vector<std::vector<std::string>> expected = {{"1", "k1", "5", "1", "k1", "10"}};
    EXPECT_TRUE(expectCellRowsMultiset(collectCellRows(ctx.out), expected));
    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, NonEquiTimestampLtzLessThan)
{
    auto ctx = createOperator(makeNonEquiDesc(
        "InnerJoin",
        -10,
        20,
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "TIMESTAMP_LTZ(3)"},
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "TIMESTAMP_LTZ(3)"},
        {1},
        {1},
        0,
        0,
        comparison("LESS_THAN", 2, 2, 5)));

    processLeftLong(ctx.op, 1, "k1", 5);
    processLeftLong(ctx.op, 1, "k1", 20);
    processRightLong(ctx.op, 1, "k1", 10);

    std::vector<std::vector<std::string>> expected = {{"1", "k1", "5", "1", "k1", "10"}};
    EXPECT_TRUE(expectCellRowsMultiset(collectCellRows(ctx.out), expected));
    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, NonEquiIntAndCondition)
{
    auto ctx = createOperator(makeNonEquiDesc(
        "InnerJoin",
        -10,
        20,
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "INTEGER"},
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "INTEGER"},
        {1},
        {1},
        0,
        0,
        logical(
            "AND",
            comparison("LESS_THAN", 1, 2, 5),
            comparisonWithLiteral("LESS_THAN", 1, 5, 100))));

    processLeftInt(ctx.op, 1, "k1", 5);
    processLeftInt(ctx.op, 1, "k1", 200);
    processRightInt(ctx.op, 1, "k1", 10);
    processRightInt(ctx.op, 1, "k1", 200);

    std::vector<std::vector<std::string>> expected = {{"1", "k1", "5", "1", "k1", "10"}};
    EXPECT_TRUE(expectCellRowsMultiset(collectCellRows(ctx.out), expected));
    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, NonEquiIntOrCondition)
{
    auto ctx = createOperator(makeNonEquiDesc(
        "InnerJoin",
        -10,
        20,
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "INTEGER"},
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "INTEGER"},
        {1},
        {1},
        0,
        0,
        logical(
            "OR",
            comparison("LESS_THAN", 1, 2, 5),
            comparisonWithLiteral("EQUAL", 1, 2, 100))));

    processLeftInt(ctx.op, 1, "k1", 100);
    processLeftInt(ctx.op, 1, "k1", 5);
    processRightInt(ctx.op, 1, "k1", 5);
    processRightInt(ctx.op, 1, "k1", 10);

    std::vector<std::vector<std::string>> expected = {
        {"1", "k1", "100", "1", "k1", "5"},
        {"1", "k1", "100", "1", "k1", "10"},
        {"1", "k1", "5", "1", "k1", "10"}};
    EXPECT_TRUE(expectCellRowsMultiset(collectCellRows(ctx.out), expected));
    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, NonEquiIntNotCondition)
{
    auto ctx = createOperator(makeNonEquiDesc(
        "InnerJoin",
        -10,
        20,
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "INTEGER"},
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "INTEGER"},
        {1},
        {1},
        0,
        0,
        logicalNot(comparison("LESS_THAN", 1, 2, 5))));

    // key "a": 10 < 5 is false -> NOT true -> match.
    processLeftInt(ctx.op, 1, "a", 10);
    processRightInt(ctx.op, 1, "a", 5);
    // key "b": 5 < 10 is true -> NOT false -> no match.
    processLeftInt(ctx.op, 1, "b", 5);
    processRightInt(ctx.op, 1, "b", 10);

    std::vector<std::vector<std::string>> expected = {{"1", "a", "10", "1", "a", "5"}};
    EXPECT_TRUE(expectCellRowsMultiset(collectCellRows(ctx.out), expected));
    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, NonEquiIntNullOperandDoesNotMatch)
{
    auto ctx = createOperator(makeNonEquiDesc(
        "InnerJoin",
        -10,
        20,
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "INTEGER"},
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "INTEGER"},
        {1},
        {1},
        0,
        0,
        comparison("LESS_THAN", 1, 2, 5)));

    processLeftInt(ctx.op, 1, "k1", std::optional<int32_t>{});
    processRightInt(ctx.op, 1, "k1", 10);

    EXPECT_TRUE(expectCellRowsMultiset(collectCellRows(ctx.out), {}));
    destroyOperator(ctx);
}

// ---------------------------------------------------------------------------
// CHAR blank-padding / truncation semantics (Flink fixed-length CHAR).
// ---------------------------------------------------------------------------

TEST(RowTimeIntervalJoinOperatorTest, NonEquiCharPadsShorterOperand)
{
    auto ctx = createOperator(makeNonEquiDesc(
        "InnerJoin",
        -10,
        20,
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "CHAR"},
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "CHAR"},
        {1},
        {1},
        0,
        0,
        comparison("EQUAL", 15, 2, 5),
        {-1, -1, 3},
        {-1, -1, 3}));

    // 'ab' must be padded to 'ab ' so it equals the stored 'ab '.
    processLeftChar(ctx.op, 1, "k1", "ab");
    processRightChar(ctx.op, 1, "k1", "ab ");

    std::vector<std::vector<std::string>> expected = {{"1", "k1", "ab", "1", "k1", "ab "}};
    EXPECT_TRUE(expectCellRowsMultiset(collectCellRows(ctx.out), expected));
    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, NonEquiCharTruncatesLongerOperand)
{
    auto ctx = createOperator(makeNonEquiDesc(
        "InnerJoin",
        -10,
        20,
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "CHAR"},
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "CHAR"},
        {1},
        {1},
        0,
        0,
        comparison("EQUAL", 15, 2, 5),
        {-1, -1, 3},
        {-1, -1, 3}));

    // 'abcd' must be truncated to 'abc' so it equals 'abc'.
    processLeftChar(ctx.op, 1, "k1", "abcd");
    processRightChar(ctx.op, 1, "k1", "abc");

    std::vector<std::vector<std::string>> expected = {{"1", "k1", "abcd", "1", "k1", "abc"}};
    EXPECT_TRUE(expectCellRowsMultiset(collectCellRows(ctx.out), expected));
    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, NonEquiCharPadsMultibyteByCodePoint)
{
    auto ctx = createOperator(makeNonEquiDesc(
        "InnerJoin",
        -10,
        20,
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "CHAR"},
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "CHAR"},
        {1},
        {1},
        0,
        0,
        comparison("EQUAL", 15, 2, 5),
        {-1, -1, 3},
        {-1, -1, 3}));

    // '中' is one character (three UTF-8 bytes) and must be padded to three characters,
    // i.e. '中  ', to match the right operand. A byte-based length check would not pad.
    processLeftChar(ctx.op, 1, "k1", "中");
    processRightChar(ctx.op, 1, "k1", "中  ");

    std::vector<std::vector<std::string>> expected = {{"1", "k1", "中", "1", "k1", "中  "}};
    EXPECT_TRUE(expectCellRowsMultiset(collectCellRows(ctx.out), expected));
    destroyOperator(ctx);
}

// ---------------------------------------------------------------------------
// Extended expression coverage (plan A): arithmetic / IN / BETWEEN.
// ---------------------------------------------------------------------------

TEST(RowTimeIntervalJoinOperatorTest, NonEquiIntArithmeticCondition)
{
    auto ctx = createOperator(makeNonEquiDesc(
        "InnerJoin",
        -10,
        20,
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "INTEGER"},
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "INTEGER"},
        {1},
        {1},
        0,
        0,
        nlohmann::json{
            {"exprType", "BINARY"},
            {"returnType", 4},
            {"operator", "LESS_THAN"},
            {"left", nlohmann::json{
                {"exprType", "BINARY"},
                {"returnType", 1},
                {"operator", "ADD"},
                {"left", fieldRef(1, 2)},
                {"right", intLiteral(1)}}},
            {"right", fieldRef(1, 5)}}));

    processLeftInt(ctx.op, 1, "k1", 5);
    processLeftInt(ctx.op, 1, "k1", 20);
    processRightInt(ctx.op, 1, "k1", 10);

    std::vector<std::vector<std::string>> expected = {{"1", "k1", "5", "1", "k1", "10"}};
    EXPECT_TRUE(expectCellRowsMultiset(collectCellRows(ctx.out), expected));
    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, NonEquiIntInCondition)
{
    auto ctx = createOperator(makeNonEquiDesc(
        "InnerJoin",
        -10,
        20,
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "INTEGER"},
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "INTEGER"},
        {1},
        {1},
        0,
        0,
        nlohmann::json{
            {"exprType", "IN"},
            {"returnType", 4},
            {"arguments", nlohmann::json::array({fieldRef(1, 2), intLiteral(5), intLiteral(7)})}}));

    processLeftInt(ctx.op, 1, "k1", 5);
    processLeftInt(ctx.op, 1, "k1", 9);
    processRightInt(ctx.op, 1, "k1", 10);

    std::vector<std::vector<std::string>> expected = {{"1", "k1", "5", "1", "k1", "10"}};
    EXPECT_TRUE(expectCellRowsMultiset(collectCellRows(ctx.out), expected));
    destroyOperator(ctx);
}

TEST(RowTimeIntervalJoinOperatorTest, NonEquiIntBetweenCondition)
{
    auto ctx = createOperator(makeNonEquiDesc(
        "InnerJoin",
        -10,
        20,
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "INTEGER"},
        {"TIMESTAMP(3)", "VARCHAR(2147483647)", "INTEGER"},
        {1},
        {1},
        0,
        0,
        nlohmann::json{
            {"exprType", "BETWEEN"},
            {"returnType", 4},
            {"value", fieldRef(1, 2)},
            {"lower_bound", intLiteral(1)},
            {"upper_bound", intLiteral(10)}}));

    processLeftInt(ctx.op, 1, "k1", 5);
    processLeftInt(ctx.op, 1, "k1", 20);
    processRightInt(ctx.op, 1, "k1", 10);

    std::vector<std::vector<std::string>> expected = {{"1", "k1", "5", "1", "k1", "10"}};
    EXPECT_TRUE(expectCellRowsMultiset(collectCellRows(ctx.out), expected));
    destroyOperator(ctx);
}

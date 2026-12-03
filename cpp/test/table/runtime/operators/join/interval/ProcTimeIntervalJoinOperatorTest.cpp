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

// Ported from Flink's ProcTimeIntervalJoinTest. Processing time has no time column, so the row
// schema is {BIGINT join key, VARCHAR value} and the operator clock is driven explicitly by a
// manual ProcessingTimeService, mirroring Flink's TestProcessingTimeService#setCurrentTime.

#include <gtest/gtest.h>
#include <cstdint>
#include <map>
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
#include "streaming/runtime/tasks/ProcessingTimeService.h"
#include "table/data/RowData.h"
#include "table/data/RowKind.h"
#include "table/data/binary/BinaryRowData.h"
#include "table/data/vectorbatch/VectorBatch.h"
#include "table/runtime/operators/join/interval/IntervalJoinCache.h"
#include "table/runtime/operators/join/interval/IntervalJoinCacheSerializer.h"
#include "table/runtime/operators/join/interval/ProcTimeIntervalJoinOperator.h"
#include "table/typeutils/BinaryRowDataSerializer.h"
#include "test/core/operators/OutputTest.h"

using namespace omnistream;

namespace {

using KeyType = std::shared_ptr<RowData>;
using JoinOperator = ProcTimeIntervalJoinOperator<KeyType>;
using VarcharVector = omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>;

const char* const kKeyType = "BIGINT";
const char* const kValueType = "VARCHAR(2147483647)";

/**
 * A deterministic processing clock. Unlike the temporal-sort test clock, this mirrors Flink's
 * TestProcessingTimeService: timers registered during a callback that are already in the past are
 * drained in the same advanceTo call, and the callback receives the registered timer timestamp.
 */
class ManualProcessingTimeService : public ProcessingTimeService {
public:
    int64_t now = 0;
    std::multimap<int64_t, ProcessingTimeCallback*> timers;

    int64_t getCurrentProcessingTime() override
    {
        return now;
    }

    ScheduledFutureTask* registerTimer(int64_t timestamp, ProcessingTimeCallback* callback) override
    {
        timers.emplace(timestamp, callback);
        return nullptr;
    }

    ScheduledFutureTask* scheduleWithFixedDelay(ProcessingTimeCallback*, long, long) override
    {
        return nullptr;
    }

    void advanceTo(int64_t timestamp)
    {
        now = timestamp;
        while (!timers.empty() && timers.begin()->first <= timestamp) {
            auto it = timers.begin();
            int64_t timerTimestamp = it->first;
            ProcessingTimeCallback* callback = it->second;
            timers.erase(it);
            callback->OnProcessingTime(timerTimestamp);
        }
    }
};

std::string makeDesc(const std::string& joinType, int64_t lowerBound, int64_t upperBound)
{
    nlohmann::json desc;
    desc["originDescription"] = nullptr;
    desc["leftInputTypes"] = {kKeyType, kValueType};
    desc["rightInputTypes"] = {kKeyType, kValueType};
    desc["leftJoinKey"] = {0};
    desc["rightJoinKey"] = {0};
    desc["joinFunction"] = {
        {"nonEquiCondition", nullptr},
        {"filterNulls", nlohmann::json::array({true})},
    };
    desc["joinType"] = joinType;
    desc["leftLowerBound"] = lowerBound;
    desc["leftUpperBound"] = upperBound;
    desc["allowedLateness"] = 0;
    return desc.dump();
}

struct TestContext {
    ManualProcessingTimeService* clock = nullptr;
    JoinOperator* op = nullptr;
    OutputTestVectorBatch* out = nullptr;
    StreamTaskStateInitializerImpl* initializer = nullptr;
    omnistream::RuntimeEnvironmentV2* env = nullptr;
    TaskInformationPOD* taskInfo = nullptr;
};

TestContext createOperator(const std::string& description)
{
    TestContext ctx;
    ctx.clock = new ManualProcessingTimeService();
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
    // The timer service manager is created during initializeState(), so the clock must be
    // attached before that call.
    ctx.op->setProcessingTimeService(ctx.clock);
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
    delete ctx.clock;
    ctx.clock = nullptr;
    delete ctx.taskInfo;
    ctx.taskInfo = nullptr;
    delete ctx.env;
    ctx.env = nullptr;
}

omnistream::VectorBatch* makeSingleRowBatch(int64_t key, const std::string& value)
{
    auto* batch = new omnistream::VectorBatch(1);
    auto* keyColumn = new omniruntime::vec::Vector<int64_t>(1);
    keyColumn->SetValue(0, key);
    batch->Append(keyColumn);
    auto* valueColumn = new VarcharVector(1);
    valueColumn->SetValue(0, std::string_view(value));
    batch->Append(valueColumn);
    batch->setRowKind(0, RowKind::INSERT);
    return batch;
}

void processLeft(JoinOperator* op, int64_t key, const std::string& value)
{
    op->processBatch1(new StreamRecord(makeSingleRowBatch(key, value)));
}

void processRight(JoinOperator* op, int64_t key, const std::string& value)
{
    op->processBatch2(new StreamRecord(makeSingleRowBatch(key, value)));
}

struct OutRow {
    std::optional<int64_t> leftKey;
    std::optional<std::string> leftValue;
    std::optional<int64_t> rightKey;
    std::optional<std::string> rightValue;

    bool operator==(const OutRow& other) const
    {
        return leftKey == other.leftKey && leftValue == other.leftValue && rightKey == other.rightKey &&
               rightValue == other.rightValue;
    }
};

OutRow match(int64_t leftKey, const std::string& leftValue, int64_t rightKey, const std::string& rightValue)
{
    return OutRow{leftKey, leftValue, rightKey, rightValue};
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
    oss << "(" << value(row.leftKey) << "," << value(row.leftValue) << "," << value(row.rightKey) << ","
        << value(row.rightValue) << ")";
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

KeyType makeKey(int64_t key)
{
    auto* row = BinaryRowData::createBinaryRowDataWithMem(1);
    row->setLong(0, key);
    return KeyType(row);
}

size_t cacheSize(JoinOperator* op, const std::string& stateName, int64_t key)
{
    op->setCurrentKey(makeKey(key));
    auto* descriptor = new MapStateDescriptor<int64_t, std::shared_ptr<IntervalJoinCache>>(
        stateName, new LongSerializer(), new IntervalJoinCacheSerializer(2, {kKeyType, kValueType}));
    descriptor->setKeyValueBackendTypeId(BackendDataType::BIGINT_BK, BackendDataType::INTERVAL_JOIN_CACHE_BK);
    auto* state = op->getRuntimeContext()->template getMapState<int64_t, std::shared_ptr<IntervalJoinCache>>(descriptor);
    auto* entries = state->entries();
    return entries == nullptr ? 0u : entries->size();
}

size_t leftCacheSize(JoinOperator* op, int64_t key)
{
    return cacheSize(op, "IntervalJoinLeftCache", key);
}

size_t rightCacheSize(JoinOperator* op, int64_t key)
{
    return cacheSize(op, "IntervalJoinRightCache", key);
}

} // namespace

/** a.proctime >= b.proctime - 10 and a.proctime <= b.proctime + 20. */
TEST(ProcTimeIntervalJoinOperatorTest, ProcTimeInnerJoinWithCommonBounds)
{
    auto ctx = createOperator(makeDesc("InnerJoin", -10, 20));

    ctx.clock->advanceTo(1);
    processLeft(ctx.op, 1, "1a1");
    EXPECT_EQ(1u, leftCacheSize(ctx.op, 1));

    ctx.clock->advanceTo(2);
    processLeft(ctx.op, 2, "2a2");
    EXPECT_EQ(1u, leftCacheSize(ctx.op, 2));

    ctx.clock->advanceTo(3);
    processLeft(ctx.op, 1, "1a3");
    EXPECT_EQ(2u, leftCacheSize(ctx.op, 1));
    EXPECT_EQ(1u, leftCacheSize(ctx.op, 2));

    processRight(ctx.op, 1, "1b3");
    EXPECT_EQ(1u, rightCacheSize(ctx.op, 1));

    ctx.clock->advanceTo(4);
    processRight(ctx.op, 2, "2b4");
    EXPECT_EQ(1u, rightCacheSize(ctx.op, 1));
    EXPECT_EQ(1u, rightCacheSize(ctx.op, 2));

    // Test for -10 boundary (13 - 10 = 3): the left row (key = 1, time = 1) is eagerly removed.
    ctx.clock->advanceTo(13);
    processRight(ctx.op, 1, "1b13");
    EXPECT_EQ(1u, leftCacheSize(ctx.op, 1));
    EXPECT_EQ(2u, rightCacheSize(ctx.op, 1));

    // Test for +20 boundary (13 + 20 = 33): processing-time cleanup timers remove both left rows
    // cached at time 1 and time 2, while the right cache still holds the time 3 and time 4 rows.
    ctx.clock->advanceTo(33);
    EXPECT_EQ(0u, leftCacheSize(ctx.op, 1));
    EXPECT_EQ(0u, leftCacheSize(ctx.op, 2));
    EXPECT_EQ(2u, rightCacheSize(ctx.op, 1));
    EXPECT_EQ(1u, rightCacheSize(ctx.op, 2));

    processLeft(ctx.op, 1, "1a33");
    processLeft(ctx.op, 2, "2a33");
    // The right row (key = 2, time = 4) is eagerly removed here.
    processRight(ctx.op, 2, "2b33");

    std::vector<OutRow> expected = {
        match(1, "1a1", 1, "1b3"),
        match(1, "1a3", 1, "1b3"),
        match(2, "2a2", 2, "2b4"),
        match(1, "1a3", 1, "1b13"),
        match(1, "1a33", 1, "1b13"),
        match(2, "2a33", 2, "2b33"),
    };
    EXPECT_TRUE(expectRowsMultiset(collectRows(ctx.out), expected));

    destroyOperator(ctx);
}

/** a.proctime >= b.proctime - 10 and a.proctime <= b.proctime - 5. */
TEST(ProcTimeIntervalJoinOperatorTest, ProcTimeInnerJoinWithNegativeBounds)
{
    auto ctx = createOperator(makeDesc("InnerJoin", -10, -5));

    ctx.clock->advanceTo(1);
    processLeft(ctx.op, 1, "1a1");

    ctx.clock->advanceTo(2);
    processLeft(ctx.op, 2, "2a2");

    ctx.clock->advanceTo(3);
    processLeft(ctx.op, 1, "1a3");
    EXPECT_EQ(2u, leftCacheSize(ctx.op, 1));
    EXPECT_EQ(1u, leftCacheSize(ctx.op, 2));

    // All the right rows will not be cached.
    processRight(ctx.op, 1, "1b3");
    EXPECT_EQ(0u, rightCacheSize(ctx.op, 1));
    EXPECT_EQ(0u, rightCacheSize(ctx.op, 2));

    ctx.clock->advanceTo(7);
    // Meets a.proctime <= b.proctime - 5; this row is only joined without being cached.
    processRight(ctx.op, 2, "2b7");
    EXPECT_EQ(0u, rightCacheSize(ctx.op, 2));
    EXPECT_EQ(2u, leftCacheSize(ctx.op, 1));
    EXPECT_EQ(1u, leftCacheSize(ctx.op, 2));

    ctx.clock->advanceTo(12);
    // The left row (key = 1, time = 1) is eagerly removed here.
    processRight(ctx.op, 1, "1b12");
    EXPECT_EQ(1u, leftCacheSize(ctx.op, 1));
    EXPECT_EQ(1u, leftCacheSize(ctx.op, 2));

    // No timers are triggered yet (the next one is at time 14 for key = 1).
    ctx.clock->advanceTo(13);
    EXPECT_EQ(1u, leftCacheSize(ctx.op, 1));
    EXPECT_EQ(1u, leftCacheSize(ctx.op, 2));

    // Trigger the timer registered by the left row (key = 1, time = 1)
    // (1 + 10 + 2 + 0 + 1 = 14). The left row (key = 1, time = 3) is removed here.
    ctx.clock->advanceTo(14);
    EXPECT_EQ(0u, leftCacheSize(ctx.op, 1));
    EXPECT_EQ(1u, leftCacheSize(ctx.op, 2));

    // Clean up the left row (key = 2, time = 2) at timer (2 + 10 + 2 + 0 + 1 = 15).
    ctx.clock->advanceTo(16);
    EXPECT_EQ(0u, leftCacheSize(ctx.op, 1));
    EXPECT_EQ(0u, leftCacheSize(ctx.op, 2));

    std::vector<OutRow> expected = {
        match(2, "2a2", 2, "2b7"),
        match(1, "1a3", 1, "1b12"),
    };
    EXPECT_TRUE(expectRowsMultiset(collectRows(ctx.out), expected));

    destroyOperator(ctx);
}

TEST(ProcTimeIntervalJoinOperatorTest, StateCachingAndCleanup)
{
    auto ctx = createOperator(makeDesc("InnerJoin", -5, 9));

    ctx.clock->advanceTo(1);
    processLeft(ctx.op, 1, "a1");
    ctx.clock->advanceTo(2);
    processLeft(ctx.op, 1, "a2");
    processRight(ctx.op, 1, "b1");

    EXPECT_EQ(2u, leftCacheSize(ctx.op, 1));
    EXPECT_EQ(1u, rightCacheSize(ctx.op, 1));

    // No timer is due yet; both caches keep their rows.
    ctx.clock->advanceTo(6);
    EXPECT_EQ(2u, leftCacheSize(ctx.op, 1));
    EXPECT_EQ(1u, rightCacheSize(ctx.op, 1));

    // Left cleanup timer: 1 + leftRelativeSize(5) + minCleanUpInterval(7) + 1 = 14.
    ctx.clock->advanceTo(14);
    EXPECT_EQ(0u, leftCacheSize(ctx.op, 1));
    EXPECT_EQ(1u, rightCacheSize(ctx.op, 1));

    // Right cleanup timer: 2 + rightRelativeSize(9) + minCleanUpInterval(7) + 1 = 19.
    ctx.clock->advanceTo(19);
    EXPECT_EQ(0u, leftCacheSize(ctx.op, 1));
    EXPECT_EQ(0u, rightCacheSize(ctx.op, 1));

    destroyOperator(ctx);
}

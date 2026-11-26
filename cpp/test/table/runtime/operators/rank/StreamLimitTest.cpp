/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 *
 * Unit tests for the streaming Limit shape (StreamExecLimit -> Rank with
 * PartitionSpec.ALL_IN_ONE + SortSpec.ANY): empty partitionKey and empty
 * sortFieldIndices. Covers AppendOnlyTopNFunction / FastTop1Function
 * (insert-only input) and RetractableTopNFunction (input with retracts).
 * Design: docs/detailed-design/支持流式Limit_native算子详细设计.md
 * Remote run: tneltest --gtest_filter='StreamLimitTest.*'
 */

#include <gtest/gtest.h>
#include <algorithm>
#include <cmath>
#include <cstring>
#include <limits>
#include <numeric>
#include <functional>
#include <map>
#include "table/runtime/operators/rank/AppendOnlyTopNFunction.h"
#include "table/runtime/operators/rank/FastTop1Function.h"
#include "table/runtime/operators/rank/RetractableTopNFunction.h"
#include "table/data/vectorbatch/VectorBatch.h"
#include "streaming/api/functions/KeyedProcessFunction.h"
#include "api/operators/KeyedProcessOperator.h"
#include "core/operators/OutputTest.h"
#include "taskmanager/OmniRuntimeEnvironment.h"
#include "api/common/TaskInfoImpl.h"
#include "table/typeutils/BinaryRowDataSerializer.h"
#include "OmniOperatorJIT/core/test/util/test_util.h"
#include <nlohmann/json.hpp>

namespace {

// Mirrors the JSON written by the shadowed StreamExecRank overlay for a
// StreamExecLimit node: ALL_IN_ONE -> partitionKey [], SortSpec.ANY ->
// sortFieldIndices [], outputRankNumber always false.
std::string MakeLimitConfig(const std::string& rankRange, const std::string& processFunction, bool generateUpdateBefore)
{
    return R"DELIM({"originDescription":null,
"inputTypes":["BIGINT", "BIGINT"],
"outputTypes":["BIGINT", "BIGINT"],
"partitionKey":[],
"outputRankNumber":false,
"rankRange":")DELIM" + rankRange + R"DELIM(",
"generateUpdateBefore":)DELIM" + (generateUpdateBefore ? "true" : "false") + R"DELIM(,
"processFunction":")DELIM" + processFunction + R"DELIM(",
"sortFieldIndices":[],
"sortAscendingOrders":[],
"sortNullsIsLast":[]})DELIM";
}

struct LimitFixture {
    KeyedProcessOperator<RowData*, RowData*, RowData*>* op = nullptr;
    BatchOutputTest* output = nullptr;
};

template <typename Func>
auto* MakeOperator(const std::string& description, Output* output, Func** function = nullptr,
    bool rocksdb = false)
{
    const nlohmann::json rankConfig = nlohmann::json::parse(description);
    auto* func = new Func(rankConfig);
    if (function != nullptr) {
        *function = func;
    }
    auto* op = new KeyedProcessOperator(
        reinterpret_cast<KeyedProcessFunction<RowData*, RowData*, RowData*>*>(func), output, rankConfig);
    op->setup();
    auto* env2 = new omnistream::RuntimeEnvironmentV2();
    auto* taskInfo = new TaskInformationPOD();
    taskInfo->setStateBackend(rocksdb ? "EmbeddedRocksDBStateBackend" : "HashMapStateBackend");
    if (rocksdb) {
        taskInfo->setRocksdbStorePaths({"/tmp/omnistream-sortlimit-rocks-ut"});
    }
    {
        auto configPOD = taskInfo->getStreamConfigPOD();
        auto operatorDesc = configPOD.getOperatorDescription();
        operatorDesc.setOperatorId("deadbeefdeadbeefdeadbeefdeadbeef");
        configPOD.setOperatorDescription(operatorDesc);
        taskInfo->setStreamConfigPOD(configPOD);
    }
    if (rocksdb) {
        auto jobId = omnistream::JobIDPOD(1, 2);
        auto* store = new TaskLocalStateStore(jobId, omnistream::JobVertexID(3, 4), 0,
            std::make_shared<LocalRecoveryConfig>(nullptr));
        env2->SetTaskStateManager(std::make_shared<omnistream::TaskStateManager>(
            jobId, omnistream::ExecutionAttemptIDPOD::randomId(), store, nullptr));
    } else {
        env2->SetTaskStateManager(std::make_shared<omnistream::TaskStateManager>());
    }
    env2->setTaskConfiguration(*taskInfo);
    auto* initializer = rocksdb
        ? new StreamTaskStateInitializerImpl(new EmbeddedRocksDBStateBackend(*taskInfo), env2)
        : new StreamTaskStateInitializerImpl(env2);
    // The streaming Limit key is the arity-0 row (ALL_IN_ONE).
    TypeSerializer* ser = new BinaryRowDataSerializer(0);
    op->initializeState(initializer, ser);
    EXPECT_NO_THROW(op->open());
    return op;
}

template <typename Func>
LimitFixture MakeOperator(const std::string& description)
{
    auto* output = new BatchOutputTest();
    return {MakeOperator<Func>(description, output), output};
}

omnistream::VectorBatch* MakeBatch(const std::vector<int64_t>& ids, const std::vector<int64_t>& vals)
{
    const int rowCnt = static_cast<int>(ids.size());
    auto* vb = new omnistream::VectorBatch(rowCnt);
    vb->Append(omniruntime::TestUtil::CreateVector(rowCnt, const_cast<int64_t*>(ids.data())));
    vb->Append(omniruntime::TestUtil::CreateVector(rowCnt, const_cast<int64_t*>(vals.data())));
    return vb;
}

omnistream::VectorBatch* MakeBatchWithKinds(
    const std::vector<int64_t>& ids, const std::vector<int64_t>& vals, const std::vector<RowKind>& kinds)
{
    auto* vb = MakeBatch(ids, vals);
    std::vector<RowKind> kindBuf = kinds;
    vb->setRowKinds(0, kindBuf.data(), static_cast<int>(kindBuf.size()));
    return vb;
}

// BatchOutputTest keeps the LAST collected record: an unchanged record pointer
// across a processBatch call means nothing was emitted.
bool NothingEmitted(BatchOutputTest* output, void* recordBefore)
{
    return output->getStreamRecord() == recordBefore;
}

void ExpectRow(omnistream::VectorBatch* vb, int row, RowKind kind, int64_t id, int64_t val)
{
    EXPECT_EQ(kind, vb->getRowKind(row)) << "row " << row;
    EXPECT_EQ(id, reinterpret_cast<omniruntime::vec::Vector<int64_t>*>(vb->Get(0))->GetValue(row)) << "row " << row;
    EXPECT_EQ(val, reinterpret_cast<omniruntime::vec::Vector<int64_t>*>(vb->Get(1))->GetValue(row)) << "row " << row;
}

} // namespace

// L1: empty partitionKey/sortFieldIndices parse (previously threw) and
// LIMIT 3 keeps the first three rows in arrival order (FirstN semantics).
TEST(StreamLimitTest, AppendOnlyTopNLimitNKeepsFirstRows)
{
    auto fixture = MakeOperator<AppendOnlyTopNFunction<RowData*>>(
        MakeLimitConfig("rankStart=1, rankEnd=3", "AppendOnlyTopNFunction", false));
    fixture.op->processBatch(new StreamRecord(MakeBatch({1, 2, 3, 4, 5}, {10, 20, 30, 40, 50})));

    auto* actual = fixture.output->getVectorBatch();
    ASSERT_NE(actual, nullptr);
    ASSERT_EQ(3, actual->GetRowCount());
    ExpectRow(actual, 0, RowKind::INSERT, 1, 10);
    ExpectRow(actual, 1, RowKind::INSERT, 2, 20);
    ExpectRow(actual, 2, RowKind::INSERT, 3, 30);
}

// L2: offset window - rows in [1, rankStart) are counted but not emitted.
TEST(StreamLimitTest, AppendOnlyTopNOffsetSkipsLeadingRows)
{
    auto fixture = MakeOperator<AppendOnlyTopNFunction<RowData*>>(
        MakeLimitConfig("rankStart=3, rankEnd=4", "AppendOnlyTopNFunction", false));
    fixture.op->processBatch(new StreamRecord(MakeBatch({1, 2, 3, 4, 5}, {10, 20, 30, 40, 50})));

    auto* actual = fixture.output->getVectorBatch();
    ASSERT_NE(actual, nullptr);
    ASSERT_EQ(2, actual->GetRowCount());
    ExpectRow(actual, 0, RowKind::INSERT, 3, 30);
    ExpectRow(actual, 1, RowKind::INSERT, 4, 40);
}

// L3: the row counter carries across batches; after rankEnd no more output.
TEST(StreamLimitTest, AppendOnlyTopNCrossBatchCounter)
{
    auto fixture = MakeOperator<AppendOnlyTopNFunction<RowData*>>(
        MakeLimitConfig("rankStart=1, rankEnd=3", "AppendOnlyTopNFunction", false));
    fixture.op->processBatch(new StreamRecord(MakeBatch({1, 2}, {10, 20})));
    auto* actual1 = fixture.output->getVectorBatch();
    ASSERT_EQ(2, actual1->GetRowCount());

    fixture.op->processBatch(new StreamRecord(MakeBatch({3, 4, 5}, {30, 40, 50})));
    auto* actual2 = fixture.output->getVectorBatch();
    ASSERT_EQ(1, actual2->GetRowCount());
    ExpectRow(actual2, 0, RowKind::INSERT, 3, 30);
}

// L4: LIMIT 1 goes through FastTop1Function: with an empty sort key the
// comparison loop runs zero times (all equal), so the first row wins.
TEST(StreamLimitTest, FastTop1Limit1KeepsFirstRow)
{
    auto fixture = MakeOperator<FastTop1Function<RowData*>>(
        MakeLimitConfig("rankStart=1, rankEnd=1", "FastTop1Function", false));
    fixture.op->processBatch(new StreamRecord(MakeBatch({1, 2, 3}, {10, 20, 30})));
    auto* actual1 = fixture.output->getVectorBatch();
    ASSERT_NE(actual1, nullptr);
    ASSERT_EQ(1, actual1->GetRowCount());
    ExpectRow(actual1, 0, RowKind::INSERT, 1, 10);

    // a later batch must not replace the winner (empty sort key -> equal):
    // Flink's FastTop1 emits nothing when the new row does not beat the stored
    // top-1. The native FastTop1 still flushes an empty output batch, so the
    // assertion is on the row count, not on the record pointer.
    fixture.op->processBatch(new StreamRecord(MakeBatch({4}, {40})));
    ASSERT_EQ(0, fixture.output->getVectorBatch()->GetRowCount());
}

// R1: LIMIT 3 on a retract stream. Insert 4 rows -> first 3 emitted; retract
// the 2nd row -> DELETE it and INSERT the promoted 4th row (window stays full).
TEST(StreamLimitTest, RetractBasicDeleteAndPromotion)
{
    auto fixture = MakeOperator<RetractableTopNFunction<RowData*>>(
        MakeLimitConfig("rankStart=1, rankEnd=3", "RetractableTopNFunction", false));
    fixture.op->processBatch(new StreamRecord(MakeBatch({1, 2, 3, 4}, {10, 20, 30, 40})));
    auto* actual1 = fixture.output->getVectorBatch();
    ASSERT_EQ(3, actual1->GetRowCount());

    fixture.op->processBatch(new StreamRecord(MakeBatchWithKinds({2}, {20}, {RowKind::DELETE})));
    auto* actual2 = fixture.output->getVectorBatch();
    ASSERT_EQ(2, actual2->GetRowCount());
    ExpectRow(actual2, 0, RowKind::DELETE, 2, 20);
    ExpectRow(actual2, 1, RowKind::INSERT, 4, 40);
}

// R2: retract of a row beyond the window must be removed SILENTLY (the
// !stateRemoved fallback). If the row stayed in state, the later rank-1
// retract would resurrect it via promotion.
TEST(StreamLimitTest, RetractBeyondWindowSilentFallback)
{
    auto fixture = MakeOperator<RetractableTopNFunction<RowData*>>(
        MakeLimitConfig("rankStart=1, rankEnd=2", "RetractableTopNFunction", false));
    fixture.op->processBatch(new StreamRecord(MakeBatch({1, 2, 3}, {10, 20, 30})));
    ASSERT_EQ(2, fixture.output->getVectorBatch()->GetRowCount());

    void* before = fixture.output->getStreamRecord();
    fixture.op->processBatch(new StreamRecord(MakeBatchWithKinds({3}, {30}, {RowKind::DELETE})));
    EXPECT_TRUE(NothingEmitted(fixture.output, before)); // silent removal

    fixture.op->processBatch(new StreamRecord(MakeBatchWithKinds({1}, {10}, {RowKind::DELETE})));
    auto* actual = fixture.output->getVectorBatch();
    ASSERT_EQ(1, actual->GetRowCount()); // exactly the DELETE, no +I of row 3
    ExpectRow(actual, 0, RowKind::DELETE, 1, 10);
}

// R3: OFFSET retract cascade (LIMIT 2 OFFSET 2, generateUpdateBefore). Removing
// the rank-3 row shifts ranks 4,5 down: UB/UA pairs for both window slots.
TEST(StreamLimitTest, RetractOffsetCascade)
{
    auto fixture = MakeOperator<RetractableTopNFunction<RowData*>>(
        MakeLimitConfig("rankStart=3, rankEnd=4", "RetractableTopNFunction", true));
    fixture.op->processBatch(new StreamRecord(MakeBatch({1, 2, 3, 4, 5}, {10, 20, 30, 40, 50})));
    ASSERT_EQ(2, fixture.output->getVectorBatch()->GetRowCount());

    fixture.op->processBatch(new StreamRecord(MakeBatchWithKinds({3}, {30}, {RowKind::DELETE})));
    auto* actual = fixture.output->getVectorBatch();
    ASSERT_EQ(4, actual->GetRowCount());
    ExpectRow(actual, 0, RowKind::UPDATE_BEFORE, 3, 30);
    ExpectRow(actual, 1, RowKind::UPDATE_AFTER, 4, 40);
    ExpectRow(actual, 2, RowKind::UPDATE_BEFORE, 4, 40);
    ExpectRow(actual, 3, RowKind::UPDATE_AFTER, 5, 50);
}

TEST(StreamLimitTest, SortLimitEmitsEveryPositionChangeAndKeepsSortKeysInState)
{
    auto config = nlohmann::json::parse(MakeLimitConfig("rankStart=2, rankEnd=3", "AppendOnlyTopNFunction", true));
    config["sortFieldIndices"] = {1, 0};
    config["sortAscendingOrders"] = {false, true};
    config["sortNullsIsLast"] = {true, true};
    auto fixture = MakeOperator<AppendOnlyTopNFunction<RowData*>>(config.dump());

    auto* first = MakeBatch({1, 2, 3, 4}, {90, 80, 70, 100});
    first->setTimestamp(3, 40);
    fixture.op->processBatch(new StreamRecord(first));

    auto* output = fixture.output->getVectorBatch();
    ASSERT_EQ(6, output->GetRowCount());
    ExpectRow(output, 0, RowKind::INSERT, 2, 80);
    ExpectRow(output, 1, RowKind::INSERT, 3, 70);
    ExpectRow(output, 2, RowKind::UPDATE_BEFORE, 2, 80);
    ExpectRow(output, 3, RowKind::UPDATE_AFTER, 1, 90);
    ExpectRow(output, 4, RowKind::UPDATE_BEFORE, 3, 70);
    ExpectRow(output, 5, RowKind::UPDATE_AFTER, 2, 80);
    EXPECT_EQ(40, output->getTimestamp(5));

    fixture.op->processBatch(new StreamRecord(MakeBatch({0}, {90})));
    output = fixture.output->getVectorBatch();
    ASSERT_EQ(4, output->GetRowCount());
    ExpectRow(output, 0, RowKind::UPDATE_BEFORE, 1, 90);
    ExpectRow(output, 1, RowKind::UPDATE_AFTER, 0, 90);
    ExpectRow(output, 2, RowKind::UPDATE_BEFORE, 2, 80);
    ExpectRow(output, 3, RowKind::UPDATE_AFTER, 1, 90);
}

TEST(StreamLimitTest, SortLimitKeepsStringsAcrossBatchesAndClosesOnBothBackends)
{
    for (bool rocksdb : {false, true}) {
        SCOPED_TRACE(rocksdb ? "RocksDB" : "Heap");
        auto config = nlohmann::json::parse(MakeLimitConfig("rankStart=1, rankEnd=2", "AppendOnlyTopNFunction", true));
        config["inputTypes"] = {"BIGINT", "VARCHAR(2000)"};
        config["outputTypes"] = config["inputTypes"];
        config["sortFieldIndices"] = {1, 0};
        config["sortAscendingOrders"] = {false, true};
        config["sortNullsIsLast"] = {true, true};
        BatchOutputTest output;
        auto* op = MakeOperator<AppendOnlyTopNFunction<RowData*>>(config.dump(), &output, nullptr, rocksdb);
        auto batch = [](int64_t id, const std::string& text) {
            auto* result = omnistream::VectorBatch::CreateVectorBatch(1, {OMNI_LONG, OMNI_VARCHAR});
            static_cast<omniruntime::vec::Vector<int64_t>*>(result->Get(0))->SetValue(0, id);
            using Strings = omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>;
            static_cast<Strings*>(result->Get(1))->SetValue(0, std::string_view(text));
            return result;
        };
        const std::string first = "alpha_" + std::string(128, 'x');
        const std::string second = "zeta_" + std::string(128, 'y');
        const std::string third = "middle_" + std::string(128, 'z');
        op->processBatch(new StreamRecord(batch(1, first)));
        op->processBatch(new StreamRecord(batch(2, second)));
        op->processBatch(new StreamRecord(batch(3, third)));
        auto* actual = output.getVectorBatch();
        ASSERT_EQ(2, actual->GetRowCount());
        EXPECT_EQ(RowKind::DELETE, actual->getRowKind(0));
        EXPECT_EQ(RowKind::INSERT, actual->getRowKind(1));
        EXPECT_EQ(1, static_cast<omniruntime::vec::Vector<int64_t>*>(actual->Get(0))->GetValue(0));
        EXPECT_EQ(3, static_cast<omniruntime::vec::Vector<int64_t>*>(actual->Get(0))->GetValue(1));
        EXPECT_EQ(first, omniruntime::vec::VectorHelper::GetFlatValue<OMNI_VARCHAR>(actual->Get(1), 0));
        EXPECT_EQ(third, omniruntime::vec::VectorHelper::GetFlatValue<OMNI_VARCHAR>(actual->Get(1), 1));
        op->close();
        delete op;
    }
}

TEST(StreamLimitTest, SharedRankMatchesReferenceAcrossSupportedTypesAndBackends)
{
    struct TypeCase { std::string name; int64_t step = 1; };
    std::vector<TypeCase> types{{"INT"}, {"INTEGER"}, {"BIGINT"}, {"BOOLEAN"}, {"DATE"},
        {"CHAR(8)"}, {"VARCHAR(2000)"}, {"STRING"}};
    for (const std::string temporal : {"TIME_WITHOUT_TIME_ZONE", "TIMESTAMP_WITHOUT_TIME_ZONE",
             "TIMESTAMP_WITH_LOCAL_TIME_ZONE"}) {
        int64_t step = 1000;
        for (int p = 0; p <= 3; ++p, step /= 10) {
            types.push_back({temporal + "(" + std::to_string(p) + ")", step});
        }
    }
    class ReferenceOutput : public BatchOutputTest {
    public:
        std::function<void(omnistream::VectorBatch*)> check;
        void collect(void* record) override
        {
            auto* stream = static_cast<StreamRecord*>(record);
            auto* batch = static_cast<omnistream::VectorBatch*>(stream->getValue());
            check(batch);
            delete batch;
            delete stream;
        }
    };
    class UnbatchedRank : public AppendOnlyTopNFunction<RowData*> {
    public:
        explicit UnbatchedRank(const nlohmann::json& config)
            : AppendOnlyTopNFunction<RowData*>(config, false, false) {}
    };
    const std::vector<int64_t> ids{9, 2, 7, 1, 6, 0};
    for (const auto& type : types) {
        const auto nativeType = LogicalType::flinkTypeToOmniTypeId(type.name);
        const bool text = nativeType == OMNI_CHAR || nativeType == OMNI_VARCHAR;
        const bool boolean = nativeType == OMNI_BOOLEAN;
        std::vector<int64_t> values{-5, 10, 3, 0, 3, 10};
        if (type.name.find("TIME") == 0) {
            values[0] = 0;
        }
        if (boolean) {
            for (auto& value : values) value = value > 0;
        }
        auto stringValue = [&](int64_t value) {
            std::string result = value < 0 ? "alpha" : value == 3 ? "中文" : "长字符串";
            return type.name == "CHAR(8)" ? result : result + std::string(128, 'x');
        };
        for (bool rocksdb : {false, true}) {
            for (bool ascending : {false, true}) {
                SCOPED_TRACE(type.name + (rocksdb ? " RocksDB" : " Heap") + (ascending ? " ASC OFFSET" : " DESC"));
                const bool nullsLast = !ascending;
                const bool secondaryKey = !ascending;
                const int offset = ascending ? 1 : 0;
                auto config = nlohmann::json::parse(MakeLimitConfig(
                    ascending ? "rankStart=2, rankEnd=3" : "rankStart=1, rankEnd=2", "AppendOnlyTopNFunction", true));
                config["inputTypes"] = {"BIGINT", type.name};
                config["outputTypes"] = config["inputTypes"];
                config["sortFieldIndices"] = secondaryKey ? std::vector<int>{1, 0} : std::vector<int>{1};
                config["sortAscendingOrders"] = secondaryKey ? std::vector<bool>{ascending, true} : std::vector<bool>{ascending};
                config["sortNullsIsLast"] = secondaryKey ? std::vector<bool>{nullsLast, true} : std::vector<bool>{nullsLast};
                std::map<int64_t, int> actual;
                int64_t timestamp = 0;
                ReferenceOutput output;
                output.check = [&](omnistream::VectorBatch* batch) {
                    for (int r = 0; r < batch->GetRowCount(); ++r) {
                        const int64_t id = omniruntime::vec::VectorHelper::GetValueFromVector<int64_t>(batch->Get(0), r);
                        const auto index = std::distance(ids.begin(), std::find(ids.begin(), ids.end(), id));
                        ASSERT_LT(index, ids.size());
                        const auto kind = batch->getRowKind(r);
                        const int count = actual[id] + ((kind == RowKind::INSERT || kind == RowKind::UPDATE_AFTER) ? 1 : -1);
                        EXPECT_GE(count, 0);
                        if (count == 0) actual.erase(id); else actual[id] = count;
                        EXPECT_EQ(timestamp, batch->getTimestamp(r));
                        EXPECT_EQ(index == 3, batch->Get(1)->IsNull(r));
                        if (index == 3) continue;
                        if (text) {
                            EXPECT_EQ(stringValue(values[index]), omniruntime::vec::VectorHelper::GetFlatValue<OMNI_VARCHAR>(batch->Get(1), r));
                        } else if (boolean) {
                            EXPECT_EQ(values[index] != 0, omniruntime::vec::VectorHelper::GetValueFromVector<bool>(batch->Get(1), r));
                        } else if (nativeType == OMNI_INT || nativeType == OMNI_DATE32) {
                            EXPECT_EQ(values[index], omniruntime::vec::VectorHelper::GetValueFromVector<int32_t>(batch->Get(1), r));
                        } else {
                            EXPECT_EQ(values[index] * type.step, omniruntime::vec::VectorHelper::GetValueFromVector<int64_t>(batch->Get(1), r));
                        }
                    }
                };
                auto* op = ascending
                    ? MakeOperator<UnbatchedRank>(config.dump(), &output, nullptr, rocksdb)
                    : MakeOperator<AppendOnlyTopNFunction<RowData*>>(config.dump(), &output, nullptr, rocksdb);
                for (size_t i = 0; i < ids.size(); ++i) {
                    const std::string inputText = stringValue(values[i]);
                    auto* batch = omnistream::VectorBatch::CreateVectorBatch(1, {OMNI_LONG, nativeType});
                    static_cast<omniruntime::vec::Vector<int64_t>*>(batch->Get(0))->SetValue(0, ids[i]);
                    if (i == 3) {
                        batch->Get(1)->SetNull(0);
                    } else if (text) {
                        using Strings = omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>;
                        static_cast<Strings*>(batch->Get(1))->SetValue(0, std::string_view(inputText));
                    } else if (boolean) {
                        static_cast<omniruntime::vec::Vector<bool>*>(batch->Get(1))->SetValue(0, values[i] != 0);
                    } else if (nativeType == OMNI_INT || nativeType == OMNI_DATE32) {
                        static_cast<omniruntime::vec::Vector<int32_t>*>(batch->Get(1))->SetValue(0, values[i]);
                    } else {
                        static_cast<omniruntime::vec::Vector<int64_t>*>(batch->Get(1))->SetValue(0, values[i] * type.step);
                    }
                    timestamp = 100000 + i * 1000;
                    batch->setTimestamp(0, timestamp);
                    op->processBatch(new StreamRecord(batch));
                    std::vector<size_t> order(i + 1);
                    std::iota(order.begin(), order.end(), 0);
                    std::stable_sort(order.begin(), order.end(), [&](size_t a, size_t b) {
                        if ((a == 3) != (b == 3)) return a == 3 ? !nullsLast : nullsLast;
                        if (a != 3 && values[a] != values[b]) return ascending ? values[a] < values[b] : values[a] > values[b];
                        return secondaryKey && ids[a] < ids[b];
                    });
                    std::map<int64_t, int> expected;
                    for (size_t rank = offset; rank < order.size() && rank < static_cast<size_t>(offset + 2); ++rank) {
                        expected[ids[order[rank]]] = 1;
                    }
                    EXPECT_EQ(expected, actual) << "after input " << i;
                }
                op->close();
                delete op;
            }
        }
    }
}

TEST(StreamLimitTest, SortLimitWithoutOffsetEmitsDeleteForEviction)
{
    auto config = nlohmann::json::parse(MakeLimitConfig("rankStart=1, rankEnd=2", "AppendOnlyTopNFunction", true));
    config["sortFieldIndices"] = {1};
    config["sortAscendingOrders"] = {false};
    config["sortNullsIsLast"] = {true};
    auto fixture = MakeOperator<AppendOnlyTopNFunction<RowData*>>(config.dump());
    fixture.op->processBatch(new StreamRecord(MakeBatch({1, 2, 3}, {10, 20, 30})));

    auto* output = fixture.output->getVectorBatch();
    ASSERT_EQ(4, output->GetRowCount());
    ExpectRow(output, 0, RowKind::INSERT, 1, 10);
    ExpectRow(output, 1, RowKind::INSERT, 2, 20);
    ExpectRow(output, 2, RowKind::DELETE, 1, 10);
    ExpectRow(output, 3, RowKind::INSERT, 3, 30);
}

class ObservedGlobalTop1 : public FastTop1Function<RowData*> {
public:
    using FastTop1Function<RowData*>::FastTop1Function;
    long cacheHits() const { return hitCount; }
    long requests() const { return requestCount; }
};

TEST(StreamLimitTest, SortLimitTop1CachesWinnerAcrossMoreThanLruCapacityBatches)
{
    auto config = nlohmann::json::parse(MakeLimitConfig("rankStart=1, rankEnd=1", "FastTop1Function", true));
    config["sortFieldIndices"] = {1, 0};
    config["sortAscendingOrders"] = {false, true};
    config["sortNullsIsLast"] = {true, true};
    auto* output = new BatchOutputTest();
    ObservedGlobalTop1* function = nullptr;
    auto* op = MakeOperator<ObservedGlobalTop1>(config.dump(), output, &function);
    for (int64_t i = 1; i <= 1100; ++i) {
        auto* batch = MakeBatch({i}, {i});
        batch->setTimestamp(0, i * 10);
        op->processBatch(new StreamRecord(batch));
        auto* actual = output->getVectorBatch();
        ASSERT_EQ(i == 1 ? 1 : 2, actual->GetRowCount());
        if (i != 1) {
            ExpectRow(actual, 0, RowKind::UPDATE_BEFORE, i - 1, i - 1);
        }
        ExpectRow(actual, i == 1 ? 0 : 1, i == 1 ? RowKind::INSERT : RowKind::UPDATE_AFTER, i, i);
        EXPECT_EQ(i * 10, actual->getTimestamp(actual->GetRowCount() - 1));
    }
    EXPECT_EQ(1100, function->requests());
    EXPECT_EQ(1099, function->cacheHits());
}

TEST(StreamLimitTest, SortLimitTop1KeepsCacheThroughEmptyAndLosingBatches)
{
    for (bool updateBefore : {false, true}) {
        auto config = nlohmann::json::parse(MakeLimitConfig("rankStart=1, rankEnd=1", "FastTop1Function", updateBefore));
        config["sortFieldIndices"] = {1, 0};
        config["sortAscendingOrders"] = {false, true};
        config["sortNullsIsLast"] = {true, true};
        auto* output = new BatchOutputTest();
        ObservedGlobalTop1* function = nullptr;
        auto* op = MakeOperator<ObservedGlobalTop1>(config.dump(), output, &function);
        op->processBatch(new StreamRecord(MakeBatch({1}, {100})));
        auto* before = output->getStreamRecord();
        op->processBatch(new StreamRecord(MakeBatch({}, {})));
        op->processBatch(new StreamRecord(MakeBatch({2, 3}, {90, 100})));
        EXPECT_TRUE(NothingEmitted(output, before));
        op->processBatch(new StreamRecord(MakeBatch({0}, {100})));
        auto* actual = output->getVectorBatch();
        ASSERT_EQ(updateBefore ? 2 : 1, actual->GetRowCount());
        if (updateBefore) {
            ExpectRow(actual, 0, RowKind::UPDATE_BEFORE, 1, 100);
        }
        ExpectRow(actual, updateBefore ? 1 : 0, RowKind::UPDATE_AFTER, 0, 100);
        EXPECT_EQ(3, function->requests());
        EXPECT_EQ(2, function->cacheHits());
    }
}

TEST(StreamLimitTest, SortLimitTop1RocksDbCacheSurvivesLosingBatchesAndReleasesWinner)
{
    auto config = nlohmann::json::parse(MakeLimitConfig("rankStart=1, rankEnd=1", "FastTop1Function", true));
    config["sortFieldIndices"] = {1};
    config["sortAscendingOrders"] = {false};
    config["sortNullsIsLast"] = {true};
    auto* output = new BatchOutputTest();
    ObservedGlobalTop1* function = nullptr;
    auto* op = MakeOperator<ObservedGlobalTop1>(config.dump(), output, &function, true);
    op->processBatch(new StreamRecord(MakeBatch({1}, {100})));
    auto* before = output->getStreamRecord();
    for (int i = 0; i < 1100; ++i) {
        op->processBatch(new StreamRecord(MakeBatch({2}, {90})));
    }
    EXPECT_TRUE(NothingEmitted(output, before));
    op->processBatch(new StreamRecord(MakeBatch({3}, {110})));
    auto* actual = output->getVectorBatch();
    ASSERT_EQ(2, actual->GetRowCount());
    ExpectRow(actual, 0, RowKind::UPDATE_BEFORE, 1, 100);
    ExpectRow(actual, 1, RowKind::UPDATE_AFTER, 3, 110);
    EXPECT_EQ(1102, function->requests());
    EXPECT_EQ(1101, function->cacheHits());
    // RocksDB retains serialized bytes rather than the winner pointer. Closing
    // the function must release the cached winner without double deletion.
    delete function;
}

TEST(StreamLimitTest, SortLimitTop1NullOrderingAcrossBatches)
{
    for (bool nullsLast : {false, true}) {
        auto config = nlohmann::json::parse(MakeLimitConfig("rankStart=1, rankEnd=1", "FastTop1Function", true));
        config["sortFieldIndices"] = {1};
        config["sortAscendingOrders"] = {true};
        config["sortNullsIsLast"] = {nullsLast};
        auto fixture = MakeOperator<FastTop1Function<RowData*>>(config.dump());
        auto* nullBatch = MakeBatch({1}, {0});
        nullBatch->Get(1)->SetNull(0);
        fixture.op->processBatch(new StreamRecord(nullBatch));
        auto* before = fixture.output->getStreamRecord();
        fixture.op->processBatch(new StreamRecord(MakeBatch({2}, {-10})));
        if (nullsLast) {
            auto* actual = fixture.output->getVectorBatch();
            ASSERT_EQ(2, actual->GetRowCount());
            EXPECT_TRUE(actual->Get(1)->IsNull(0));
            ExpectRow(actual, 1, RowKind::UPDATE_AFTER, 2, -10);
        } else {
            EXPECT_TRUE(NothingEmitted(fixture.output, before));
        }
    }
}

TEST(StreamLimitTest, SortLimitTop1RetainsFloatingPointFractions)
{
    auto config = nlohmann::json::parse(MakeLimitConfig("rankStart=1, rankEnd=1", "FastTop1Function", true));
    config["inputTypes"] = {"DOUBLE", "DOUBLE"};
    config["outputTypes"] = config["inputTypes"];
    config["sortFieldIndices"] = {0, 1};
    config["sortAscendingOrders"] = {false, false};
    config["sortNullsIsLast"] = {true, true};
    auto fixture = MakeOperator<FastTop1Function<RowData*>>(config.dump());

    double scores[] = {1.1, 1.9, 1.9, 1.8};
    double secondary[] = {1.0, 1.1, 1.9, 2.0};
    auto* batch = new omnistream::VectorBatch(4);
    batch->Append(omniruntime::TestUtil::CreateVector(4, scores));
    batch->Append(omniruntime::TestUtil::CreateVector(4, secondary));
    fixture.op->processBatch(new StreamRecord(batch));

    auto* output = fixture.output->getVectorBatch();
    ASSERT_EQ(5, output->GetRowCount());
    EXPECT_EQ(RowKind::INSERT, output->getRowKind(0));
    EXPECT_EQ(RowKind::UPDATE_BEFORE, output->getRowKind(1));
    EXPECT_EQ(RowKind::UPDATE_AFTER, output->getRowKind(2));
    EXPECT_EQ(RowKind::UPDATE_BEFORE, output->getRowKind(3));
    EXPECT_EQ(RowKind::UPDATE_AFTER, output->getRowKind(4));
    EXPECT_DOUBLE_EQ(1.1, static_cast<omniruntime::vec::Vector<double>*>(output->Get(0))->GetValue(0));
    EXPECT_DOUBLE_EQ(1.9, static_cast<omniruntime::vec::Vector<double>*>(output->Get(0))->GetValue(2));
    EXPECT_DOUBLE_EQ(secondary[2], static_cast<omniruntime::vec::Vector<double>*>(output->Get(1))->GetValue(4));
}

TEST(StreamLimitTest, SortLimitChunksUpdatesFromOneInputInRankOrder)
{
    auto config = nlohmann::json::parse(MakeLimitConfig("rankStart=2, rankEnd=602", "AppendOnlyTopNFunction", true));
    config["sortFieldIndices"] = {0};
    config["sortAscendingOrders"] = {true};
    config["sortNullsIsLast"] = {true};
    for (bool sameInputBatch : {false, true}) {
        SCOPED_TRACE(sameInputBatch);
        OutputTestVectorBatch output;
        auto* op = MakeOperator<AppendOnlyTopNFunction<RowData*>>(config.dump(), &output);
        std::vector<int64_t> ids(602);
        std::iota(ids.begin(), ids.end(), 1);
        if (sameInputBatch) {
            ids.push_back(0);
            auto* batch = MakeBatch(ids, ids);
            batch->setTimestamp(602, 42);
            op->processBatch(new StreamRecord(batch));
        } else {
            op->processBatch(new StreamRecord(MakeBatch(ids, ids)));
            auto* first = MakeBatch({0}, {0});
            first->setTimestamp(0, 42);
            op->processBatch(new StreamRecord(first));
        }

        int change = 0;
        for (auto* batch : output.getAll()) {
            ASSERT_LE(batch->GetRowCount(), 1024);
            for (int row = 0; row < batch->GetRowCount(); ++row, ++change) {
                if (change < 601) {
                    ExpectRow(batch, row, RowKind::INSERT, change + 2, change + 2);
                    EXPECT_EQ(0, batch->getTimestamp(row));
                } else {
                    int update = change - 601;
                    bool before = update % 2 == 0;
                    int id = update / 2 + (before ? 2 : 1);
                    ExpectRow(batch, row, before ? RowKind::UPDATE_BEFORE : RowKind::UPDATE_AFTER, id, id);
                    EXPECT_EQ(42, batch->getTimestamp(row));
                }
            }
        }
        EXPECT_EQ(1803, change);
        EXPECT_EQ(sameInputBatch ? 2u : 3u, output.getAll().size());
    }
}

TEST(StreamLimitTest, RetractSortLimitClosesAfterPromotionOnBothBackends)
{
    for (bool rocksdb : {false, true}) {
        SCOPED_TRACE(rocksdb ? "RocksDB" : "Heap");
        auto config = nlohmann::json::parse(MakeLimitConfig("rankStart=1, rankEnd=2", "RetractableTopNFunction", true));
        config["sortFieldIndices"] = {1};
        config["sortAscendingOrders"] = {false};
        config["sortNullsIsLast"] = {true};
        BatchOutputTest output;
        auto* op = MakeOperator<RetractableTopNFunction<RowData*>>(config.dump(), &output, nullptr, rocksdb);
        op->processBatch(new StreamRecord(MakeBatch({1, 2, 3}, {100, 90, 80})));
        op->processBatch(new StreamRecord(MakeBatchWithKinds({1}, {100}, {RowKind::DELETE})));
        auto* actual = output.getVectorBatch();
        ASSERT_EQ(2, actual->GetRowCount());
        ExpectRow(actual, 0, RowKind::DELETE, 1, 100);
        ExpectRow(actual, 1, RowKind::INSERT, 3, 80);
        op->close();
        delete op;
    }
}

TEST(StreamLimitTest, RetractSortLimitRemovesMatchingDoublePayload)
{
    auto config = nlohmann::json::parse(MakeLimitConfig("rankStart=1, rankEnd=2", "RetractableTopNFunction", true));
    config["inputTypes"] = {"BIGINT", "DOUBLE"};
    config["outputTypes"] = config["inputTypes"];
    config["sortFieldIndices"] = {0};
    config["sortAscendingOrders"] = {true};
    config["sortNullsIsLast"] = {true};
    auto fixture = MakeOperator<RetractableTopNFunction<RowData*>>(config.dump());
    double nan = std::numeric_limits<double>::quiet_NaN();
    int64_t keys[] = {1, 1, 1, 1, 1};
    double values[] = {0.0, -0.0, nan, -0.0, nan};
    auto* batch = new omnistream::VectorBatch(5);
    batch->Append(omniruntime::TestUtil::CreateVector(5, keys));
    batch->Append(omniruntime::TestUtil::CreateVector(5, values));
    batch->setRowKind(3, RowKind::DELETE);
    batch->setRowKind(4, RowKind::DELETE);
    fixture.op->processBatch(new StreamRecord(batch));

    auto* output = fixture.output->getVectorBatch();
    ASSERT_EQ(5, output->GetRowCount());
    auto* payload = static_cast<omniruntime::vec::Vector<double>*>(output->Get(1));
    EXPECT_EQ(RowKind::DELETE, output->getRowKind(2));
    EXPECT_TRUE(std::signbit(payload->GetValue(2)));
    EXPECT_EQ(RowKind::INSERT, output->getRowKind(3));
    EXPECT_TRUE(std::isnan(payload->GetValue(3)));
    EXPECT_EQ(RowKind::DELETE, output->getRowKind(4));
    EXPECT_TRUE(std::isnan(payload->GetValue(4)));
}

TEST(StreamLimitTest, RetractSortLimitRemovesNanPayloadAcrossBatches)
{
    auto config = nlohmann::json::parse(MakeLimitConfig("rankStart=1, rankEnd=1", "RetractableTopNFunction", true));
    config["inputTypes"] = {"BIGINT", "DOUBLE"};
    config["outputTypes"] = config["inputTypes"];
    config["sortFieldIndices"] = {0};
    config["sortAscendingOrders"] = {true};
    config["sortNullsIsLast"] = {true};
    auto fixture = MakeOperator<RetractableTopNFunction<RowData*>>(config.dump());
    for (RowKind kind : {RowKind::INSERT, RowKind::DELETE}) {
        int64_t key = 1;
        double nan = std::numeric_limits<double>::quiet_NaN();
        auto* batch = new omnistream::VectorBatch(1);
        batch->Append(omniruntime::TestUtil::CreateVector(1, &key));
        batch->Append(omniruntime::TestUtil::CreateVector(1, &nan));
        batch->setRowKind(0, kind);
        fixture.op->processBatch(new StreamRecord(batch));
        auto* output = fixture.output->getVectorBatch();
        ASSERT_EQ(1, output->GetRowCount());
        EXPECT_EQ(kind, output->getRowKind(0));
        EXPECT_TRUE(std::isnan(static_cast<omniruntime::vec::Vector<double>*>(output->Get(1))->GetValue(0)));
    }
}

#include <gtest/gtest.h>
#include <chrono>
#include <filesystem>
#include <string>

#include "table/runtime/operators/join/temporal/TemporalProcessTimeJoinOperator.h"
#include "runtime/taskmanager/OmniRuntimeEnvironment.h"
#include "runtime/state/EmbeddedRocksDBStateBackend.h"
#include "runtime/state/TaskLocalStateStore.h"
#include "functions/Configuration.h"
#include "test/core/operators/OutputTest.h"
#include "core/typeutils/LongSerializer.h"

namespace {

omnistream::VectorBatch* batch(int64_t key, int32_t value, RowKind kind = RowKind::INSERT)
{
    auto* result = new omnistream::VectorBatch(1);
    auto* keys = new omniruntime::vec::Vector<int64_t>(1);
    auto* values = new omniruntime::vec::Vector<int32_t>(1);
    keys->SetValue(0, key);
    values->SetValue(0, value);
    result->Append(keys);
    result->Append(values);
    result->setRowKind(0, kind);
    return result;
}

nlohmann::json config(const char* joinType)
{
    return {
        {"leftInputTypes", {"BIGINT", "INT"}},
        {"rightInputTypes", {"BIGINT", "INT"}},
        {"leftJoinKey", {0}},
        {"rightJoinKey", {0}},
        {"joinType", joinType},
        {"nonEquiCondition",
         {{"exprType", "BINARY"},
          {"returnType", 4},
          {"operator", "GREATER_THAN_OR_EQUAL"},
          {"left", {{"exprType", "FIELD_REFERENCE"}, {"dataType", 1}, {"colVal", 3}}},
          {"right", {{"exprType", "FIELD_REFERENCE"}, {"dataType", 1}, {"colVal", 1}}}}}};
}

struct TestEnvironment {
    omnistream::RuntimeEnvironmentV2* env = new omnistream::RuntimeEnvironmentV2();
    TaskInformationPOD* taskInfo = new TaskInformationPOD();
    StreamTaskStateInitializerImpl* initializer;

    TestEnvironment()
    {
        taskInfo->setStateBackend("HashMapStateBackend");
        auto streamConfig = taskInfo->getStreamConfigPOD();
        auto description = streamConfig.getOperatorDescription();
        description.setOperatorId("deadbeefdeadbeefdeadbeefdeadbeef");
        streamConfig.setOperatorDescription(description);
        taskInfo->setStreamConfigPOD(streamConfig);
        env->SetTaskStateManager(std::make_shared<omnistream::TaskStateManager>());
        env->setTaskConfiguration(*taskInfo);
        initializer = new StreamTaskStateInitializerImpl(env);
    }

    ~TestEnvironment()
    {
        delete initializer;
        delete taskInfo;
    }
};

} // namespace

TEST(TemporalProcessTimeJoinOperatorTest, InnerJoinUsesCurrentRightRowImmediately)
{
    OutputTestVectorBatch output;
    TemporalProcessTimeJoinOperator<int64_t> op(config("InnerJoin"), &output);
    TestEnvironment testEnv;
    op.setup();
    op.initializeState(testEnv.initializer, new LongSerializer());
    op.open();

    op.processBatch1(new StreamRecord(batch(7, 10)));
    EXPECT_TRUE(output.getAll().empty());

    op.processBatch2(new StreamRecord(batch(7, 20)));
    op.processBatch1(new StreamRecord(batch(7, 1)));
    ASSERT_EQ(output.getAll().size(), 1);
    EXPECT_EQ(output.getAll()[0]->GetValueAt<int32_t>(3, 0), 20);

    op.processBatch2(new StreamRecord(batch(7, 30, RowKind::UPDATE_AFTER)));
    op.processBatch1(new StreamRecord(batch(7, 2, RowKind::DELETE)));
    ASSERT_EQ(output.getAll().size(), 2);
    EXPECT_EQ(output.getAll()[1]->GetValueAt<int32_t>(3, 0), 30);
    EXPECT_EQ(output.getAll()[1]->getRowKind(0), RowKind::DELETE);

    op.processBatch2(new StreamRecord(batch(7, 30, RowKind::DELETE)));
    op.processBatch1(new StreamRecord(batch(7, 3)));
    EXPECT_EQ(output.getAll().size(), 2);
    op.close();
}

TEST(TemporalProcessTimeJoinOperatorTest, LeftOuterJoinEmitsNullForMissingAndFailedMatch)
{
    OutputTestVectorBatch output;
    TemporalProcessTimeJoinOperator<int64_t> op(config("LeftOuterJoin"), &output);
    TestEnvironment testEnv;
    op.setup();
    op.initializeState(testEnv.initializer, new LongSerializer());
    op.open();

    op.processBatch1(new StreamRecord(batch(7, 1)));
    ASSERT_EQ(output.getAll().size(), 1);
    EXPECT_TRUE(output.getAll()[0]->Get(2)->IsNull(0));
    EXPECT_TRUE(output.getAll()[0]->Get(3)->IsNull(0));

    op.processBatch2(new StreamRecord(batch(7, 20)));
    op.processBatch1(new StreamRecord(batch(7, 2)));
    ASSERT_EQ(output.getAll().size(), 2);
    EXPECT_EQ(output.getAll()[1]->GetValueAt<int32_t>(3, 0), 20);

    op.processBatch2(new StreamRecord(batch(7, 30)));
    op.processBatch1(new StreamRecord(batch(7, 40)));
    ASSERT_EQ(output.getAll().size(), 3);
    EXPECT_TRUE(output.getAll()[2]->Get(2)->IsNull(0));
    EXPECT_TRUE(output.getAll()[2]->Get(3)->IsNull(0));

    op.processBatch2(new StreamRecord(batch(7, 30, RowKind::UPDATE_BEFORE)));
    op.processBatch1(new StreamRecord(batch(7, 4)));
    ASSERT_EQ(output.getAll().size(), 4);
    EXPECT_TRUE(output.getAll()[3]->Get(3)->IsNull(0));
    op.close();
}

TEST(TemporalProcessTimeJoinOperatorTest, RocksDBClearsCachedRightRowOnDelete)
{
    struct FalconConfigGuard {
        FalconConfigGuard()
        {
            Configuration::TM_CONFIG->setConfiguration(
                {{"state.backend.rocksdb.falcon.use-state-cache", "true"},
                 {"state.backend.rocksdb.falcon.state-cache-sizeLimit", "1"}});
        }
        ~FalconConfigGuard()
        {
            Configuration::TM_CONFIG->setConfiguration(
                {{"state.backend.rocksdb.falcon.use-state-cache", "false"},
                 {"state.backend.rocksdb.falcon.state-cache-sizeLimit", "3000"}});
        }
    } falconConfigGuard;

    const auto rocksPath =
        std::filesystem::temp_directory_path() /
        ("temporal-proctime-rocksdb-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    auto* env = new omnistream::RuntimeEnvironmentV2();
    auto* taskInfo = new TaskInformationPOD();
    taskInfo->setStateBackend("EmbeddedRocksDBStateBackend");
    taskInfo->setRocksdbStorePaths({rocksPath.string()});
    auto streamConfig = taskInfo->getStreamConfigPOD();
    auto description = streamConfig.getOperatorDescription();
    description.setOperatorId("deadbeefdeadbeefdeadbeefdeadbeef");
    streamConfig.setOperatorDescription(description);
    taskInfo->setStreamConfigPOD(streamConfig);
    auto jobId = omnistream::JobIDPOD(11, 12);
    auto jobVertexId = omnistream::JobVertexID(13, 14);
    auto attemptId = omnistream::ExecutionAttemptIDPOD::randomId();
    auto* stateStore = new TaskLocalStateStore(jobId, jobVertexId, 0, nullptr);
    auto* responder = new omnistream::NoOpCheckpoingResponder();
    env->SetTaskStateManager(std::make_shared<omnistream::TaskStateManager>(jobId, attemptId, stateStore, responder));
    env->setTaskConfiguration(*taskInfo);
    auto* initializer = new StreamTaskStateInitializerImpl(new EmbeddedRocksDBStateBackend(*taskInfo), env);

    {
        OutputTestVectorBatch output;
        TemporalProcessTimeJoinOperator<int64_t> op(config("LeftOuterJoin"), &output);
        op.setup();
        op.initializeState(initializer, new LongSerializer());
        op.open();

        op.processBatch2(new StreamRecord(batch(7, 20)));
        op.processBatch1(new StreamRecord(batch(7, 1)));
        ASSERT_EQ(output.getAll().size(), 1);
        EXPECT_EQ(output.getAll()[0]->GetValueAt<int32_t>(3, 0), 20);

        op.processBatch2(new StreamRecord(batch(7, 30, RowKind::UPDATE_AFTER)));
        op.processBatch1(new StreamRecord(batch(7, 2)));
        ASSERT_EQ(output.getAll().size(), 2);
        EXPECT_EQ(output.getAll()[1]->GetValueAt<int32_t>(3, 0), 30);

        op.processBatch2(new StreamRecord(batch(7, 30, RowKind::DELETE)));
        op.processBatch1(new StreamRecord(batch(7, 3)));
        ASSERT_EQ(output.getAll().size(), 3);
        EXPECT_TRUE(output.getAll()[2]->Get(2)->IsNull(0));
        EXPECT_TRUE(output.getAll()[2]->Get(3)->IsNull(0));

        op.processBatch2(new StreamRecord(batch(7, 40)));
        op.processBatch1(new StreamRecord(batch(7, 4)));
        ASSERT_EQ(output.getAll().size(), 4);
        EXPECT_EQ(output.getAll()[3]->GetValueAt<int32_t>(3, 0), 40);

        op.close();
    }
    delete initializer;
    delete taskInfo;
}

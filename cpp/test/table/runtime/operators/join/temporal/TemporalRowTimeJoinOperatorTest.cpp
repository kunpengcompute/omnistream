#include <gtest/gtest.h>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "table/runtime/operators/join/temporal/TemporalRowTimeJoinOperator.h"
#include "runtime/taskmanager/OmniRuntimeEnvironment.h"
#include "runtime/state/EmbeddedRocksDBStateBackend.h"
#include "runtime/state/TaskLocalStateStore.h"
#include "test/core/operators/OutputTest.h"
#include "core/typeutils/LongSerializer.h"
#include "streaming/runtime/tasks/SystemProcessingTimeService.h"

namespace {

omnistream::VectorBatch* batch(int64_t key, int64_t time, int32_t value)
{
    auto* result = new omnistream::VectorBatch(1);
    auto* keys = new omniruntime::vec::Vector<int64_t>(1);
    auto* times = new omniruntime::vec::Vector<int64_t>(1);
    auto* values = new omniruntime::vec::Vector<int32_t>(1);
    keys->SetValue(0, key);
    times->SetValue(0, time);
    values->SetValue(0, value);
    result->Append(keys);
    result->Append(times);
    result->Append(values);
    return result;
}

class NotifyingProcessingTimeService : public ProcessingTimeService {
public:
    ~NotifyingProcessingTimeService() override
    {
        service_.shutdownService();
    }

    int64_t getCurrentProcessingTime() override
    {
        return service_.getCurrentProcessingTime();
    }

    ScheduledFutureTask* registerTimer(int64_t timestamp, ProcessingTimeCallback* target) override
    {
        return service_.registerTimer(timestamp, wrap(target));
    }

    ScheduledFutureTask* scheduleWithFixedDelay(
        ProcessingTimeCallback* callback, long initialDelay, long period) override
    {
        return service_.scheduleWithFixedDelay(wrap(callback), initialDelay, period);
    }

    bool waitForCallbacks(size_t expected, std::chrono::milliseconds timeout)
    {
        std::unique_lock<std::mutex> lock(mutex_);
        return condition_.wait_for(lock, timeout, [this, expected] { return callbackCount_ >= expected; });
    }

    void shutdown()
    {
        service_.shutdownService();
    }

private:
    class NotifyingCallback : public ProcessingTimeCallback {
    public:
        NotifyingCallback(ProcessingTimeCallback* target, NotifyingProcessingTimeService* owner)
            : target_(target),
              owner_(owner)
        {
        }

        void OnProcessingTime(int64_t timestamp) override
        {
            target_->OnProcessingTime(timestamp);
            owner_->notifyCallback();
        }

    private:
        ProcessingTimeCallback* target_;
        NotifyingProcessingTimeService* owner_;
    };

    ProcessingTimeCallback* wrap(ProcessingTimeCallback* target)
    {
        auto callback = std::make_unique<NotifyingCallback>(target, this);
        auto* result = callback.get();
        std::lock_guard<std::mutex> lock(mutex_);
        callbacks_.emplace_back(std::move(callback));
        return result;
    }

    void notifyCallback()
    {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ++callbackCount_;
        }
        condition_.notify_all();
    }

    SystemProcessingTimeService service_;
    std::mutex mutex_;
    std::condition_variable condition_;
    size_t callbackCount_ = 0;
    std::vector<std::unique_ptr<ProcessingTimeCallback>> callbacks_;
};

} // namespace

TEST(TemporalRowTimeJoinOperatorTest, SelectsLatestVersionNotLaterThanLeftTime)
{
    nlohmann::json config = {
        {"leftInputTypes", {"BIGINT", "BIGINT", "INT"}},
        {"rightInputTypes", {"BIGINT", "BIGINT", "INT"}},
        {"leftJoinKey", {0}},
        {"rightJoinKey", {0}},
        {"leftTimeAttributeIndex", 1},
        {"rightTimeAttributeIndex", 1},
        {"nonEquiCondition",
         {{"exprType", "BINARY"},
          {"returnType", 4},
          {"operator", "GREATER_THAN_OR_EQUAL"},
          {"left", {{"exprType", "FIELD_REFERENCE"}, {"dataType", 1}, {"colVal", 5}}},
          {"right", {{"exprType", "FIELD_REFERENCE"}, {"dataType", 1}, {"colVal", 2}}}}},
        {"joinType", "InnerJoin"}};

    OutputTestVectorBatch output;
    TemporalRowTimeJoinOperator<int64_t> op(config, &output);
    auto* env = new omnistream::RuntimeEnvironmentV2();
    auto* taskInfo = new TaskInformationPOD();
    taskInfo->setStateBackend("HashMapStateBackend");
    {
        auto streamConfig = taskInfo->getStreamConfigPOD();
        auto description = streamConfig.getOperatorDescription();
        description.setOperatorId("deadbeefdeadbeefdeadbeefdeadbeef");
        streamConfig.setOperatorDescription(description);
        taskInfo->setStreamConfigPOD(streamConfig);
    }
    env->SetTaskStateManager(std::make_shared<omnistream::TaskStateManager>());
    env->setTaskConfiguration(*taskInfo);
    auto* initializer = new StreamTaskStateInitializerImpl(env);

    op.setup();
    op.initializeState(initializer, new LongSerializer());
    op.open();
    op.processBatch2(new StreamRecord(batch(7, 2, 20)));
    op.processBatch2(new StreamRecord(batch(7, 5, 50)));
    op.processBatch2(new StreamRecord(batch(7, 5, 55))); // identical rowtime replaces the old version
    op.processBatch2(new StreamRecord(batch(7, 9, 90)));
    op.processBatch1(new StreamRecord(batch(7, 1, 0)));
    op.processBatch1(new StreamRecord(batch(7, 7, 1)));
    op.processBatch1(new StreamRecord(batch(7, 7, 100))); // latest right version fails the extra condition
    EXPECT_TRUE(output.getAll().empty());
    EXPECT_TRUE(op.hasRegisteredEventTimeTimerForTesting());
    EXPECT_EQ(op.registeredEventTimeTimerForTesting(), 1);

    op.getInternalTimerService()->advanceWatermark(7);
    ASSERT_EQ(output.getAll().size(), 1);
    auto* joined = output.getAll().front();
    EXPECT_EQ(joined->GetValueAt<int32_t>(2, 0), 1);
    EXPECT_EQ(joined->GetValueAt<int64_t>(4, 0), 5);
    EXPECT_EQ(joined->GetValueAt<int32_t>(5, 0), 55);
    EXPECT_FALSE(op.hasRegisteredEventTimeTimerForTesting());

    op.processBatch1(new StreamRecord(batch(7, 4, 99))); // not discarded; older right version may already be gone
    op.processBatch1(new StreamRecord(batch(7, 10, 2)));
    EXPECT_EQ(op.registeredEventTimeTimerForTesting(), 4);
    op.getInternalTimerService()->advanceWatermark(10);
    ASSERT_EQ(output.getAll().size(), 2);
    auto* next = output.getAll().back();
    EXPECT_EQ(next->GetValueAt<int64_t>(4, 0), 9);
    EXPECT_EQ(next->GetValueAt<int32_t>(5, 0), 90);

    auto* retract = batch(7, 11, 3);
    retract->setRowKind(0, RowKind::DELETE);
    op.processBatch1(new StreamRecord(retract));
    op.getInternalTimerService()->advanceWatermark(11);
    ASSERT_EQ(output.getAll().size(), 3);
    EXPECT_EQ(output.getAll().back()->getRowKind(0), RowKind::DELETE);

    op.close();
    delete initializer;
    delete taskInfo;
}

TEST(TemporalRowTimeJoinOperatorTest, LeftOuterJoinEmitsMatchedAndNullRightRows)
{
    nlohmann::json config = {
        {"leftInputTypes", {"BIGINT", "BIGINT", "INT"}},
        {"rightInputTypes", {"BIGINT", "BIGINT", "INT"}},
        {"leftJoinKey", {0}},
        {"rightJoinKey", {0}},
        {"leftTimeAttributeIndex", 1},
        {"rightTimeAttributeIndex", 1},
        {"nonEquiCondition",
         {{"exprType", "BINARY"},
          {"returnType", 4},
          {"operator", "GREATER_THAN_OR_EQUAL"},
          {"left", {{"exprType", "FIELD_REFERENCE"}, {"dataType", 1}, {"colVal", 5}}},
          {"right", {{"exprType", "FIELD_REFERENCE"}, {"dataType", 1}, {"colVal", 2}}}}},
        {"joinType", "LeftOuterJoin"}};

    OutputTestVectorBatch output;
    TemporalRowTimeJoinOperator<int64_t> op(config, &output);
    auto* env = new omnistream::RuntimeEnvironmentV2();
    auto* taskInfo = new TaskInformationPOD();
    taskInfo->setStateBackend("HashMapStateBackend");
    {
        auto streamConfig = taskInfo->getStreamConfigPOD();
        auto description = streamConfig.getOperatorDescription();
        description.setOperatorId("deadbeefdeadbeefdeadbeefdeadbeef");
        streamConfig.setOperatorDescription(description);
        taskInfo->setStreamConfigPOD(streamConfig);
    }
    env->SetTaskStateManager(std::make_shared<omnistream::TaskStateManager>());
    env->setTaskConfiguration(*taskInfo);
    auto* initializer = new StreamTaskStateInitializerImpl(env);

    op.setup();
    op.initializeState(initializer, new LongSerializer());
    op.open();
    op.processBatch2(new StreamRecord(batch(7, 2, 20)));
    op.processBatch2(new StreamRecord(batch(7, 5, 55)));
    op.processBatch1(new StreamRecord(batch(7, 1, 0)));   // no right version yet
    op.processBatch1(new StreamRecord(batch(7, 7, 1)));   // matches right version at time 5
    op.processBatch1(new StreamRecord(batch(7, 7, 100))); // extra join condition is false
    EXPECT_TRUE(output.getAll().empty());

    op.getInternalTimerService()->advanceWatermark(7);
    ASSERT_EQ(output.getAll().size(), 3);

    auto* noVersion = output.getAll()[0];
    EXPECT_EQ(noVersion->GetValueAt<int64_t>(1, 0), 1);
    EXPECT_EQ(noVersion->GetValueAt<int32_t>(2, 0), 0);
    for (int column = 3; column < 6; ++column) {
        EXPECT_TRUE(noVersion->Get(column)->IsNull(0));
    }

    auto* matched = output.getAll()[1];
    EXPECT_EQ(matched->GetValueAt<int64_t>(1, 0), 7);
    EXPECT_EQ(matched->GetValueAt<int32_t>(2, 0), 1);
    EXPECT_EQ(matched->GetValueAt<int64_t>(4, 0), 5);
    EXPECT_EQ(matched->GetValueAt<int32_t>(5, 0), 55);

    auto* conditionFailed = output.getAll()[2];
    EXPECT_EQ(conditionFailed->GetValueAt<int32_t>(2, 0), 100);
    for (int column = 3; column < 6; ++column) {
        EXPECT_TRUE(conditionFailed->Get(column)->IsNull(0));
    }

    op.close();
    delete initializer;
    delete taskInfo;
}

TEST(TemporalRowTimeJoinOperatorTest, ProcessingTimeCleanupClearsMetadataAndEventTimer)
{
    nlohmann::json config = {
        {"leftInputTypes", {"BIGINT", "BIGINT", "INT"}},
        {"rightInputTypes", {"BIGINT", "BIGINT", "INT"}},
        {"leftJoinKey", {0}},
        {"rightJoinKey", {0}},
        {"leftTimeAttributeIndex", 1},
        {"rightTimeAttributeIndex", 1},
        {"joinType", "InnerJoin"},
        {"minRetentionTime", 2},
        {"maxRetentionTime", 60000}};

    OutputTestVectorBatch output;
    TemporalRowTimeJoinOperator<int64_t> op(config, &output);
    auto* env = new omnistream::RuntimeEnvironmentV2();
    auto* taskInfo = new TaskInformationPOD();
    taskInfo->setStateBackend("HashMapStateBackend");
    {
        auto streamConfig = taskInfo->getStreamConfigPOD();
        auto description = streamConfig.getOperatorDescription();
        description.setOperatorId("deadbeefdeadbeefdeadbeefdeadbeef");
        streamConfig.setOperatorDescription(description);
        taskInfo->setStreamConfigPOD(streamConfig);
    }
    env->SetTaskStateManager(std::make_shared<omnistream::TaskStateManager>());
    env->setTaskConfiguration(*taskInfo);
    auto* initializer = new StreamTaskStateInitializerImpl(env);
    auto processingTimeService = std::make_unique<SystemProcessingTimeService>();

    op.setProcessingTimeService(processingTimeService.get());
    op.setup();
    op.initializeState(initializer, new LongSerializer());
    op.open();
    op.processBatch1(new StreamRecord(batch(7, 10, 1)));

    ASSERT_TRUE(op.hasRegisteredEventTimeTimerForTesting());
    ASSERT_TRUE(op.hasEventTimeTimerInQueueForTesting());
    ASSERT_TRUE(op.hasRegisteredCleanupTimerForTesting());
    const int64_t cleanupTime = op.registeredCleanupTimerForTesting();
    ASSERT_GT(cleanupTime, 0);

    TimerHeapInternalTimer<int64_t, int64_t> cleanupTimer(cleanupTime, 7, 0);
    op.onProcessingTime(&cleanupTimer);

    EXPECT_FALSE(op.hasRegisteredEventTimeTimerForTesting());
    EXPECT_FALSE(op.hasEventTimeTimerInQueueForTesting());
    EXPECT_FALSE(op.hasRegisteredCleanupTimerForTesting());
    EXPECT_EQ(op.registeredCleanupTimerForTesting(), 0);

    processingTimeService->shutdownService();
    op.close();
    delete initializer;
    delete taskInfo;
}

TEST(TemporalRowTimeJoinOperatorTest, ProcessingTimeServiceTriggersCleanupWithoutNewInput)
{
    nlohmann::json config = {
        {"leftInputTypes", {"BIGINT", "BIGINT", "INT"}},
        {"rightInputTypes", {"BIGINT", "BIGINT", "INT"}},
        {"leftJoinKey", {0}},
        {"rightJoinKey", {0}},
        {"leftTimeAttributeIndex", 1},
        {"rightTimeAttributeIndex", 1},
        {"joinType", "InnerJoin"},
        {"minRetentionTime", 2},
        {"maxRetentionTime", 20}};

    OutputTestVectorBatch output;
    TemporalRowTimeJoinOperator<int64_t> op(config, &output);
    auto* env = new omnistream::RuntimeEnvironmentV2();
    auto* taskInfo = new TaskInformationPOD();
    taskInfo->setStateBackend("HashMapStateBackend");
    {
        auto streamConfig = taskInfo->getStreamConfigPOD();
        auto description = streamConfig.getOperatorDescription();
        description.setOperatorId("deadbeefdeadbeefdeadbeefdeadbeef");
        streamConfig.setOperatorDescription(description);
        taskInfo->setStreamConfigPOD(streamConfig);
    }
    env->SetTaskStateManager(std::make_shared<omnistream::TaskStateManager>());
    env->setTaskConfiguration(*taskInfo);
    auto* initializer = new StreamTaskStateInitializerImpl(env);
    auto processingTimeService = std::make_unique<NotifyingProcessingTimeService>();

    op.setProcessingTimeService(processingTimeService.get());
    op.setup();
    op.initializeState(initializer, new LongSerializer());
    op.open();
    op.processBatch1(new StreamRecord(batch(7, 10, 1)));

    ASSERT_TRUE(op.hasRegisteredEventTimeTimerForTesting());
    ASSERT_TRUE(op.hasRegisteredCleanupTimerForTesting());
    ASSERT_TRUE(processingTimeService->waitForCallbacks(1, std::chrono::seconds(2)));

    EXPECT_FALSE(op.hasRegisteredEventTimeTimerForTesting());
    EXPECT_FALSE(op.hasEventTimeTimerInQueueForTesting());
    EXPECT_FALSE(op.hasRegisteredCleanupTimerForTesting());
    EXPECT_EQ(op.registeredCleanupTimerForTesting(), 0);

    processingTimeService->shutdown();
    op.close();
    delete initializer;
    delete taskInfo;
}

TEST(TemporalRowTimeJoinOperatorTest, RocksDBSelectsVersionAndCleansExpiredState)
{
    nlohmann::json config = {
        {"leftInputTypes", {"BIGINT", "BIGINT", "INT"}},
        {"rightInputTypes", {"BIGINT", "BIGINT", "INT"}},
        {"leftJoinKey", {0}},
        {"rightJoinKey", {0}},
        {"leftTimeAttributeIndex", 1},
        {"rightTimeAttributeIndex", 1},
        {"joinType", "LeftOuterJoin"}};

    const auto rocksPath =
        std::filesystem::temp_directory_path() /
        ("temporal-rowtime-rocksdb-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    auto* env = new omnistream::RuntimeEnvironmentV2();
    auto* taskInfo = new TaskInformationPOD();
    taskInfo->setStateBackend("EmbeddedRocksDBStateBackend");
    taskInfo->setRocksdbStorePaths({rocksPath.string()});
    auto streamConfig = taskInfo->getStreamConfigPOD();
    auto description = streamConfig.getOperatorDescription();
    description.setOperatorId("deadbeefdeadbeefdeadbeefdeadbeef");
    streamConfig.setOperatorDescription(description);
    taskInfo->setStreamConfigPOD(streamConfig);
    auto jobId = omnistream::JobIDPOD(21, 22);
    auto jobVertexId = omnistream::JobVertexID(23, 24);
    auto attemptId = omnistream::ExecutionAttemptIDPOD::randomId();
    auto* stateStore = new TaskLocalStateStore(jobId, jobVertexId, 0, nullptr);
    auto* responder = new omnistream::NoOpCheckpoingResponder();
    env->SetTaskStateManager(std::make_shared<omnistream::TaskStateManager>(jobId, attemptId, stateStore, responder));
    env->setTaskConfiguration(*taskInfo);
    auto* initializer = new StreamTaskStateInitializerImpl(new EmbeddedRocksDBStateBackend(*taskInfo), env);

    {
        OutputTestVectorBatch output;
        TemporalRowTimeJoinOperator<int64_t> op(config, &output);
        op.setup();
        op.initializeState(initializer, new LongSerializer());
        op.open();

        op.processBatch2(new StreamRecord(batch(7, 2, 20)));
        op.processBatch2(new StreamRecord(batch(7, 5, 50)));
        op.processBatch2(new StreamRecord(batch(7, 5, 55)));
        op.processBatch2(new StreamRecord(batch(7, 9, 90)));
        op.processBatch1(new StreamRecord(batch(7, 1, 1)));
        op.processBatch1(new StreamRecord(batch(7, 7, 7)));
        EXPECT_TRUE(output.getAll().empty());

        op.getInternalTimerService()->advanceWatermark(7);
        ASSERT_EQ(output.getAll().size(), 2);
        EXPECT_TRUE(output.getAll()[0]->Get(5)->IsNull(0));
        EXPECT_EQ(output.getAll()[1]->GetValueAt<int64_t>(4, 0), 5);
        EXPECT_EQ(output.getAll()[1]->GetValueAt<int32_t>(5, 0), 55);

        op.processBatch1(new StreamRecord(batch(7, 10, 10)));
        op.getInternalTimerService()->advanceWatermark(10);
        ASSERT_EQ(output.getAll().size(), 3);
        EXPECT_EQ(output.getAll()[2]->GetValueAt<int64_t>(4, 0), 9);
        EXPECT_EQ(output.getAll()[2]->GetValueAt<int32_t>(5, 0), 90);

        op.close();
    }
    delete initializer;
    delete taskInfo;
}

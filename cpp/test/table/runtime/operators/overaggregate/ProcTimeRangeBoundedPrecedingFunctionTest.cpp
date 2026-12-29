/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * omnistream is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan
 * PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *         http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY
 * KIND, EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 */

// Unit tests for the native OverAggregate v1 RANGE-bounded variant:
// ProcTimeRangeBoundedPrecedingFunction (processing-time
// RANGE BETWEEN <interval> PRECEDING AND CURRENT ROW). The harness mirrors
// ProcTimeRowsBoundedPrecedingFunctionTest with one structural addition:
// the operator is TIMER-DRIVEN, so the harness injects a deterministic
// MockProcessingTimeService (pattern: WindowTableFunctionOperatorTest) and
// fires the processing-time timers manually through the operator's
// InternalTimerServiceImpl (ProcessingTimeCallback::OnProcessingTime),
// exactly like production's background processing-time thread would.
//
// Every trace below pins byte-identical behaviour against the unpruned
// Flink 1.16.3 ProcTimeRangeBoundedPrecedingFunction source:
//   - processElement NEVER emits; the bucket timer (arrival + 1) does,
//   - rows of the same millisecond share ONE aggregate value,
//   - the window covers [t - precedingTimeBoundary, t] (lower bound
//     inclusive: Java retracts only buckets with key < limit),
//   - the cleanup timer purges at max = arrival + 1.5 * boundary + 1 and an
//     earlier (expired) cleanup timer fires harmlessly: no purge, no output.

#include "table/runtime/operators/overaggregate/ProcTimeRangeBoundedPrecedingFunction.h"
#include <nlohmann/json.hpp>
#include <gtest/gtest.h>
#include <algorithm>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>
#include "streaming/runtime/streamrecord/StreamRecord.h"
#include "functions/Collector.h"
#include "streaming/api/operators/StreamOperatorFactory.h"
#include "core/typeutils/LongSerializer.h"
#include "table/data/binary/BinaryRowData.h"
#include "runtime/taskmanager/OmniRuntimeEnvironment.h"
#include "runtime/state/EmbeddedRocksDBStateBackend.h"
#include "core/api/common/TaskInfoImpl.h"
#include "table/typeutils/RowDataSerializer.h"
#include "streaming/api/operators/KeyedProcessOperator.h"
#include "streaming/runtime/tasks/ProcessingTimeService.h"
#include "streaming/runtime/tasks/ProcessingTimeCallback.h"
#include "table/runtime/operators/InternalTimerServiceImpl.h"

using namespace omnistream;
using namespace omnistream::datastream;

namespace {

template <typename T>
class DummyStreamPartitioner : public StreamPartitioner<T> {
public:
    int selectChannel(T* record) override
    {
        (void)record;
        return 0;
    }

    std::unique_ptr<StreamPartitioner<T>> copy() override
    {
        return std::make_unique<DummyStreamPartitioner<T>>(*this);
    }

    bool isPointWise() const override
    {
        return true;
    }

    [[nodiscard]] std::string toString() const override
    {
        return "FORWARD";
    }
};

// Mock output that records every collected VectorBatch so the tests can
// assert on the emitted rows (each onTimer flushes one batch).
class CapturingRecordWriterOutput : public WatermarkGaugeExposingOutput {
public:
    std::vector<omnistream::VectorBatch*> capturedBatches;

    void collect(void* record) override
    {
        // TimestampedCollector::collect wraps each emitted value in a new
        // StreamRecord before handing it downstream; unwrap it here (and
        // take ownership of the wrapper record).
        auto* streamRecord = static_cast<StreamRecord*>(record);
        capturedBatches.push_back(reinterpret_cast<omnistream::VectorBatch*>(streamRecord->getValue()));
        delete streamRecord;
    }
    void close() override
    {
    }
    void emitWatermark(Watermark* watermark) override
    {
        (void)watermark;
    }
    void emitWatermarkStatus(WatermarkStatus* watermarkStatus) override
    {
        (void)watermarkStatus;
    }
};

// Deterministic ProcessingTimeService with a settable current time
// (pattern: WindowTableFunctionOperatorTest's MockProcessingTimeService).
// registerTimer is a no-op: the registered processing-time timers live in
// the operator's InternalTimerServiceImpl and are fired manually by the
// tests through fire(), which drives the same callback the background
// processing-time thread would invoke in production.
class MockProcessingTimeService : public ProcessingTimeService {
public:
    explicit MockProcessingTimeService(int64_t currentTime = 0) : currentTime_(currentTime)
    {
    }

    void setCurrentTime(int64_t currentTime)
    {
        currentTime_ = currentTime;
    }

    int64_t getCurrentProcessingTime() override
    {
        return currentTime_;
    }

    std::shared_ptr<ScheduledFutureTask> registerTimer(int64_t timestamp, ProcessingTimeCallback* target) override
    {
        (void)timestamp;
        (void)target;
        return nullptr;
    }

    std::shared_ptr<ScheduledFutureTask> registerTimer(
        int64_t timestamp, std::shared_ptr<ProcessingTimeCallback> callback) override
    {
        return registerTimer(timestamp, callback.get());
    }

    std::shared_ptr<ScheduledFutureTask> scheduleWithFixedDelay(
        std::shared_ptr<ProcessingTimeCallback> callback, long initialDelay, long period) override
    {
        (void)callback;
        (void)initialDelay;
        (void)period;
        return nullptr;
    }

private:
    int64_t currentTime_;
};

class RangeBoundedOverTestHarness {
public:
    RangeBoundedOverTestHarness(const std::string& description, const std::string& stateBackend, int inputArity)
    {
        json parsedJson = json::parse(description);
        omnistream::OperatorConfig opConfig(
            "org.apache.flink.streaming.api.operators.KeyedProcessOperator",
            "OverAggregate",
            parsedJson["operators"][0]["inputTypes"],
            parsedJson["operators"][0]["outputTypes"],
            parsedJson["operators"][0]["description"]);

        recordWriteOutput = new CapturingRecordWriterOutput();

        StreamOperatorFactory streamOperatorFactory;
        keyedOp = dynamic_cast<KeyedProcessOperator<RowData*, RowData*, RowData*>*>(
            streamOperatorFactory.createOperatorAndCollector(opConfig, recordWriteOutput));
        if (keyedOp == nullptr) {
            throw std::runtime_error(
                "RangeBoundedOverTestHarness: factory did not create a KeyedProcessOperator");
        }

        // The mock clock must be injected BEFORE initializeState: the
        // InternalTimeServiceManager (created there) hands this service to
        // the InternalTimerServiceImpl, whose currentProcessingTime() the
        // operator reads on every element and whose registerTimer the timer
        // registration calls.
        mockClock = new MockProcessingTimeService(0);
        keyedOp->setProcessingTimeService(mockClock);

        auto env2 = new omnistream::RuntimeEnvironmentV2();
        auto taskInfo = new TaskInformationPOD();
        taskInfo->setStateBackend(stateBackend);
        if (stateBackend == "EmbeddedRocksDBStateBackend") {
            static int rocksPathCounter = 0;
            const auto rocksPath = std::filesystem::temp_directory_path() /
                ("over-range-bounded-proctime-rocksdb-" + std::to_string(rocksPathCounter++));
            std::filesystem::remove_all(rocksPath);
            taskInfo->setRocksdbStorePaths({rocksPath.string()});
        }
        {
            auto configPOD = taskInfo->getStreamConfigPOD();
            auto operatorDesc = configPOD.getOperatorDescription();
            operatorDesc.setOperatorId("deadbeefdeadbeefdeadbeefdeadbeef");
            configPOD.setOperatorDescription(operatorDesc);
            taskInfo->setStreamConfigPOD(configPOD);
        }
        TypeSerializer* ser = nullptr;
        StreamTaskStateInitializerImpl* initializer = nullptr;
        if (stateBackend == "EmbeddedRocksDBStateBackend") {
            auto jobId = omnistream::JobIDPOD(1, 2);
            auto jobVertexId = omnistream::JobVertexID(3, 4);
            auto attemptId = omnistream::ExecutionAttemptIDPOD::randomId();
            auto* stateStore = new TaskLocalStateStore(jobId, jobVertexId, 0, nullptr);
            auto* responder = new omnistream::NoOpCheckpoingResponder();
            env2->SetTaskStateManager(
                std::make_shared<omnistream::TaskStateManager>(jobId, attemptId, stateStore, responder));
            env2->setTaskConfiguration(*taskInfo);
            if (taskInfo->getStateBackend() == "EmbeddedRocksDBStateBackend") {
                env2->setRocksDBSharedResources(
                    RocksDBMemoryControllerUtils::allocateRocksDBSharedResources(32 * 1024 * 1024, 0.5, 0.1, false));
            }
            auto* rocksBackend = new EmbeddedRocksDBStateBackend(*taskInfo);
            initializer = new StreamTaskStateInitializerImpl(rocksBackend, env2);
        } else {
            env2->SetTaskStateManager(std::make_shared<omnistream::TaskStateManager>());
            env2->setTaskConfiguration(*taskInfo);
            initializer = new StreamTaskStateInitializerImpl(env2);
        }
        auto* typeInfo = new std::vector<omnistream::RowField>();
        for (int i = 0; i < inputArity; ++i) {
            typeInfo->push_back(omnistream::RowField("col" + std::to_string(i), BasicLogicalType::BIGINT));
        }
        ser = new RowDataSerializer(new omnistream::RowType(false, *typeInfo));

        keyedOp->initializeState(initializer, ser);
        keyedOp->open();

        // The timer wiring must be live for this harness to make sense: the
        // operator's open() wired Context::timerService() through the
        // InternalTimerServiceImpl created by the keyed initializeState
        // chain (AbstractStreamOperator::initializeState assigns
        // timeServiceManager; see the infra smoke test).
        if (keyedOp->getUserTimerService() == nullptr) {
            throw std::runtime_error(
                "RangeBoundedOverTestHarness: KeyedProcessOperator timer service is not wired");
        }
    }

    ~RangeBoundedOverTestHarness()
    {
        for (auto* batch : recordWriteOutput->capturedBatches) {
            delete batch;
        }
        delete recordWriteOutput;
    }

    /** Feeds one row at the harness's current virtual clock time. */
    void feed(const std::vector<int64_t>& cols, RowKind kind = RowKind::INSERT)
    {
        BinaryRowData* input = BinaryRowData::createBinaryRowDataWithMem(static_cast<int>(cols.size()));
        for (size_t i = 0; i < cols.size(); ++i) {
            input->setLong(static_cast<int>(i), cols[i]);
        }
        input->setRowKind(kind);
        StreamRecord* record = new StreamRecord(input);
        keyedOp->setKeyContextElement(record);
        keyedOp->processElement(record);
        delete record;
        delete input;
    }

    /** Advances the virtual clock, then feeds one row. */
    void feedAt(int64_t time, const std::vector<int64_t>& cols, RowKind kind = RowKind::INSERT)
    {
        mockClock->setCurrentTime(time);
        feed(cols, kind);
    }

    /**
     * Advances the virtual clock to @p time and fires every registered
     * processing-time timer with timestamp <= time — the same callback the
     * production processing-time thread would invoke. InternalTimerService
     * ::OnProcessingTime restores each timer's key before dispatching, so
     * the onTimer runs under the right partition.
     */
    void fire(int64_t time)
    {
        mockClock->setCurrentTime(time);
        static_cast<ProcessingTimeCallback*>(keyedOp->getUserTimerService())->OnProcessingTime(time);
    }

    /**
     * Advances the virtual clock, then feeds a whole columnar batch through
     * the PRODUCTION vectorized entry (KeyedProcessOperator::processBatch):
     * rows are not pre-keyed by the harness — the function extracts each
     * row's key itself, keeps the key row alive for the timer registration
     * (timer-key stability) and buffers the row into that key's bucket. The
     * mock clock is frozen, so the whole batch shares one arrival millisecond
     * and lands in one bucket per key. The function takes ownership of the
     * batch (it deletes it before returning).
     */
    void feedBatchAt(int64_t time, const std::vector<std::vector<int64_t>>& rows)
    {
        mockClock->setCurrentTime(time);
        int numRows = static_cast<int>(rows.size());
        auto* batch = new omnistream::VectorBatch(numRows);
        for (int col = 0; col < 2; ++col) {
            auto* vector = new omniruntime::vec::Vector<int64_t>(numRows);
            for (int i = 0; i < numRows; ++i) {
                vector->SetValue(i, rows[i][col]);
            }
            batch->Append(vector);
        }
        for (int i = 0; i < numRows; ++i) {
            batch->setRowKind(i, RowKind::INSERT);
        }
        keyedOp->processBatch(new StreamRecord(batch));
    }

    int batchCount() const
    {
        return static_cast<int>(recordWriteOutput->capturedBatches.size());
    }

    omnistream::VectorBatch* batch(int index)
    {
        return recordWriteOutput->capturedBatches[index];
    }

    int64_t longAt(int batchIndex, int col, int row)
    {
        auto* vector = reinterpret_cast<omniruntime::vec::Vector<int64_t>*>(batch(batchIndex)->Get(col));
        return vector->GetValue(row);
    }

    RowKind rowKindAt(int batchIndex, int row)
    {
        return batch(batchIndex)->getRowKind(row);
    }

    int rowCount(int batchIndex)
    {
        return batch(batchIndex)->GetRowCount();
    }

private:
    CapturingRecordWriterOutput* recordWriteOutput = nullptr;
    KeyedProcessOperator<RowData*, RowData*, RowData*>* keyedOp = nullptr;
    MockProcessingTimeService* mockClock = nullptr;
};

// Single-aggregate RANGE-bounded description over (bidder BIGINT, price
// BIGINT). precedingTimeBoundary is in MILLISECONDS (Java
// precedingTimeBoundary), not a row count.
std::string rangeBoundedOverDescription(
    const std::vector<int>& grouping, long precedingTimeBoundary, const std::string& aggCallJson)
{
    std::string groupingStr = grouping.empty() ? "[]" : "[" + std::to_string(grouping[0]) + "]";
    std::string frame =
        "RANGE BETWEEN " + std::to_string(precedingTimeBoundary) + " MILLISECOND PRECEDING AND CURRENT ROW";
    return R"DELIM({"input_channels":[0],
        "operators":[{"description":{
                    "processFunction":"ProcTimeRangeBoundedPrecedingFunction",
                    "precedingTimeBoundary":)DELIM" + std::to_string(precedingTimeBoundary) +
        R"DELIM(,
                    "aggInfoList":{"accTypes":["BIGINT"],"aggValueTypes":["BIGINT"],
                        "aggregateCalls":[)DELIM" + aggCallJson +
        R"DELIM(],"indexOfCountStar":-1},
                    "grouping":)DELIM" + groupingStr + R"DELIM(,
                    "distinctInfos":[],
                    "inputTypes":["BIGINT","BIGINT"],
                    "originDescription":"[3]:OverAggregate(partitionBy=[bidder], window=[)DELIM" + frame +
        R"DELIM(], select=[bidder, price, agg(...)])",
                    "outputTypes":["BIGINT","BIGINT","BIGINT"]},
                    "id":"org.apache.flink.streaming.api.operators.KeyedProcessOperator",
                    "inputs":[{"kind":"Row","type":[{"isNull":true,"kind":"logical","type":"BIGINT"},{"isNull":true,"kind":"logical","type":"BIGINT"}]}],
                    "name":"OverAggregate[3]",
                    "output":{"kind":"Row","type":[{"kind":"logical","type":"BIGINT"},{"kind":"logical","type":"BIGINT"},{"kind":"logical","type":"BIGINT"}]}}],
        "partition":{"channelNumber":1,"partitionName":"forward"}})DELIM";
}

// Two-aggregate RANGE-bounded description (SUM($1) + COUNT(*)): one window,
// one accumulator row with a slot per call, one output column per call.
std::string rangeBoundedTwoAggOverDescription(
    const std::vector<int>& grouping, long precedingTimeBoundary,
    const std::string& aggCallJson1, const std::string& aggCallJson2)
{
    std::string groupingStr = grouping.empty() ? "[]" : "[" + std::to_string(grouping[0]) + "]";
    std::string frame =
        "RANGE BETWEEN " + std::to_string(precedingTimeBoundary) + " MILLISECOND PRECEDING AND CURRENT ROW";
    return R"DELIM({"input_channels":[0],
        "operators":[{"description":{
                    "processFunction":"ProcTimeRangeBoundedPrecedingFunction",
                    "precedingTimeBoundary":)DELIM" + std::to_string(precedingTimeBoundary) +
        R"DELIM(,
                    "aggInfoList":{"accTypes":["BIGINT","BIGINT"],"aggValueTypes":["BIGINT","BIGINT"],
                        "aggregateCalls":[)DELIM" + aggCallJson1 + "," + aggCallJson2 +
        R"DELIM(],"indexOfCountStar":-1},
                    "grouping":)DELIM" + groupingStr + R"DELIM(,
                    "distinctInfos":[],
                    "inputTypes":["BIGINT","BIGINT"],
                    "originDescription":"[3]:OverAggregate(partitionBy=[bidder], window=[)DELIM" + frame +
        R"DELIM(], select=[bidder, price, sum(...), cnt(...)])",
                    "outputTypes":["BIGINT","BIGINT","BIGINT","BIGINT"]},
                    "id":"org.apache.flink.streaming.api.operators.KeyedProcessOperator",
                    "inputs":[{"kind":"Row","type":[{"isNull":true,"kind":"logical","type":"BIGINT"},{"isNull":true,"kind":"logical","type":"BIGINT"}]}],
                    "name":"OverAggregate[3]",
                    "output":{"kind":"Row","type":[{"kind":"logical","type":"BIGINT"},{"kind":"logical","type":"BIGINT"},{"kind":"logical","type":"BIGINT"},{"kind":"logical","type":"BIGINT"}]}}],
        "partition":{"channelNumber":1,"partitionName":"forward"}})DELIM";
}

// DOUBLE pass-through description over (bidder BIGINT, weight DOUBLE): the
// aggregate stays on the BIGINT column (v1 whitelist), the DOUBLE column only
// rides along in front of the aggregate value.
std::string rangeBoundedDoubleOverDescription(
    const std::vector<int>& grouping, long precedingTimeBoundary, const std::string& aggCallJson)
{
    std::string groupingStr = grouping.empty() ? "[]" : "[" + std::to_string(grouping[0]) + "]";
    std::string frame =
        "RANGE BETWEEN " + std::to_string(precedingTimeBoundary) + " MILLISECOND PRECEDING AND CURRENT ROW";
    return R"DELIM({"input_channels":[0],
        "operators":[{"description":{
                    "processFunction":"ProcTimeRangeBoundedPrecedingFunction",
                    "precedingTimeBoundary":)DELIM" + std::to_string(precedingTimeBoundary) +
        R"DELIM(,
                    "aggInfoList":{"accTypes":["BIGINT"],"aggValueTypes":["BIGINT"],
                        "aggregateCalls":[)DELIM" + aggCallJson +
        R"DELIM(],"indexOfCountStar":-1},
                    "grouping":)DELIM" + groupingStr + R"DELIM(,
                    "distinctInfos":[],
                    "inputTypes":["BIGINT","DOUBLE"],
                    "originDescription":"[3]:OverAggregate(partitionBy=[bidder], window=[)DELIM" + frame +
        R"DELIM(], select=[bidder, weight, agg(...)])",
                    "outputTypes":["BIGINT","DOUBLE","BIGINT"]},
                    "id":"org.apache.flink.streaming.api.operators.KeyedProcessOperator",
                    "inputs":[{"kind":"Row","type":[{"isNull":true,"kind":"logical","type":"BIGINT"},{"isNull":true,"kind":"logical","type":"DOUBLE"}]}],
                    "name":"OverAggregate[3]",
                    "output":{"kind":"Row","type":[{"kind":"logical","type":"BIGINT"},{"kind":"logical","type":"DOUBLE"},{"kind":"logical","type":"BIGINT"}]}}],
        "partition":{"channelNumber":1,"partitionName":"forward"}})DELIM";
}

// Note: custom AGG delimiters — the default R"(...)" would terminate early
// because the JSON payload itself contains the )" sequence ("SUM($1)","...").
// 2026-12-29 SIT OverAggregate_009: MinMax retract is implemented now
// (keyed value->count multiset, the MaxWithRetract/MinWithRetract shape),
// so MAX/MIN construct on numeric arguments (BoundedMaxNumericArgConstructs
// / BoundedMaxVarCharArgThrows pin the guard; the multiset is long-keyed so
// non-numeric arguments stay rejected).
const char* SUM_PRICE = R"AGG({"argIndexes":[1],"name":"SUM($1)","filterArg":-1})AGG";
const char* COUNT_STAR = R"AGG({"argIndexes":[],"name":"COUNT(*)","filterArg":-1})AGG";
const char* SUM_BIDDER = R"AGG({"argIndexes":[0],"name":"SUM($0)","filterArg":-1})AGG";

} // namespace

// The defining trait of the RANGE variant: processElement NEVER emits. The
// row is only buffered; the bucket timer (arrival + 1) drains it one virtual
// millisecond later. A batch appearing before the fire would mean the
// operator bypassed the timer path entirely.
TEST(ProcTimeRangeBoundedPrecedingFunctionTest, SingleBucketEmitsOnlyOnTimer)
{
    RangeBoundedOverTestHarness h(rangeBoundedOverDescription({0}, 1000, SUM_PRICE), "HashMapStateBackend", 2);
    h.feedAt(10000, {7, 10});

    ASSERT_EQ(h.batchCount(), 0); // processElement never emits
    h.fire(10001);

    ASSERT_EQ(h.batchCount(), 1);
    EXPECT_EQ(h.longAt(0, 0, 0), 7);  // bidder passthrough
    EXPECT_EQ(h.longAt(0, 1, 0), 10); // price passthrough
    EXPECT_EQ(h.longAt(0, 2, 0), 10); // SUM over the one-row window
    EXPECT_EQ(h.rowKindAt(0, 0), RowKind::INSERT);
}

// All rows buffered in the same processing-time millisecond are
// simultaneous: they share the same window and are ALL accumulated before
// anything is emitted, so every row of the bucket carries the SAME aggregate
// value (Java: aggValue = function.getValue() computed once).
TEST(ProcTimeRangeBoundedPrecedingFunctionTest, SameMillisecondRowsShareOneAggValue)
{
    RangeBoundedOverTestHarness h(rangeBoundedOverDescription({0}, 1000, SUM_PRICE), "HashMapStateBackend", 2);
    h.feedAt(10000, {7, 10});
    h.feedAt(10000, {7, 20});
    h.feedAt(10000, {7, 30});

    ASSERT_EQ(h.batchCount(), 0);
    h.fire(10001);

    ASSERT_EQ(h.batchCount(), 1);
    ASSERT_EQ(h.rowCount(0), 3);
    const int64_t price[] = {10, 20, 30};
    for (int i = 0; i < 3; ++i) {
        EXPECT_EQ(h.longAt(0, 1, i), price[i]); // each row passes through
        EXPECT_EQ(h.longAt(0, 2, i), 60);      // ...but all share SUM 10+20+30
        EXPECT_EQ(h.longAt(0, 0, i), 7);
    }
}

// The RANGE window slides by TIME, not by row count. With a 1000 ms boundary
// the windows are [9000,10000], [9500,10500], [10100,11100], [11000,12000],
// [12100,13100] - the lower bound is inclusive - so the row populations are
//   {10} -> {10,20} -> {20,30} -> {30,40} -> {50}
// (fire 3 evicts bucket 10000, fire 4 evicts 10500, and fire 5 evicts BOTH
// 11100 and 12000 because 12000 < 12100). The outputs are the running sums
// {10,30,50,70,50}.
TEST(ProcTimeRangeBoundedPrecedingFunctionTest, RangeWindowSlidesByTime)
{
    RangeBoundedOverTestHarness h(rangeBoundedOverDescription({0}, 1000, SUM_PRICE), "HashMapStateBackend", 2);
    h.feedAt(10000, {7, 10});
    h.fire(10001);
    h.feedAt(10500, {7, 20});
    h.fire(10501);
    h.feedAt(11100, {7, 30});
    h.fire(11101);
    h.feedAt(12000, {7, 40});
    h.fire(12001);
    h.feedAt(13100, {7, 50});
    h.fire(13101);

    ASSERT_EQ(h.batchCount(), 5);
    const int64_t expected[] = {10, 30, 50, 70, 50};
    for (int i = 0; i < 5; ++i) {
        EXPECT_EQ(h.longAt(i, 2, 0), expected[i]);
        EXPECT_EQ(h.rowKindAt(i, 0), RowKind::INSERT);
    }
}

// The window's lower bound is INCLUSIVE: Java retracts only buckets with
// elementKey < limit, so a bucket exactly at t - boundary stays in the
// window (fire 2 keeps bucket 10000: 10000 < 10000 is false), and one
// millisecond later it is gone (fire 3: 10000 < 10001 evicts it). Also
// covers feeding a NEW bucket at the very timestamp that just fired.
TEST(ProcTimeRangeBoundedPrecedingFunctionTest, LowerBoundaryIsInclusive)
{
    RangeBoundedOverTestHarness h(rangeBoundedOverDescription({0}, 1000, SUM_PRICE), "HashMapStateBackend", 2);
    h.feedAt(10000, {7, 10});
    h.fire(10001);
    h.feedAt(11000, {7, 20});
    h.fire(11001);
    h.feedAt(11001, {7, 30}); // new bucket exactly at the just-fired timestamp
    h.fire(11002);

    ASSERT_EQ(h.batchCount(), 3);
    const int64_t expected[] = {10, 30, 50};
    for (int i = 0; i < 3; ++i) {
        EXPECT_EQ(h.longAt(i, 2, 0), expected[i]);
    }
}

// The cleanup timer maths (Java registerCleanupTimer):
//   maxCleanupTimestamp = arrival + 1.5 * boundary + 1
// With boundary = 100: arrival 1000 arms cleanup at 1151; arrival 1100
// re-arms it at 1251 (stored 1151 < min 1201). Firing 1251 then walks BOTH
// guards in one call:
//   1. the stale 1151 cleanup timer: stored 1251 > 1151, so NO purge — and
//      its null bucket (1150) makes onTimer return silently: no purge, no
//      output, batchCount unchanged;
//   2. the real 1251 cleanup timer: stored 1251 <= 1251 -> purge the whole
//      key's state. The follow-up row starts from a FRESH accumulator
//      (SUM 5, not 35): if the purge had missed accState the output would be
//      30 + 5 = 35.
TEST(ProcTimeRangeBoundedPrecedingFunctionTest, CleanupPurgesStateAndExpiredCleanupTimerIsHarmless)
{
    RangeBoundedOverTestHarness h(rangeBoundedOverDescription({0}, 100, SUM_PRICE), "HashMapStateBackend", 2);
    h.feedAt(1000, {7, 10});
    h.fire(1001);
    h.feedAt(1100, {7, 20});
    h.fire(1101);

    ASSERT_EQ(h.batchCount(), 2);
    EXPECT_EQ(h.longAt(0, 2, 0), 10);
    EXPECT_EQ(h.longAt(1, 2, 0), 30);

    h.fire(1251); // stale 1151 fires harmlessly, then 1251 purges the key

    ASSERT_EQ(h.batchCount(), 2); // neither guard emitted anything

    h.feedAt(2000, {7, 5});
    h.fire(2001);

    ASSERT_EQ(h.batchCount(), 3);
    EXPECT_EQ(h.longAt(2, 2, 0), 5); // fresh accumulator: the purge worked
}

// Interleaved keys keep independent windows: timers are registered per key
// (the InternalTimerServiceImpl restores each timer's key before
// dispatching), and the states are keyed, so each onTimer drains exactly its
// own bucket. Two keys fed in the same millisecond fire as two separate
// onTimer dispatches -> two batches.
TEST(ProcTimeRangeBoundedPrecedingFunctionTest, TwoKeysIsolation)
{
    RangeBoundedOverTestHarness h(rangeBoundedOverDescription({0}, 1000, SUM_PRICE), "HashMapStateBackend", 2);
    h.feedAt(10000, {1, 10});
    h.feedAt(10000, {2, 5});
    h.fire(10001);

    ASSERT_EQ(h.batchCount(), 2);
    // Both keys drained, one batch each; per-batch (bidder, sum):
    std::vector<std::pair<int64_t, int64_t>> drained;
    for (int i = 0; i < 2; ++i) {
        drained.emplace_back(h.longAt(i, 0, 0), h.longAt(i, 2, 0));
    }
    std::sort(drained.begin(), drained.end());
    EXPECT_EQ(drained[0], (std::make_pair<int64_t, int64_t>(1, 10)));
    EXPECT_EQ(drained[1], (std::make_pair<int64_t, int64_t>(2, 5)));

    h.feedAt(10500, {1, 20});
    h.fire(10501);
    ASSERT_EQ(h.batchCount(), 3);
    EXPECT_EQ(h.longAt(2, 0, 0), 1); // only key 1 had a pending timer
    EXPECT_EQ(h.longAt(2, 2, 0), 30);

    h.feedAt(10500, {2, 7});
    h.fire(10502); // key 2's 10501 timer is still <= 10502, fires now
    ASSERT_EQ(h.batchCount(), 4);
    EXPECT_EQ(h.longAt(3, 0, 0), 2);
    EXPECT_EQ(h.longAt(3, 2, 0), 12);
}

// Two aggregates share one window (SUM($1) + COUNT(*)): the accumulator row
// carries one slot per call and every retract/accumulate round must hit both
// functions. The third fire evicts bucket 10000, so both the sum and the
// count drop the evicted row.
TEST(ProcTimeRangeBoundedPrecedingFunctionTest, TwoAggregatesShareOneWindow)
{
    RangeBoundedOverTestHarness h(
        rangeBoundedTwoAggOverDescription({0}, 1000, SUM_PRICE, COUNT_STAR), "HashMapStateBackend", 2);
    h.feedAt(10000, {7, 10});
    h.fire(10001);
    h.feedAt(10500, {7, 20});
    h.fire(10501);
    h.feedAt(11100, {7, 30});
    h.fire(11101);

    ASSERT_EQ(h.batchCount(), 3);
    const int64_t expectedSum[] = {10, 30, 50};
    const int64_t expectedCount[] = {1, 2, 2};
    for (int i = 0; i < 3; ++i) {
        EXPECT_EQ(h.longAt(i, 2, 0), expectedSum[i]);
        EXPECT_EQ(h.longAt(i, 3, 0), expectedCount[i]);
    }
}

// DOUBLE pass-through column: the buffered row is re-emitted in front of the
// aggregate column and the DOUBLE slot must round-trip through the native
// 8-byte IEEE754 row slot into a DOUBLE-typed output vector (regression
// pair of the RowsBounded code review: setLong on a Vector<double> /
// OMNI_DOUBLE emitted as Vector<int64_t>).
TEST(ProcTimeRangeBoundedPrecedingFunctionTest, DoublePassthroughColumnRoundTrips)
{
    RangeBoundedOverTestHarness h(
        rangeBoundedDoubleOverDescription({0}, 1000, SUM_BIDDER), "HashMapStateBackend", 2);
    const double weight = 3.5;
    int64_t bits = 0;
    std::memcpy(&bits, &weight, sizeof(bits));
    h.feedAt(10000, {7, bits});
    h.fire(10001);

    ASSERT_EQ(h.batchCount(), 1);
    EXPECT_EQ(h.longAt(0, 0, 0), 7);  // bidder passthrough
    EXPECT_EQ(h.longAt(0, 2, 0), 7);  // SUM(bidder)
    auto* weightVec = reinterpret_cast<omniruntime::vec::Vector<double>*>(h.batch(0)->Get(1));
    ASSERT_NE(weightVec, nullptr);
    EXPECT_DOUBLE_EQ(weightVec->GetValue(0), weight);
}

// Same data as RangeWindowSlidesByTime on the RocksDB backend. Fires 3, 4
// and 5 each REMOVE buckets from inputState (fire 5 removes TWO at once),
// so this is the stale-entriesCache regression pin:
// RocksdbMapStateTable::entries() serves a per-key cached snapshot and
// remove()/put() only touch RocksDB — unless the operator clears the cache
// before the scan, fire 4 would still see the bucket removed by fire 3 and
// retract its row a SECOND time, producing 60 instead of 70 (and 20 instead
// of 50 at fire 5, which re-evicts the already-evicted 11100 bucket).
TEST(ProcTimeRangeBoundedPrecedingFunctionTest, DualBackendConsistencyRocksDB)
{
    RangeBoundedOverTestHarness h(
        rangeBoundedOverDescription({0}, 1000, SUM_PRICE), "EmbeddedRocksDBStateBackend", 2);
    h.feedAt(10000, {7, 10});
    h.fire(10001);
    h.feedAt(10500, {7, 20});
    h.fire(10501);
    h.feedAt(11100, {7, 30});
    h.fire(11101);
    h.feedAt(12000, {7, 40});
    h.fire(12001);
    h.feedAt(13100, {7, 50});
    h.fire(13101);

    ASSERT_EQ(h.batchCount(), 5);
    const int64_t expected[] = {10, 30, 50, 70, 50};
    for (int i = 0; i < 5; ++i) {
        EXPECT_EQ(h.longAt(i, 2, 0), expected[i]);
    }
}

// Changelog input rows (-U/-D) buffered in the window are still accumulated
// unconditionally and the output stays INSERT-only: byte-identical contract
// with the Java operator, which does not branch on the input RowKind
// either. All three rows share one millisecond bucket, so they also share
// one aggregate value.
TEST(ProcTimeRangeBoundedPrecedingFunctionTest, RetractInputStillAccumulates)
{
    RangeBoundedOverTestHarness h(rangeBoundedOverDescription({0}, 1000, SUM_PRICE), "HashMapStateBackend", 2);
    h.feedAt(10000, {7, 10}, RowKind::INSERT);
    h.feedAt(10000, {7, 20}, RowKind::UPDATE_BEFORE);
    h.feedAt(10000, {7, 30}, RowKind::DELETE);
    h.fire(10001);

    ASSERT_EQ(h.batchCount(), 1);
    ASSERT_EQ(h.rowCount(0), 3);
    const int64_t price[] = {10, 20, 30};
    for (int i = 0; i < 3; ++i) {
        EXPECT_EQ(h.longAt(0, 1, i), price[i]);
        EXPECT_EQ(h.longAt(0, 2, i), 60);
        EXPECT_EQ(h.rowKindAt(0, i), RowKind::INSERT);
    }
}

// Defense in depth (Java: Preconditions.checkArgument(precedingTimeBoundary
// > 0)): a non-positive boundary must fail construction, not mis-execute.
TEST(ProcTimeRangeBoundedPrecedingFunctionTest, PrecedingTimeBoundaryZeroThrows)
{
    const nlohmann::json full = nlohmann::json::parse(rangeBoundedOverDescription({0}, 0, SUM_PRICE));
    const nlohmann::json config = full["operators"][0]["description"];
    EXPECT_THROW(
        ProcTimeRangeBoundedPrecedingFunction func(0L, config), std::runtime_error);
}

// Defense in depth: a whitelisted-out aggregate must fail construction.
TEST(ProcTimeRangeBoundedPrecedingFunctionTest, UnsupportedAggregateThrows)
{
    const char* avgCall = R"AGG({"argIndexes":[1],"name":"AVG($1)","filterArg":-1})AGG";
    const nlohmann::json full = nlohmann::json::parse(rangeBoundedOverDescription({0}, 1000, avgCall));
    const nlohmann::json config = full["operators"][0]["description"];
    EXPECT_THROW(
        ProcTimeRangeBoundedPrecedingFunction func(0L, config), std::runtime_error);
}

// Defense in depth: a description whose processFunction belongs to another
// class must be rejected even if the factory somehow routed it here.
TEST(ProcTimeRangeBoundedPrecedingFunctionTest, ProcessFunctionMismatchThrows)
{
    const nlohmann::json full = nlohmann::json::parse(rangeBoundedOverDescription({0}, 1000, SUM_PRICE));
    nlohmann::json config = full["operators"][0]["description"];
    config["processFunction"] = "ProcTimeRowsBoundedPrecedingFunction";
    EXPECT_THROW(
        ProcTimeRangeBoundedPrecedingFunction func(0L, config), std::runtime_error);
}

// 2026-11-25 review: the production entry is the VECTORIZED processBatch
// (processElement is the single-row unit-test convenience), yet no test
// drove it. This trace feeds a 4-row multi-key batch through
// KeyedProcessOperator::processBatch: the function extracts each row's key
// itself (groupByKeySelector->getKey per row), hands the timer registration
// a key row it keeps alive (timer-key stability — with the old reused/deleted
// keys this exact shape corrupted the timer heap's dedup set), and buffers
// every row into its key's bucket. All rows share one frozen arrival
// millisecond, so each key gets one bucket: key1 {10,20}, key2 {5,15}.
// The single fire drains both timers; same-timestamp heap order is an
// implementation detail, so the two output batches are matched by key.
// Each key's bucket emits both rows sharing the key's window sum:
// (1,10,30)(1,20,30) and (2,5,20)(2,15,20).
TEST(ProcTimeRangeBoundedPrecedingFunctionTest, ProcessBatchMultiKeyVectorizedEntry)
{
    RangeBoundedOverTestHarness h(rangeBoundedOverDescription({0}, 1000, SUM_PRICE), "HashMapStateBackend", 2);
    h.feedBatchAt(10000, {{1, 10}, {2, 5}, {1, 20}, {2, 15}});
    ASSERT_EQ(h.batchCount(), 0); // processBatch only buffers, the timer emits

    h.fire(10001);
    ASSERT_EQ(h.batchCount(), 2);
    ASSERT_EQ(h.rowCount(0), 2);
    ASSERT_EQ(h.rowCount(1), 2);
    const int key0 = static_cast<int>(h.longAt(0, 0, 0));
    const int key1 = static_cast<int>(h.longAt(1, 0, 0));
    ASSERT_NE(key0, key1);
    const int64_t sum0 = h.longAt(0, 2, 0);
    const int64_t sum1 = h.longAt(1, 2, 0);
    const int64_t price0a = h.longAt(0, 1, 0);
    const int64_t price0b = h.longAt(0, 1, 1);
    const int64_t price1a = h.longAt(1, 1, 0);
    const int64_t price1b = h.longAt(1, 1, 1);
    EXPECT_TRUE(
        (key0 == 1 && sum0 == 30 && price0a == 10 && price0b == 20 && key1 == 2 && sum1 == 20 && price1a == 5 &&
         price1b == 15) ||
        (key0 == 2 && sum0 == 20 && price0a == 5 && price0b == 15 && key1 == 1 && sum1 == 30 && price1a == 10 &&
         price1b == 20));
    // one shared aggValue per bucket: both rows of a batch carry the same sum
    EXPECT_EQ(h.longAt(0, 2, 0), h.longAt(0, 2, 1));
    EXPECT_EQ(h.longAt(1, 2, 0), h.longAt(1, 2, 1));
    EXPECT_EQ(h.rowKindAt(0, 0), RowKind::INSERT);
    EXPECT_EQ(h.rowKindAt(1, 0), RowKind::INSERT);
}

// 2026-12-29 SIT OverAggregate_009: MAX/MIN are supported on the bounded
// frames now (keyed value->count multiset in MinMaxFunction, the Flink
// MaxWithRetract/MinWithRetract shape) - a numeric MAX must construct.
// ProcTimeUnboundedPrecedingFunction keeps MAX/MIN as before: it never
// retracts.
TEST(ProcTimeRangeBoundedPrecedingFunctionTest, BoundedMaxNumericArgConstructs)
{
    const char* maxCall = R"AGG({"argIndexes":[1],"name":"MAX($1)","filterArg":-1})AGG";
    const nlohmann::json full = nlohmann::json::parse(rangeBoundedOverDescription({0}, 1000, maxCall));
    const nlohmann::json config = full["operators"][0]["description"];
    EXPECT_NO_THROW(ProcTimeRangeBoundedPrecedingFunction func(0L, config));
}

// Defense in depth: MAX/MIN are limited to the numeric orderable argument
// types on the bounded frames (the retract multiset is long-keyed) - a
// VARCHAR argument must still fail construction.
TEST(ProcTimeRangeBoundedPrecedingFunctionTest, BoundedMaxVarCharArgThrows)
{
    const nlohmann::json full = nlohmann::json::parse(rangeBoundedOverDescription({0}, 1000, SUM_PRICE));
    nlohmann::json config = full["operators"][0]["description"];
    config["aggInfoList"]["aggregateCalls"] = nlohmann::json::array({nlohmann::json::parse(R"AGG({"argIndexes":[1],"name":"MAX($1)","filterArg":-1})AGG")});
    config["inputTypes"] = nlohmann::json::array({"BIGINT", "VARCHAR(2147483647)"});
    EXPECT_THROW(
        ProcTimeRangeBoundedPrecedingFunction func(0L, config), std::runtime_error);
}

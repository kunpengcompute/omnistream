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

// Unit tests for the native event-time ROWS-bounded OVER window:
// RowTimeRowsBoundedPrecedingFunction (ORDER BY rowtime ROWS BETWEEN n
// PRECEDING AND CURRENT ROW). The harness mirrors
// ProcTimeRowsBoundedPrecedingFunctionTest plus the event-time driver: rows
// are fed with their TIMESTAMP(3) column set and the event time is advanced
// through getUserTimerService()->advanceWatermark(...) (WindowJoinOperatorTest
// style), which fires the event-time timers the function registered.

#include "table/runtime/operators/overaggregate/RowTimeRowsBoundedPrecedingFunction.h"
#include <nlohmann/json.hpp>
#include <gtest/gtest.h>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>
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
// assert on the emitted rows (each fired timer flushes one batch).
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

class RowTimeRowsBoundedOverTestHarness {
public:
    RowTimeRowsBoundedOverTestHarness(const std::string& description, const std::string& stateBackend, int inputArity)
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
                "RowTimeRowsBoundedOverTestHarness: factory did not create a KeyedProcessOperator");
        }

        auto env2 = new omnistream::RuntimeEnvironmentV2();
        auto taskInfo = new TaskInformationPOD();
        taskInfo->setStateBackend(stateBackend);
        if (stateBackend == "EmbeddedRocksDBStateBackend") {
            static int rocksPathCounter = 0;
            const auto rocksPath = std::filesystem::temp_directory_path() /
                ("over-rows-bounded-rowtime-rocksdb-" + std::to_string(rocksPathCounter++));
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
    }

    ~RowTimeRowsBoundedOverTestHarness()
    {
        for (auto* batch : recordWriteOutput->capturedBatches) {
            delete batch;
        }
        delete recordWriteOutput;
    }

    // One input row: (bidder, price, eventTime). The event time rides inside
    // the row's TIMESTAMP(3) column, exactly like the SQL rowtime column.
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

    // Advances the event time: fires every event-time timer whose timestamp
    // is <= the given watermark, in timestamp order (same driver as the
    // production ProcessWatermark path).
    void advanceWatermark(int64_t watermark)
    {
        keyedOp->getUserTimerService()->advanceWatermark(watermark);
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

private:
    CapturingRecordWriterOutput* recordWriteOutput = nullptr;
    KeyedProcessOperator<RowData*, RowData*, RowData*>* keyedOp = nullptr;
};

// Single-aggregate ROWS-bounded event-time description over
// (bidder BIGINT, price BIGINT, ts TIMESTAMP(3)); rowTimeIdx = 2.
std::string rowsBoundedRowTimeOverDescription(
    const std::vector<int>& grouping, int precedingOffset, const std::string& aggCallJson)
{
    std::string groupingStr = grouping.empty() ? "[]" : "[" + std::to_string(grouping[0]) + "]";
    std::string frame = "ROWS BETWEEN " + std::to_string(precedingOffset) + " PRECEDING AND CURRENT ROW";
    return R"DELIM({"input_channels":[0],
        "operators":[{"description":{
                    "processFunction":"RowTimeRowsBoundedPrecedingFunction",
                    "precedingOffset":)DELIM" + std::to_string(precedingOffset) +
        R"DELIM(,
                    "rowTimeIdx":2,
                    "aggInfoList":{"accTypes":["BIGINT"],"aggValueTypes":["BIGINT"],
                        "aggregateCalls":[)DELIM" + aggCallJson +
        R"DELIM(],"indexOfCountStar":-1},
                    "grouping":)DELIM" + groupingStr + R"DELIM(,
                    "distinctInfos":[],
                    "inputTypes":["BIGINT","BIGINT","TIMESTAMP_WITHOUT_TIME_ZONE(3)"],
                    "originDescription":"[3]:OverAggregate(partitionBy=[bidder], orderBy=[ts], window=[)DELIM" + frame +
        R"DELIM(], select=[bidder, price, ts, agg(...)])",
                    "outputTypes":["BIGINT","BIGINT","TIMESTAMP_WITHOUT_TIME_ZONE(3)","BIGINT"]},
                    "id":"org.apache.flink.streaming.api.operators.KeyedProcessOperator",
                    "inputs":[{"kind":"Row","type":[{"isNull":true,"kind":"logical","type":"BIGINT"},{"isNull":true,"kind":"logical","type":"BIGINT"},{"isNull":true,"kind":"logical","type":"TIMESTAMP_WITHOUT_TIME_ZONE(3)"}]}],
                    "name":"OverAggregate[3]",
                    "output":{"kind":"Row","type":[{"kind":"logical","type":"BIGINT"},{"kind":"logical","type":"BIGINT"},{"kind":"logical","type":"TIMESTAMP_WITHOUT_TIME_ZONE(3)"},{"kind":"logical","type":"BIGINT"}]}}],
        "partition":{"channelNumber":1,"partitionName":"forward"}})DELIM";
}

const char* SUM_PRICE = R"AGG({"argIndexes":[1],"name":"SUM($1)","filterArg":-1})AGG";
const char* MAX_PRICE = R"AGG({"argIndexes":[1],"name":"MAX($1)","filterArg":-1})AGG";
const char* MIN_PRICE = R"AGG({"argIndexes":[1],"name":"MIN($1)","filterArg":-1})AGG";
const char* COUNT_STAR = R"AGG({"argIndexes":[],"name":"COUNT(*)","filterArg":-1})AGG";

} // namespace

// The core event-time contract: processElement only buffers, and every row
// of a timestamp is emitted by the timestamp's event-time timer (fired by the
// watermark). N=2 over ts=100..400: fill (10, 30) then slide (50, 70).
TEST(RowTimeRowsBoundedPrecedingFunctionTest, SlidesOnWatermark)
{
    RowTimeRowsBoundedOverTestHarness h(rowsBoundedRowTimeOverDescription({0}, 2, SUM_PRICE), "HashMapStateBackend", 3);
    h.feed({7, 10, 100});
    h.feed({7, 20, 200});
    h.feed({7, 30, 300});
    h.feed({7, 40, 400});
    // Nothing is emitted before the watermark passes the timestamps.
    ASSERT_EQ(h.batchCount(), 0);

    h.advanceWatermark(100);
    ASSERT_EQ(h.batchCount(), 1);
    EXPECT_EQ(h.longAt(0, 3, 0), 10);
    h.advanceWatermark(200);
    ASSERT_EQ(h.batchCount(), 2);
    EXPECT_EQ(h.longAt(1, 3, 0), 30);
    h.advanceWatermark(300);
    ASSERT_EQ(h.batchCount(), 3);
    EXPECT_EQ(h.longAt(2, 3, 0), 50);
    h.advanceWatermark(400);
    ASSERT_EQ(h.batchCount(), 4);
    EXPECT_EQ(h.longAt(3, 3, 0), 70);
    // The output row keeps the input columns in front of the aggregate value.
    EXPECT_EQ(h.longAt(3, 0, 0), 7);
    EXPECT_EQ(h.longAt(3, 1, 0), 40);
    EXPECT_EQ(h.longAt(3, 2, 0), 400);
    EXPECT_EQ(h.rowKindAt(3, 0), RowKind::INSERT);
}

// Rows sharing one timestamp are processed by ONE timer firing, each row
// with its own growing window (ROWS semantics).
TEST(RowTimeRowsBoundedPrecedingFunctionTest, SameTimestampRowsEmittedPerRow)
{
    RowTimeRowsBoundedOverTestHarness h(rowsBoundedRowTimeOverDescription({0}, 4, SUM_PRICE), "HashMapStateBackend", 3);
    h.feed({7, 10, 100});
    h.feed({7, 20, 100});
    h.feed({7, 30, 100});
    h.advanceWatermark(100);

    // One timer(100) fires and emits all three rows in one batch.
    ASSERT_EQ(h.batchCount(), 1);
    auto* batch = h.batch(0);
    EXPECT_EQ(batch->GetRowCount(), 3);
    EXPECT_EQ(h.longAt(0, 3, 0), 10);
    EXPECT_EQ(h.longAt(0, 3, 1), 30);
    EXPECT_EQ(h.longAt(0, 3, 2), 60);
}

// Lateness is judged against the last FIRED timestamp (lastTriggeringTsState),
// not the watermark: a row at or before it cannot join its window anymore.
TEST(RowTimeRowsBoundedPrecedingFunctionTest, LateRowsAgainstLastTriggeringTsDropped)
{
    RowTimeRowsBoundedOverTestHarness h(rowsBoundedRowTimeOverDescription({0}, 2, SUM_PRICE), "HashMapStateBackend", 3);
    h.feed({7, 10, 100});
    h.advanceWatermark(100); // fires ts=100, lastTriggeringTs = 100
    ASSERT_EQ(h.batchCount(), 1);

    h.feed({7, 99, 100}); // equal to the fired timestamp -> late
    h.feed({7, 55, 50});  // before the fired timestamp -> late
    h.advanceWatermark(300); // no new timer -> no output
    ASSERT_EQ(h.batchCount(), 1);

    h.feed({7, 20, 300}); // fresh timestamp -> buffered, timer(300)
    h.advanceWatermark(300);
    ASSERT_EQ(h.batchCount(), 2);
    EXPECT_EQ(h.longAt(1, 3, 0), 30); // 10 + 20 (the late rows never joined)
}

// Out-of-order arrival is tolerated as long as the timestamp has not fired
// yet: the buckets drain in timestamp order when the watermark passes all.
TEST(RowTimeRowsBoundedPrecedingFunctionTest, OutOfOrderArrivalSortedByTimestamp)
{
    RowTimeRowsBoundedOverTestHarness h(rowsBoundedRowTimeOverDescription({0}, 2, SUM_PRICE), "HashMapStateBackend", 3);
    h.feed({7, 30, 300});
    h.feed({7, 10, 100});
    h.feed({7, 20, 200});
    h.advanceWatermark(300); // fires timer(100), timer(200), timer(300) in order

    ASSERT_EQ(h.batchCount(), 3);
    EXPECT_EQ(h.longAt(0, 3, 0), 10); // ts=100: window [10]
    EXPECT_EQ(h.longAt(1, 3, 0), 30); // ts=200: window [10,20]
    EXPECT_EQ(h.longAt(2, 3, 0), 50); // ts=300: retract 10, window [20,30]
}

// A timestamp reached again after a LATER one fired is late (>= would lose
// rows); a timestamp equal to the fired one must also drop (Java:
// triggeringTs > lastTriggeringTs strictly).
TEST(RowTimeRowsBoundedPrecedingFunctionTest, SameTimestampAfterFireIsLate)
{
    RowTimeRowsBoundedOverTestHarness h(rowsBoundedRowTimeOverDescription({0}, 4, SUM_PRICE), "HashMapStateBackend", 3);
    h.feed({7, 10, 100});
    h.feed({7, 20, 200});
    h.advanceWatermark(200); // both fire; lastTriggeringTs = 200
    ASSERT_EQ(h.batchCount(), 2);

    h.feed({7, 35, 200}); // same as the last fired -> dropped
    h.advanceWatermark(400);
    ASSERT_EQ(h.batchCount(), 2); // nothing new
}

// Two partition keys keep independent windows, counters and timers; the
// same timestamp fires once per key with the key restored from the timer.
TEST(RowTimeRowsBoundedPrecedingFunctionTest, TwoKeysIsolationWithTimers)
{
    RowTimeRowsBoundedOverTestHarness h(rowsBoundedRowTimeOverDescription({0}, 2, SUM_PRICE), "HashMapStateBackend", 3);
    h.feed({1, 10, 100});
    h.feed({2, 5, 100});
    h.feed({1, 20, 200});
    h.feed({2, 7, 200});
    h.feed({1, 30, 300});
    h.advanceWatermark(300); // fires every (key, ts) timer

    // Order between the two keys at the same timestamp is unspecified; both
    // must appear exactly once per timestamp with each key's own sums.
    ASSERT_EQ(h.batchCount(), 5);
    std::vector<int64_t> key1, key2;
    for (int i = 0; i < h.batchCount(); ++i) {
        for (int r = 0; r < h.batch(i)->GetRowCount(); ++r) {
            (h.longAt(i, 0, r) == 1 ? key1 : key2).push_back(h.longAt(i, 3, r));
        }
    }
    ASSERT_EQ(key1.size(), 3u);
    ASSERT_EQ(key2.size(), 2u);
    EXPECT_EQ(key1[0], 10);
    EXPECT_EQ(key1[1], 30);
    EXPECT_EQ(key1[2], 50);
    EXPECT_EQ(key2[0], 5);
    EXPECT_EQ(key2[1], 12);
}

// The timer carries a snapshot of the key at registration time: later feeds
// of other keys must not rewrite it (regression for the reused-key-row trap).
TEST(RowTimeRowsBoundedPrecedingFunctionTest, TimerKeySnapshotSurvivesLaterKeys)
{
    RowTimeRowsBoundedOverTestHarness h(rowsBoundedRowTimeOverDescription({0}, 2, SUM_PRICE), "HashMapStateBackend", 3);
    h.feed({1, 10, 100});
    h.feed({2, 5, 200}); // rewrites the operator's reused key row
    h.feed({1, 20, 200});
    h.advanceWatermark(200);

    std::vector<int64_t> key1, key2;
    for (int i = 0; i < h.batchCount(); ++i) {
        for (int r = 0; r < h.batch(i)->GetRowCount(); ++r) {
            (h.longAt(i, 0, r) == 1 ? key1 : key2).push_back(h.longAt(i, 3, r));
        }
    }
    // key 1: ts=100 fires with key 1 restored (sum 10); ts=200 adds 20.
    ASSERT_EQ(key1.size(), 2u);
    EXPECT_EQ(key1[0], 10);
    EXPECT_EQ(key1[1], 30);
    // key 2: its own window only.
    ASSERT_EQ(key2.size(), 1u);
    EXPECT_EQ(key2[0], 5);
}

// COUNT(*) with no argument columns inside the bounded event-time window.
TEST(RowTimeRowsBoundedPrecedingFunctionTest, CountStarBoundedRowTimeWindow)
{
    RowTimeRowsBoundedOverTestHarness h(
        rowsBoundedRowTimeOverDescription({0}, 2, COUNT_STAR), "HashMapStateBackend", 3);
    h.feed({42, 1, 100});
    h.feed({42, 2, 200});
    h.feed({42, 3, 300});
    h.feed({42, 4, 400});
    h.advanceWatermark(400);

    ASSERT_EQ(h.batchCount(), 4);
    const int64_t expected[] = {1, 2, 2, 2};
    for (int i = 0; i < 4; ++i) {
        EXPECT_EQ(h.longAt(i, 3, 0), expected[i]);
    }
}

// Changelog input rows (-U/-D) are still accumulated unconditionally and the
// output stays INSERT-only: byte-identical contract with the Java operator.
TEST(RowTimeRowsBoundedPrecedingFunctionTest, RetractInputStillAccumulates)
{
    RowTimeRowsBoundedOverTestHarness h(rowsBoundedRowTimeOverDescription({0}, 3, SUM_PRICE), "HashMapStateBackend", 3);
    h.feed({7, 10, 100}, RowKind::INSERT);
    h.feed({7, 20, 200}, RowKind::UPDATE_BEFORE);
    h.feed({7, 30, 300}, RowKind::DELETE);
    h.advanceWatermark(300);

    ASSERT_EQ(h.batchCount(), 3);
    const int64_t expected[] = {10, 30, 60};
    for (int i = 0; i < 3; ++i) {
        EXPECT_EQ(h.longAt(i, 3, 0), expected[i]);
        EXPECT_EQ(h.rowKindAt(i, 0), RowKind::INSERT);
    }
}

// Same data as SlidesOnWatermark on the RocksDB backend: the bucket
// iteration / partial-retract write-backs must behave identically. The 5th
// row exercises the partially-retracted smallest bucket tail path.
TEST(RowTimeRowsBoundedPrecedingFunctionTest, DualBackendConsistencyRocksDB)
{
    RowTimeRowsBoundedOverTestHarness h(
        rowsBoundedRowTimeOverDescription({0}, 2, SUM_PRICE), "EmbeddedRocksDBStateBackend", 3);
    h.feed({7, 10, 100});
    h.feed({7, 20, 200});
    h.feed({7, 30, 300});
    h.feed({7, 40, 400});
    h.feed({7, 50, 500});
    h.advanceWatermark(500);

    ASSERT_EQ(h.batchCount(), 5);
    const int64_t expected[] = {10, 30, 50, 70, 90};
    for (int i = 0; i < 5; ++i) {
        EXPECT_EQ(h.longAt(i, 3, 0), expected[i]);
    }
}

// A partially retracted bucket keeps its remaining rows: N=2, three rows at
// ts=100 then one row at ts=200 - the timer(200) retracts only one of the
// three buffered rows and the rest must stay retractable for ts=300.
TEST(RowTimeRowsBoundedPrecedingFunctionTest, PartiallyRetractedBucketKeepsRemainder)
{
    RowTimeRowsBoundedOverTestHarness h(rowsBoundedRowTimeOverDescription({0}, 2, SUM_PRICE), "HashMapStateBackend", 3);
    h.feed({7, 10, 100});
    h.feed({7, 20, 100});
    h.feed({7, 30, 100});
    // timer(100): rows 1-2 fill the window (10, 30); row 3 finds it full and
    // partially retracts ts=100 (row 10) first, so its own window is
    // [20,30] = 50. The bucket keeps the remainder [20,30].
    h.advanceWatermark(100);
    ASSERT_EQ(h.batchCount(), 1);
    EXPECT_EQ(h.batch(0)->GetRowCount(), 3);
    EXPECT_EQ(h.longAt(0, 3, 0), 10);
    EXPECT_EQ(h.longAt(0, 3, 1), 30);
    EXPECT_EQ(h.longAt(0, 3, 2), 50);

    h.feed({7, 40, 200});
    // timer(200): window was [20,30]; retract 20 -> 30+40 = 70.
    h.advanceWatermark(200);
    ASSERT_EQ(h.batchCount(), 2);
    EXPECT_EQ(h.longAt(1, 3, 0), 70);

    h.feed({7, 50, 300});
    // timer(300): retract 30 (the last remainder of ts=100) -> 40+50 = 90.
    h.advanceWatermark(300);
    ASSERT_EQ(h.batchCount(), 3);
    EXPECT_EQ(h.longAt(2, 3, 0), 90);
}

// Defense in depth (Java: Preconditions.checkArgument(precedingOffset > 0)):
// a non-positive precedingOffset must fail construction, not mis-execute.
TEST(RowTimeRowsBoundedPrecedingFunctionTest, PrecedingOffsetZeroThrows)
{
    const nlohmann::json full = nlohmann::json::parse(rowsBoundedRowTimeOverDescription({0}, 0, SUM_PRICE));
    const nlohmann::json config = full["operators"][0]["description"];
    EXPECT_THROW(
        RowTimeRowsBoundedPrecedingFunction func(0L, config), std::runtime_error);
}

// Defense in depth: a description whose processFunction belongs to another
// class must be rejected even if the factory somehow routed it here.
TEST(RowTimeRowsBoundedPrecedingFunctionTest, ProcessFunctionMismatchThrows)
{
    const nlohmann::json full = nlohmann::json::parse(rowsBoundedRowTimeOverDescription({0}, 2, SUM_PRICE));
    nlohmann::json config = full["operators"][0]["description"];
    config["processFunction"] = "RowTimeRangeBoundedPrecedingFunction";
    EXPECT_THROW(
        RowTimeRowsBoundedPrecedingFunction func(0L, config), std::runtime_error);
}

// Defense in depth: the RowTime family is routed by rowTimeIdx - a missing
// or negative index must fail construction.
TEST(RowTimeRowsBoundedPrecedingFunctionTest, MissingRowTimeIdxThrows)
{
    const nlohmann::json full = nlohmann::json::parse(rowsBoundedRowTimeOverDescription({0}, 2, SUM_PRICE));
    nlohmann::json config = full["operators"][0]["description"];
    config.erase("rowTimeIdx");
    EXPECT_THROW(
        RowTimeRowsBoundedPrecedingFunction func(0L, config), std::runtime_error);
}

// 2026-12-29 SIT OverAggregate_009: MAX/MIN are supported on the bounded
// window now - MinMaxFunction keeps a keyed value->count multiset (the Flink
// MaxWithRetract/MinWithRetract MapView shape) so retract() recomputes the
// extreme after eviction. N=2 over 5,1,3,2: row 3's eviction of the current
// max (5, its only copy) must rescan the multiset and recover 3 before the
// new row is accumulated.
TEST(RowTimeRowsBoundedPrecedingFunctionTest, BoundedMaxRecoversAfterEviction)
{
    RowTimeRowsBoundedOverTestHarness h(rowsBoundedRowTimeOverDescription({0}, 2, MAX_PRICE), "HashMapStateBackend", 3);
    h.feed({7, 5, 100});
    h.feed({7, 1, 200});
    h.feed({7, 3, 300});
    h.feed({7, 2, 400});
    h.advanceWatermark(400);

    ASSERT_EQ(h.batchCount(), 4);
    const int64_t expected[] = {5, 5, 3, 3};
    for (int i = 0; i < 4; ++i) {
        EXPECT_EQ(h.longAt(i, 3, 0), expected[i]);
    }
}

// The multiset keeps a per-value COUNT: evicting one instance of the current
// max must NOT trigger the rescan while another copy is still inside the
// window (row 3), and only the eviction of the LAST copy (row 4) rescans.
TEST(RowTimeRowsBoundedPrecedingFunctionTest, BoundedMaxDuplicateKeepsExtreme)
{
    RowTimeRowsBoundedOverTestHarness h(rowsBoundedRowTimeOverDescription({0}, 2, MAX_PRICE), "HashMapStateBackend", 3);
    h.feed({7, 5, 100});
    h.feed({7, 5, 200});
    h.feed({7, 3, 300});
    h.feed({7, 1, 400});
    h.advanceWatermark(400);

    ASSERT_EQ(h.batchCount(), 4);
    const int64_t expected[] = {5, 5, 5, 3};
    for (int i = 0; i < 4; ++i) {
        EXPECT_EQ(h.longAt(i, 3, 0), expected[i]);
    }
}

// MIN is the symmetric operator of MAX: evicting the current min re-scans
// for the new smallest value.
TEST(RowTimeRowsBoundedPrecedingFunctionTest, BoundedMinSlides)
{
    RowTimeRowsBoundedOverTestHarness h(rowsBoundedRowTimeOverDescription({0}, 2, MIN_PRICE), "HashMapStateBackend", 3);
    h.feed({7, 7, 100});
    h.feed({7, 9, 200});
    h.feed({7, 2, 300});
    h.feed({7, 5, 400});
    h.advanceWatermark(400);

    ASSERT_EQ(h.batchCount(), 4);
    const int64_t expected[] = {7, 7, 2, 2};
    for (int i = 0; i < 4; ++i) {
        EXPECT_EQ(h.longAt(i, 3, 0), expected[i]);
    }
}

// Same eviction-recovery data as BoundedMaxRecoversAfterEviction on the
// RocksDB backend: the multiset put/get/remove and the post-eviction rescan
// (entries cache cleared first) must behave identically.
TEST(RowTimeRowsBoundedPrecedingFunctionTest, BoundedMaxRecoversAfterEvictionRocksDB)
{
    RowTimeRowsBoundedOverTestHarness h(
        rowsBoundedRowTimeOverDescription({0}, 2, MAX_PRICE), "EmbeddedRocksDBStateBackend", 3);
    h.feed({7, 5, 100});
    h.feed({7, 1, 200});
    h.feed({7, 3, 300});
    h.feed({7, 2, 400});
    h.advanceWatermark(400);

    ASSERT_EQ(h.batchCount(), 4);
    const int64_t expected[] = {5, 5, 3, 3};
    for (int i = 0; i < 4; ++i) {
        EXPECT_EQ(h.longAt(i, 3, 0), expected[i]);
    }
}

// Defense in depth: MAX/MIN are limited to the numeric orderable argument
// types on the bounded frames (the retract multiset is long-keyed) - a
// VARCHAR argument must still fail construction.
TEST(RowTimeRowsBoundedPrecedingFunctionTest, BoundedMaxMinVarCharArgThrows)
{
    const nlohmann::json full = nlohmann::json::parse(rowsBoundedRowTimeOverDescription({0}, 2, MAX_PRICE));
    nlohmann::json config = full["operators"][0]["description"];
    config["inputTypes"] = nlohmann::json::array({"BIGINT", "VARCHAR(2147483647)", "TIMESTAMP_WITHOUT_TIME_ZONE(3)"});
    EXPECT_THROW(
        RowTimeRowsBoundedPrecedingFunction func(0L, config), std::runtime_error);
}

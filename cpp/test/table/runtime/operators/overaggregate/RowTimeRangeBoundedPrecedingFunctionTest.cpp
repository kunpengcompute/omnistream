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

// Unit tests for the native event-time RANGE-bounded OVER window:
// RowTimeRangeBoundedPrecedingFunction (ORDER BY rowtime RANGE BETWEEN
// INTERVAL n PRECEDING AND CURRENT ROW). The frame boundary is a millisecond
// width (precedingTimeBoundary); a buffered timestamp slides out of the
// window when its distance to the fired timestamp exceeds the boundary. All
// rows of one timestamp share a single aggregate value (RANGE semantics) and
// the safe-cleanup timer (ts + 1.5 x boundary + 1, event-time domain,
// discriminated by the cleanupTsState value) clears every state once the
// event time reaches it.

#include "table/runtime/operators/overaggregate/RowTimeRangeBoundedPrecedingFunction.h"
#include <nlohmann/json.hpp>
#include <gtest/gtest.h>
#include <cstdint>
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

class CapturingRecordWriterOutput : public WatermarkGaugeExposingOutput {
public:
    std::vector<omnistream::VectorBatch*> capturedBatches;

    void collect(void* record) override
    {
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

class RowTimeRangeBoundedOverTestHarness {
public:
    RowTimeRangeBoundedOverTestHarness(
        const std::string& description, const std::string& stateBackend, int inputArity)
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
                "RowTimeRangeBoundedOverTestHarness: factory did not create a KeyedProcessOperator");
        }

        auto env2 = new omnistream::RuntimeEnvironmentV2();
        auto taskInfo = new TaskInformationPOD();
        taskInfo->setStateBackend(stateBackend);
        if (stateBackend == "EmbeddedRocksDBStateBackend") {
            static int rocksPathCounter = 0;
            const auto rocksPath = std::filesystem::temp_directory_path() /
                ("over-range-bounded-rowtime-rocksdb-" + std::to_string(rocksPathCounter++));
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

    ~RowTimeRangeBoundedOverTestHarness()
    {
        for (auto* batch : recordWriteOutput->capturedBatches) {
            delete batch;
        }
        delete recordWriteOutput;
    }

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

// Single-aggregate RANGE-bounded event-time description over
// (bidder BIGINT, price BIGINT, ts TIMESTAMP(3)); rowTimeIdx = 2 and the
// frame width is given in milliseconds.
std::string rangeBoundedRowTimeOverDescription(
    const std::vector<int>& grouping, long precedingTimeBoundary, const std::string& aggCallJson)
{
    std::string groupingStr = grouping.empty() ? "[]" : "[" + std::to_string(grouping[0]) + "]";
    std::string frame = "RANGE BETWEEN INTERVAL '" + std::to_string(precedingTimeBoundary) +
                        "' MILLISECOND PRECEDING AND CURRENT ROW";
    return R"DELIM({"input_channels":[0],
        "operators":[{"description":{
                    "processFunction":"RowTimeRangeBoundedPrecedingFunction",
                    "precedingTimeBoundary":)DELIM" + std::to_string(precedingTimeBoundary) +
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

} // namespace

// The core RANGE contract: a buffered timestamp slides out when its distance
// to the fired timestamp EXCEEDS the boundary (offset > precedingTimeBoundary,
// strictly), and rows of one timestamp share one aggregate value. Boundary
// 1000ms over ts=1000..3000 (deltas 500/1000/2000/1500):
//   ts=1000 -> [10]                     = 10
//   ts=1500 -> [10,20]                  = 30
//   ts=2000 -> [10,20,30] (1000 == boundary, kept) = 60
//   ts=3000 -> retract 1000 (2000>1000) and 1500 (1500>1000) -> [30,40] = 70
TEST(RowTimeRangeBoundedPrecedingFunctionTest, SlidesByTimeBoundary)
{
    RowTimeRangeBoundedOverTestHarness h(
        rangeBoundedRowTimeOverDescription({0}, 1000, SUM_PRICE), "HashMapStateBackend", 3);
    h.feed({7, 10, 1000});
    h.feed({7, 20, 1500});
    h.feed({7, 30, 2000});
    h.feed({7, 40, 3000});
    ASSERT_EQ(h.batchCount(), 0);

    h.advanceWatermark(1000);
    ASSERT_EQ(h.batchCount(), 1);
    EXPECT_EQ(h.longAt(0, 3, 0), 10);
    h.advanceWatermark(1500);
    ASSERT_EQ(h.batchCount(), 2);
    EXPECT_EQ(h.longAt(1, 3, 0), 30);
    h.advanceWatermark(2000);
    ASSERT_EQ(h.batchCount(), 3);
    EXPECT_EQ(h.longAt(2, 3, 0), 60);
    h.advanceWatermark(3000);
    ASSERT_EQ(h.batchCount(), 4);
    EXPECT_EQ(h.longAt(3, 3, 0), 70);
    EXPECT_EQ(h.longAt(3, 0, 0), 7);
    EXPECT_EQ(h.longAt(3, 1, 0), 40);
    EXPECT_EQ(h.longAt(3, 2, 0), 3000);
    EXPECT_EQ(h.rowKindAt(3, 0), RowKind::INSERT);
}

// Rows sharing one timestamp are peers in the RANGE sense: ONE aggregate
// value covers them all (contrast with the ROWS variant's per-row values).
TEST(RowTimeRangeBoundedPrecedingFunctionTest, SameTimestampRowsShareValue)
{
    RowTimeRangeBoundedOverTestHarness h(
        rangeBoundedRowTimeOverDescription({0}, 1000, SUM_PRICE), "HashMapStateBackend", 3);
    h.feed({7, 10, 1000});
    h.feed({7, 20, 1000});
    h.feed({7, 30, 1000});
    h.advanceWatermark(1000);

    ASSERT_EQ(h.batchCount(), 1);
    auto* batch = h.batch(0);
    EXPECT_EQ(batch->GetRowCount(), 3);
    EXPECT_EQ(h.longAt(0, 3, 0), 60);
    EXPECT_EQ(h.longAt(0, 3, 1), 60);
    EXPECT_EQ(h.longAt(0, 3, 2), 60);
}

// Lateness against the last fired timestamp: equal-to or before it drops.
TEST(RowTimeRangeBoundedPrecedingFunctionTest, LateRowsAgainstLastTriggeringTsDropped)
{
    RowTimeRangeBoundedOverTestHarness h(
        rangeBoundedRowTimeOverDescription({0}, 1000, SUM_PRICE), "HashMapStateBackend", 3);
    h.feed({7, 10, 1000});
    h.advanceWatermark(1000); // fires ts=1000
    ASSERT_EQ(h.batchCount(), 1);

    h.feed({7, 99, 1000}); // same timestamp as fired -> late
    h.feed({7, 55, 500});  // before the fired timestamp -> late
    h.advanceWatermark(3000); // cleanup timer (1000+1500+1=2501 <= 3000) also fires
    ASSERT_EQ(h.batchCount(), 1);

    // After the cleanup cleared every state the key starts fresh.
    h.feed({7, 20, 4000});
    h.advanceWatermark(4000);
    ASSERT_EQ(h.batchCount(), 2);
    EXPECT_EQ(h.longAt(1, 3, 0), 20);
}

// The event-time safe-cleanup timer (ts + 1.5 x boundary + 1) clears all
// state of the key when the event time reaches it; the next row restarts
// from scratch (accumulator AND lastTriggeringTs are cleared).
TEST(RowTimeRangeBoundedPrecedingFunctionTest, CleanupTimerClearsState)
{
    RowTimeRangeBoundedOverTestHarness h(
        rangeBoundedRowTimeOverDescription({0}, 1000, SUM_PRICE), "HashMapStateBackend", 3);
    h.feed({7, 10, 1000});
    h.feed({7, 20, 1500});
    h.advanceWatermark(1500); // fires 1000 and 1500
    ASSERT_EQ(h.batchCount(), 2);
    EXPECT_EQ(h.longAt(1, 3, 0), 30);

    // cleanup for ts=1500: 1500 + 1500 + 1 = 3001.
    h.advanceWatermark(3001); // the cleanup firing clears all state
    h.feed({7, 5, 3200});
    h.advanceWatermark(3200);
    // Fresh accumulator: 5 alone (NOT 30+5 - the cleanup reset it).
    ASSERT_EQ(h.batchCount(), 3);
    EXPECT_EQ(h.longAt(2, 3, 0), 5);
}

// Out-of-order arrival before the timestamps fire is tolerated; buckets
// drain in timestamp order when the watermark passes them.
TEST(RowTimeRangeBoundedPrecedingFunctionTest, OutOfOrderArrivalSortedByTimestamp)
{
    RowTimeRangeBoundedOverTestHarness h(
        rangeBoundedRowTimeOverDescription({0}, 2000, SUM_PRICE), "HashMapStateBackend", 3);
    h.feed({7, 30, 3000});
    h.feed({7, 10, 1000});
    h.feed({7, 20, 2000});
    h.advanceWatermark(3000);

    ASSERT_EQ(h.batchCount(), 3);
    EXPECT_EQ(h.longAt(0, 3, 0), 10);   // ts=1000: [10]
    EXPECT_EQ(h.longAt(1, 3, 0), 30);   // ts=2000: [10,20]
    EXPECT_EQ(h.longAt(2, 3, 0), 60);   // ts=3000: [10,20,30]
}

// Two partition keys keep independent windows and timers.
TEST(RowTimeRangeBoundedPrecedingFunctionTest, TwoKeysIsolationWithTimers)
{
    RowTimeRangeBoundedOverTestHarness h(
        rangeBoundedRowTimeOverDescription({0}, 1000, SUM_PRICE), "HashMapStateBackend", 3);
    h.feed({1, 10, 1000});
    h.feed({2, 5, 1000});
    h.feed({1, 20, 2000});
    h.advanceWatermark(2000);

    std::vector<int64_t> key1, key2;
    for (int i = 0; i < h.batchCount(); ++i) {
        for (int r = 0; r < h.batch(i)->GetRowCount(); ++r) {
            (h.longAt(i, 0, r) == 1 ? key1 : key2).push_back(h.longAt(i, 3, r));
        }
    }
    ASSERT_EQ(key1.size(), 2u);
    ASSERT_EQ(key2.size(), 1u);
    EXPECT_EQ(key1[0], 10);
    EXPECT_EQ(key1[1], 30); // 1500-1000=500 <= 1000: ts=1000 stays in window
    EXPECT_EQ(key2[0], 5);
}

// Same data as SlidesByTimeBoundary on the RocksDB backend.
TEST(RowTimeRangeBoundedPrecedingFunctionTest, DualBackendConsistencyRocksDB)
{
    RowTimeRangeBoundedOverTestHarness h(
        rangeBoundedRowTimeOverDescription({0}, 1000, SUM_PRICE), "EmbeddedRocksDBStateBackend", 3);
    h.feed({7, 10, 1000});
    h.feed({7, 20, 1500});
    h.feed({7, 30, 2000});
    h.feed({7, 40, 3000});
    h.advanceWatermark(3000);

    ASSERT_EQ(h.batchCount(), 4);
    const int64_t expected[] = {10, 30, 60, 70};
    for (int i = 0; i < 4; ++i) {
        EXPECT_EQ(h.longAt(i, 3, 0), expected[i]);
    }
}

// Defense in depth: a non-positive frame width must fail construction.
TEST(RowTimeRangeBoundedPrecedingFunctionTest, PrecedingTimeBoundaryZeroThrows)
{
    const nlohmann::json full = nlohmann::json::parse(rangeBoundedRowTimeOverDescription({0}, 0, SUM_PRICE));
    const nlohmann::json config = full["operators"][0]["description"];
    EXPECT_THROW(
        RowTimeRangeBoundedPrecedingFunction func(0L, config), std::runtime_error);
}

// Defense in depth: a description whose processFunction belongs to another
// class must be rejected.
TEST(RowTimeRangeBoundedPrecedingFunctionTest, ProcessFunctionMismatchThrows)
{
    const nlohmann::json full = nlohmann::json::parse(rangeBoundedRowTimeOverDescription({0}, 1000, SUM_PRICE));
    nlohmann::json config = full["operators"][0]["description"];
    config["processFunction"] = "RowTimeRowsBoundedPrecedingFunction";
    EXPECT_THROW(
        RowTimeRangeBoundedPrecedingFunction func(0L, config), std::runtime_error);
}

// Defense in depth: a missing rowTimeIdx must fail construction.
TEST(RowTimeRangeBoundedPrecedingFunctionTest, MissingRowTimeIdxThrows)
{
    const nlohmann::json full = nlohmann::json::parse(rangeBoundedRowTimeOverDescription({0}, 1000, SUM_PRICE));
    nlohmann::json config = full["operators"][0]["description"];
    config.erase("rowTimeIdx");
    EXPECT_THROW(
        RowTimeRangeBoundedPrecedingFunction func(0L, config), std::runtime_error);
}

// 2026-12-29 SIT OverAggregate_009: MAX/MIN are supported on the bounded
// frames now - MinMaxFunction keeps a keyed value->count multiset so the
// retract of an evicted bucket can rescan for the new extreme. Boundary
// 1000ms over 5@1000, 1@1500, 3@2500: the timer(2500) drains the 1000
// bucket, retracting the current max (its only copy) - the rescan must
// recover before row 3 is accumulated.
TEST(RowTimeRangeBoundedPrecedingFunctionTest, BoundedMaxRecoversAfterBucketEviction)
{
    const char* maxCall = R"AGG({"argIndexes":[1],"name":"MAX($1)","filterArg":-1})AGG";
    RowTimeRangeBoundedOverTestHarness h(
        rangeBoundedRowTimeOverDescription({0}, 1000, maxCall), "HashMapStateBackend", 3);
    h.feed({7, 5, 1000});
    h.feed({7, 1, 1500});
    h.feed({7, 3, 2500});
    h.advanceWatermark(2500);

    ASSERT_EQ(h.batchCount(), 3);
    EXPECT_EQ(h.longAt(0, 3, 0), 5);
    EXPECT_EQ(h.longAt(1, 3, 0), 5);
    EXPECT_EQ(h.longAt(2, 3, 0), 3);
}

// Defense in depth: MAX/MIN are limited to the numeric orderable argument
// types on the bounded frames (the retract multiset is long-keyed) - a
// VARCHAR argument must still fail construction.
TEST(RowTimeRangeBoundedPrecedingFunctionTest, BoundedMaxVarCharArgThrows)
{
    const nlohmann::json full = nlohmann::json::parse(rangeBoundedRowTimeOverDescription({0}, 1000, SUM_PRICE));
    nlohmann::json config = full["operators"][0]["description"];
    config["aggInfoList"]["aggregateCalls"] = nlohmann::json::array({nlohmann::json::parse(R"AGG({"argIndexes":[1],"name":"MAX($1)","filterArg":-1})AGG")});
    config["inputTypes"] = nlohmann::json::array({"BIGINT", "VARCHAR(2147483647)", "TIMESTAMP_WITHOUT_TIME_ZONE(3)"});
    EXPECT_THROW(
        RowTimeRangeBoundedPrecedingFunction func(0L, config), std::runtime_error);
}

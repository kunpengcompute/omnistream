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

// Unit tests for the native event-time ROWS UNBOUNDED PRECEDING OVER window:
// RowTimeRowsUnboundedPrecedingFunction (ORDER BY rowtime ROWS BETWEEN
// UNBOUNDED PRECEDING AND CURRENT ROW). Rows are buffered until the
// watermark passes them, then drained in timestamp order (the sorted
// timestamp list); lateness is judged against the CURRENT watermark (unlike
// the bounded variants, which use the last fired timestamp). Rows of one
// timestamp are each emitted with their own growing prefix aggregate.

#include "table/runtime/operators/overaggregate/RowTimeRowsUnboundedPrecedingFunction.h"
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

class RowTimeRowsUnboundedOverTestHarness {
public:
    RowTimeRowsUnboundedOverTestHarness(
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
                "RowTimeRowsUnboundedOverTestHarness: factory did not create a KeyedProcessOperator");
        }

        auto env2 = new omnistream::RuntimeEnvironmentV2();
        auto taskInfo = new TaskInformationPOD();
        taskInfo->setStateBackend(stateBackend);
        if (stateBackend == "EmbeddedRocksDBStateBackend") {
            static int rocksPathCounter = 0;
            const auto rocksPath = std::filesystem::temp_directory_path() /
                ("over-rows-unbounded-rowtime-rocksdb-" + std::to_string(rocksPathCounter++));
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

    ~RowTimeRowsUnboundedOverTestHarness()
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

// Single-aggregate ROWS UNBOUNDED event-time description over
// (bidder BIGINT, price BIGINT, ts TIMESTAMP(3)); rowTimeIdx = 2.
std::string rowsUnboundedRowTimeOverDescription(
    const std::vector<int>& grouping, const std::string& aggCallJson)
{
    std::string groupingStr = grouping.empty() ? "[]" : "[" + std::to_string(grouping[0]) + "]";
    return R"DELIM({"input_channels":[0],
        "operators":[{"description":{
                    "processFunction":"RowTimeRowsUnboundedPrecedingFunction",
                    "rowTimeIdx":2,
                    "aggInfoList":{"accTypes":["BIGINT"],"aggValueTypes":["BIGINT"],
                        "aggregateCalls":[)DELIM" + aggCallJson +
        R"DELIM(],"indexOfCountStar":-1},
                    "grouping":)DELIM" + groupingStr + R"DELIM(,
                    "distinctInfos":[],
                    "inputTypes":["BIGINT","BIGINT","TIMESTAMP_WITHOUT_TIME_ZONE(3)"],
                    "originDescription":"[3]:OverAggregate(partitionBy=[bidder], orderBy=[ts], window=[ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW], select=[bidder, price, ts, agg(...)])",
                    "outputTypes":["BIGINT","BIGINT","TIMESTAMP_WITHOUT_TIME_ZONE(3)","BIGINT"]},
                    "id":"org.apache.flink.streaming.api.operators.KeyedProcessOperator",
                    "inputs":[{"kind":"Row","type":[{"isNull":true,"kind":"logical","type":"BIGINT"},{"isNull":true,"kind":"logical","type":"BIGINT"},{"isNull":true,"kind":"logical","type":"TIMESTAMP_WITHOUT_TIME_ZONE(3)"}]}],
                    "name":"OverAggregate[3]",
                    "output":{"kind":"Row","type":[{"kind":"logical","type":"BIGINT"},{"kind":"logical","type":"BIGINT"},{"kind":"logical","type":"TIMESTAMP_WITHOUT_TIME_ZONE(3)"},{"kind":"logical","type":"BIGINT"}]}}],
        "partition":{"channelNumber":1,"partitionName":"forward"}})DELIM";
}

const char* SUM_PRICE = R"AGG({"argIndexes":[1],"name":"SUM($1)","filterArg":-1})AGG";

} // namespace

// The core unbounded contract: rows are buffered until the watermark passes
// them; the single watermark+1 timer drains every due timestamp in one
// firing. Prefix sums: 10, 30, 60.
TEST(RowTimeRowsUnboundedPrecedingFunctionTest, WatermarkDrainsInTimestampOrder)
{
    RowTimeRowsUnboundedOverTestHarness h(
        rowsUnboundedRowTimeOverDescription({0}, SUM_PRICE), "HashMapStateBackend", 3);
    h.feed({7, 10, 100});
    h.feed({7, 20, 200});
    h.feed({7, 30, 300});
    ASSERT_EQ(h.batchCount(), 0);

    h.advanceWatermark(300);
    // One timer firing drained all three timestamps; one batch, three rows.
    ASSERT_EQ(h.batchCount(), 1);
    auto* batch = h.batch(0);
    EXPECT_EQ(batch->GetRowCount(), 3);
    EXPECT_EQ(h.longAt(0, 3, 0), 10);
    EXPECT_EQ(h.longAt(0, 3, 1), 30);
    EXPECT_EQ(h.longAt(0, 3, 2), 60);
    EXPECT_EQ(h.longAt(0, 0, 0), 7);
    EXPECT_EQ(h.longAt(0, 1, 2), 30);
    EXPECT_EQ(h.longAt(0, 2, 2), 300);
    EXPECT_EQ(h.rowKindAt(0, 2), RowKind::INSERT);
}

// ROWS semantics inside one timestamp: every row is its own window endpoint,
// so same-timestamp rows see growing values (10, 30) - contrast with the
// RANGE variant where they share one value.
TEST(RowTimeRowsUnboundedPrecedingFunctionTest, SameTimestampRowsSeeGrowingValues)
{
    RowTimeRowsUnboundedOverTestHarness h(
        rowsUnboundedRowTimeOverDescription({0}, SUM_PRICE), "HashMapStateBackend", 3);
    h.feed({7, 10, 100});
    h.feed({7, 20, 100});
    h.advanceWatermark(100);

    ASSERT_EQ(h.batchCount(), 1);
    EXPECT_EQ(h.batch(0)->GetRowCount(), 2);
    EXPECT_EQ(h.longAt(0, 3, 0), 10);
    EXPECT_EQ(h.longAt(0, 3, 1), 30);
}

// Unbounded lateness is judged against the CURRENT watermark: a row at or
// before it is late and dropped (unlike the bounded variants, which compare
// against the last fired timestamp).
TEST(RowTimeRowsUnboundedPrecedingFunctionTest, LateRowsAgainstWatermarkDropped)
{
    RowTimeRowsUnboundedOverTestHarness h(
        rowsUnboundedRowTimeOverDescription({0}, SUM_PRICE), "HashMapStateBackend", 3);
    h.feed({7, 10, 100});
    h.advanceWatermark(100); // drains ts=100
    ASSERT_EQ(h.batchCount(), 1);

    h.feed({7, 99, 100}); // equal to the watermark -> late
    h.feed({7, 55, 50});  // before the watermark -> late
    h.feed({7, 20, 200}); // fresh
    h.advanceWatermark(200);

    ASSERT_EQ(h.batchCount(), 2);
    EXPECT_EQ(h.batch(1)->GetRowCount(), 1);
    EXPECT_EQ(h.longAt(1, 3, 0), 30); // 10 + 20 (late rows never joined)
}

// Out-of-order arrival is sorted by timestamp on the drain (the
// sortedTimestamps list): feed 300, 100, 200 -> emit 10, 30, 60.
TEST(RowTimeRowsUnboundedPrecedingFunctionTest, OutOfOrderArrivalSorted)
{
    RowTimeRowsUnboundedOverTestHarness h(
        rowsUnboundedRowTimeOverDescription({0}, SUM_PRICE), "HashMapStateBackend", 3);
    h.feed({7, 30, 300});
    h.feed({7, 10, 100});
    h.feed({7, 20, 200});
    h.advanceWatermark(300);

    ASSERT_EQ(h.batchCount(), 1);
    EXPECT_EQ(h.batch(0)->GetRowCount(), 3);
    EXPECT_EQ(h.longAt(0, 3, 0), 10);
    EXPECT_EQ(h.longAt(0, 3, 1), 30);
    EXPECT_EQ(h.longAt(0, 3, 2), 60);
}

// A buffered timestamp ahead of the watermark re-arms the watermark+1 timer:
// advancing past 100 first (with 500 still buffered) must leave ts=500 for
// the next firing.
TEST(RowTimeRowsUnboundedPrecedingFunctionTest, EarlyRecordRearmsTimer)
{
    RowTimeRowsUnboundedOverTestHarness h(
        rowsUnboundedRowTimeOverDescription({0}, SUM_PRICE), "HashMapStateBackend", 3);
    h.feed({7, 10, 100});
    h.feed({7, 50, 500});
    h.advanceWatermark(100); // drains ts=100 only; ts=500 is early
    ASSERT_EQ(h.batchCount(), 1);
    EXPECT_EQ(h.batch(0)->GetRowCount(), 1);
    EXPECT_EQ(h.longAt(0, 3, 0), 10);

    h.advanceWatermark(500); // the re-armed timer drains ts=500
    ASSERT_EQ(h.batchCount(), 2);
    EXPECT_EQ(h.batch(1)->GetRowCount(), 1);
    EXPECT_EQ(h.longAt(1, 3, 0), 60);
}

// Two partition keys keep independent accumulators and timers; the timer
// carries a snapshot of the key at registration time.
TEST(RowTimeRowsUnboundedPrecedingFunctionTest, TwoKeysIsolationWithTimers)
{
    RowTimeRowsUnboundedOverTestHarness h(
        rowsUnboundedRowTimeOverDescription({0}, SUM_PRICE), "HashMapStateBackend", 3);
    h.feed({1, 10, 100});
    h.feed({2, 5, 100});
    h.feed({1, 20, 200});
    h.feed({2, 7, 200});
    h.advanceWatermark(200);

    std::vector<int64_t> key1, key2;
    for (int i = 0; i < h.batchCount(); ++i) {
        for (int r = 0; r < h.batch(i)->GetRowCount(); ++r) {
            (h.longAt(i, 0, r) == 1 ? key1 : key2).push_back(h.longAt(i, 3, r));
        }
    }
    ASSERT_EQ(key1.size(), 2u);
    ASSERT_EQ(key2.size(), 2u);
    EXPECT_EQ(key1[0], 10);
    EXPECT_EQ(key1[1], 30);
    EXPECT_EQ(key2[0], 5);
    EXPECT_EQ(key2[1], 12);
}

// Same drain on the RocksDB backend.
TEST(RowTimeRowsUnboundedPrecedingFunctionTest, DualBackendConsistencyRocksDB)
{
    RowTimeRowsUnboundedOverTestHarness h(
        rowsUnboundedRowTimeOverDescription({0}, SUM_PRICE), "EmbeddedRocksDBStateBackend", 3);
    h.feed({7, 10, 100});
    h.feed({7, 20, 200});
    h.feed({7, 30, 300});
    h.advanceWatermark(300);

    ASSERT_EQ(h.batchCount(), 1);
    EXPECT_EQ(h.batch(0)->GetRowCount(), 3);
    EXPECT_EQ(h.longAt(0, 3, 0), 10);
    EXPECT_EQ(h.longAt(0, 3, 1), 30);
    EXPECT_EQ(h.longAt(0, 3, 2), 60);
}

// Defense in depth: a description whose processFunction belongs to another
// class must be rejected.
TEST(RowTimeRowsUnboundedPrecedingFunctionTest, ProcessFunctionMismatchThrows)
{
    const nlohmann::json full = nlohmann::json::parse(rowsUnboundedRowTimeOverDescription({0}, SUM_PRICE));
    nlohmann::json config = full["operators"][0]["description"];
    config["processFunction"] = "RowTimeRangeUnboundedPrecedingFunction";
    EXPECT_THROW(
        RowTimeRowsUnboundedPrecedingFunction func(0L, config), std::runtime_error);
}

// Defense in depth: a missing rowTimeIdx must fail construction.
TEST(RowTimeRowsUnboundedPrecedingFunctionTest, MissingRowTimeIdxThrows)
{
    const nlohmann::json full = nlohmann::json::parse(rowsUnboundedRowTimeOverDescription({0}, SUM_PRICE));
    nlohmann::json config = full["operators"][0]["description"];
    config.erase("rowTimeIdx");
    EXPECT_THROW(
        RowTimeRowsUnboundedPrecedingFunction func(0L, config), std::runtime_error);
}

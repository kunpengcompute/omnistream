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

#include <gtest/gtest.h>
#include "streaming/api/operators/CountingOutput.h"
#include "streaming/runtime/tasks/ChainingOutput.h"
#include <algorithm>
#include <array>
#include <memory>
#include <string>
#include "streaming/api/operators/StreamCalcBatch.h"
#include "table/runtime/operators/window/LocalSlicingWindowAggOperator.h"

namespace {
nlohmann::json Config(const char* name)
{
    if (std::string(name) == "calc-config.json") {
        return nlohmann::json::parse(R"config({
  "originDescription": "[9]:Calc(select=[window_start AS starttime, window_end AS endtime, num])",
  "inputTypes": [
    "BIGINT",
    "BIGINT NOT NULL",
    "TIMESTAMP_WITHOUT_TIME_ZONE(3) NOT NULL",
    "TIMESTAMP_WITHOUT_TIME_ZONE(3) NOT NULL"
  ],
  "outputTypes": [
    "TIMESTAMP_WITHOUT_TIME_ZONE(3) NOT NULL",
    "TIMESTAMP_WITHOUT_TIME_ZONE(3) NOT NULL",
    "BIGINT NOT NULL"
  ],
  "indices": [
    {
      "exprType": "FIELD_REFERENCE",
      "dataType": 2,
      "colVal": 2
    },
    {
      "exprType": "FIELD_REFERENCE",
      "dataType": 2,
      "colVal": 3
    },
    {
      "exprType": "FIELD_REFERENCE",
      "dataType": 2,
      "colVal": 1
    }
  ],
  "condition": null
})config");
    }
    if (std::string(name) == "local-config.json") {
        return nlohmann::json::parse(R"config({
  "originDescription": "[10]:LocalWindowAggregate(window=[HOP(win_start=[starttime], win_end=[endtime], size=[10 s], slide=[2 s])], select=[MAX(num) AS max$0, COUNT(*) AS count1$1, slice_end('w$) AS $window_end])",
  "inputTypes": [
    "TIMESTAMP_WITHOUT_TIME_ZONE(3) NOT NULL",
    "TIMESTAMP_WITHOUT_TIME_ZONE(3) NOT NULL",
    "BIGINT NOT NULL"
  ],
  "outputTypes": [
    "BIGINT",
    "BIGINT",
    "BIGINT"
  ],
  "grouping": [],
  "aggInfoList": {
    "accTypes": [
      "BIGINT",
      "BIGINT"
    ],
    "aggValueTypes": [
      "BIGINT"
    ],
    "aggregateCalls": [
      {
        "name": "MAX($2)",
        "aggregationFunction": "LongMaxAggFunction",
        "aggIndex": 0,
        "argIndexes": [
          2
        ],
        "consumeRetraction": "false",
        "filterArg": -1
      },
      {
        "name": "COUNT()",
        "aggregationFunction": "Count1AggFunction",
        "aggIndex": 1,
        "argIndexes": [],
        "consumeRetraction": "false",
        "filterArg": -1
      }
    ],
    "indexOfCountStar": 1,
    "countStarInserted": true
  },
  "distinctInfos": [],
  "timeAttributeIndex": 2147483647,
  "windowSize": 10000,
  "windowSlide": 2000,
  "shiftTimeZone": "UTC",
  "windowEndIndex": 1,
  "window": "HOP(size=[10 s], slide=[2 s])",
  "timeType": "event",
  "timeAttributeType": "TIMESTAMP_WITHOUT_TIME_ZONE(3)"
})config");
    }
    throw std::invalid_argument("Unknown direct local RowData test configuration");
}

class Capture : public Output {
public:
    std::vector<std::array<int64_t, 3>> batches;
    std::vector<std::array<int64_t, 3>> rows;
    bool nullValue = false;
    RowKind kind = RowKind::INSERT;
    int64_t timestamp = -1;
    void collect(void* value) override
    {
        auto record = std::unique_ptr<StreamRecord>(static_cast<StreamRecord*>(value));
        timestamp = record->getTimestamp();
        if (record->getValueType() == RecordValueType::BINARY_ROW_DATA) {
            auto row = std::unique_ptr<BinaryRowData>(static_cast<BinaryRowData*>(record->getValue()));
            nullValue = row->isNullAt(2);
            kind = row->getRowKind();
            rows.push_back({*row->getLong(0), *row->getLong(1), nullValue ? 0 : *row->getLong(2)});
        } else {
            auto batch =
                std::unique_ptr<omnistream::VectorBatch>(static_cast<omnistream::VectorBatch*>(record->getValue()));
            for (int i = 0; i < batch->GetRowCount(); ++i) {
                batches.push_back(
                    {batch->GetValueAt<int64_t>(0, i),
                     batch->GetValueAt<int64_t>(1, i),
                     batch->GetValueAt<int64_t>(2, i)});
            }
        }
    }
    void close() override
    {
    }
    void emitWatermark(Watermark*) override
    {
    }
    void emitWatermarkStatus(WatermarkStatus*) override
    {
    }
};

StreamRecord* MakeLocalInputRecord(int64_t value, int64_t end, bool nullValue = false)
{
    auto* row = BinaryRowData::createBinaryRowDataWithMem(3);
    row->setLong(0, end - 10000);
    row->setLong(1, end);
    if (nullValue) {
        row->setNullAt(2);
    } else {
        row->setLong(2, value);
    }
    auto* record = new StreamRecord(row);
    record->setValueType(RecordValueType::BINARY_ROW_DATA);
    return record;
}

nlohmann::json LocalConfig()
{
    auto config = Config("local-config.json");
    config["InputRecordType"] = "BINARY_ROW_DATA";
    return config;
}
} // namespace

TEST(DirectLocalRowData, CalcPreservesProjectionNullKindAndTimestamp)
{
    Capture output;
    auto config = Config("calc-config.json");
    config["OutputRecordType"] = "BINARY_ROW_DATA";
    StreamCalcBatch calc(config, &output);
    calc.open();
    auto* row = BinaryRowData::createBinaryRowDataWithMem(4);
    row->setLong(0, 42);
    row->setNullAt(1);
    row->setLong(2, 10000);
    row->setLong(3, 20000);
    row->setRowKind(RowKind::UPDATE_AFTER);
    auto* record = new StreamRecord(row);
    record->setValueType(RecordValueType::BINARY_ROW_DATA);
    record->setTimestamp(123);
    calc.processBatch(record);
    ASSERT_EQ(output.rows.size(), 1);
    EXPECT_EQ(output.rows[0][0], 10000);
    EXPECT_EQ(output.rows[0][1], 20000);
    EXPECT_TRUE(output.nullValue);
    EXPECT_EQ(output.kind, RowKind::UPDATE_AFTER);
    EXPECT_EQ(output.timestamp, 123);
    EXPECT_TRUE(output.batches.empty());
}

TEST(DirectLocalRowData, AccumulatesRowsAndFlushesBeforeCheckpoint)
{
    Capture output;
    LocalSlicingWindowAggOperator local(LocalConfig(), &output);
    local.open();
    local.processBatch(MakeLocalInputRecord(4, 20000));
    local.processBatch(MakeLocalInputRecord(9, 20000));
    local.processBatch(MakeLocalInputRecord(0, 20000, true));
    EXPECT_TRUE(output.batches.empty());
    local.PrepareSnapshotPreBarrier(1);
    ASSERT_EQ(output.batches.size(), 1);
    EXPECT_EQ(output.batches[0], (std::array<int64_t, 3>{9, 3, 20000}));
    local.PrepareSnapshotPreBarrier(2);
    EXPECT_EQ(output.batches.size(), 1);
    local.processBatch(MakeLocalInputRecord(2, 20000));
    local.PrepareSnapshotPreBarrier(3);
    ASSERT_EQ(output.batches.size(), 2);
    EXPECT_EQ(output.batches[1], (std::array<int64_t, 3>{2, 1, 20000}));
}

TEST(DirectLocalRowData, SeparatesWindowsAndFlushesOnWatermark)
{
    Capture output;
    LocalSlicingWindowAggOperator local(LocalConfig(), &output);
    local.open();
    local.processBatch(MakeLocalInputRecord(8, 20000));
    local.processBatch(MakeLocalInputRecord(3, 30000));
    Watermark watermark(40000);
    local.ProcessWatermark(&watermark);
    ASSERT_EQ(output.batches.size(), 2);
    std::sort(output.batches.begin(), output.batches.end());
    EXPECT_EQ(output.batches[0], (std::array<int64_t, 3>{3, 1, 30000}));
    EXPECT_EQ(output.batches[1], (std::array<int64_t, 3>{8, 1, 20000}));
}

TEST(DirectLocalRowData, BoundedFlushAggregatesManyRowsWithoutPerRowOutput)
{
    Capture output;
    LocalSlicingWindowAggOperator local(LocalConfig(), &output);
    local.open();
    for (int i = 0; i < 100001; ++i) {
        local.processBatch(MakeLocalInputRecord(i, 20000));
    }
    ASSERT_EQ(output.batches.size(), 1);
    EXPECT_EQ(output.batches[0], (std::array<int64_t, 3>{100000, 100001, 20000}));
}

namespace {
class MetricsRecordingOutput : public WatermarkGaugeExposingOutput {
public:
    void* received = nullptr;
    void collect(void* record) override
    {
        received = record;
    }
    void close() override
    {
    }
    void emitWatermark(Watermark*) override
    {
    }
    void emitWatermarkStatus(WatermarkStatus*) override
    {
    }
};
struct RowMetricsFixture {
    std::shared_ptr<omnistream::TaskMetricGroup> metrics = std::make_shared<omnistream::TaskMetricGroup>();
    std::shared_ptr<omnistream::SimpleCounter> records = std::make_shared<omnistream::SimpleCounter>();
    std::shared_ptr<omnistream::SimpleCounter> bytes = std::make_shared<omnistream::SimpleCounter>();
    omnistream::OperatorPOD config;
    RowMetricsFixture()
    {
        config.setName("CalcDirectLocalTest");
        metrics->AddInternalOperatorIOMetric(config.getName(), "numRecordsOut", records);
        metrics->AddInternalOperatorIOMetric(config.getName(), "numBytesOut", bytes);
    }
};
} // namespace

TEST(DirectLocalRowData, MetricsWrappersCountBinaryRow)
{
    RowMetricsFixture fixture;
    MetricsRecordingOutput downstream;
    BytesCountingOutput bytes(&downstream, fixture.metrics, fixture.config);
    CountingOutput records(&bytes, fixture.metrics, fixture.config);
    auto row = std::unique_ptr<BinaryRowData>(BinaryRowData::createBinaryRowDataWithMem(3));
    row->setLong(0, 10000);
    row->setLong(1, 20000);
    row->setLong(2, 9);
    StreamRecord record(row.get());
    record.setValueType(RecordValueType::BINARY_ROW_DATA);
    EXPECT_NO_THROW(records.collect(&record));
    EXPECT_EQ(fixture.records->GetCount(), 1);
    EXPECT_EQ(fixture.bytes->GetCount(), row->getSizeInBytes());
    EXPECT_EQ(downstream.received, &record);
}

TEST(DirectLocalRowData, CalcMetricsChainReachesLocalAggregate)
{
    RowMetricsFixture fixture;
    Capture output;
    LocalSlicingWindowAggOperator local(LocalConfig(), &output);
    local.open();
    ChainingOutput chaining(&local, fixture.metrics, fixture.config);
    BytesCountingOutput bytes(&chaining, fixture.metrics, fixture.config);
    CountingOutput records(&bytes, fixture.metrics, fixture.config);
    auto config = Config("calc-config.json");
    config["OutputRecordType"] = "BINARY_ROW_DATA";
    StreamCalcBatch calc(config, &records);
    calc.open();
    for (int64_t value : {4, 9}) {
        auto* row = BinaryRowData::createBinaryRowDataWithMem(4);
        row->setLong(0, 42);
        row->setLong(1, value);
        row->setLong(2, 10000);
        row->setLong(3, 20000);
        auto* record = new StreamRecord(row);
        record->setValueType(RecordValueType::BINARY_ROW_DATA);
        calc.processBatch(record);
    }
    EXPECT_EQ(fixture.records->GetCount(), 2);
    EXPECT_GT(fixture.bytes->GetCount(), 0);
    local.PrepareSnapshotPreBarrier(7);
    ASSERT_EQ(output.batches.size(), 1);
    EXPECT_EQ(output.batches[0], (std::array<int64_t, 3>{9, 2, 20000}));
}

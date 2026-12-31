/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 *
 * Operator-level tests for native JSON_OBJECTAGG / JSON_ARRAYAGG, driven end-to-end through
 * GroupAggFunction::processBatch (exercises open(store) + accumulate(VectorBatch) + getValue).
 */
#include "table/runtime/operators/aggregate/GroupAggFunction.h"
#include <filesystem>
#include <nlohmann/json.hpp>
#include <gtest/gtest.h>
#include "streaming/runtime/streamrecord/StreamRecord.h"
#include "streaming/api/operators/StreamOperatorFactory.h"
#include "streaming/api/operators/KeyedProcessOperator.h"
#include "table/data/binary/BinaryRowData.h"
#include "table/typeutils/RowDataSerializer.h"
#include "runtime/taskmanager/OmniRuntimeEnvironment.h"
#include "runtime/state/EmbeddedRocksDBStateBackend.h"
#include "core/api/common/TaskInfoImpl.h"
#include "core/operators/OutputTest.h"

using namespace omnistream;
using namespace omnistream::datastream;

namespace {

KeyedProcessOperator<RowData*, RowData*, RowData*>* buildKeyedOp(
    const std::string& description, BatchOutputTest* output, bool rocksDb = false)
{
    nlohmann::json parsedJson = nlohmann::json::parse(description);
    omnistream::OperatorConfig opConfig(
        "org.apache.flink.streaming.api.operators.KeyedProcessOperator",
        "Group_By_Json",
        parsedJson["operators"][0]["inputTypes"],
        parsedJson["operators"][0]["outputTypes"],
        parsedJson["operators"][0]["description"]);

    StreamOperatorFactory streamOperatorFactory;
    auto* keyedOp = dynamic_cast<KeyedProcessOperator<RowData*, RowData*, RowData*>*>(
        streamOperatorFactory.createOperatorAndCollector(opConfig, output));

    auto env2 = new omnistream::RuntimeEnvironmentV2();
    auto taskInfo = new TaskInformationPOD();
    taskInfo->setStateBackend(rocksDb ? "EmbeddedRocksDBStateBackend" : "HashMapStateBackend");
    {
        auto configPOD = taskInfo->getStreamConfigPOD();
        auto operatorDesc = configPOD.getOperatorDescription();
        operatorDesc.setOperatorId("deadbeefdeadbeefdeadbeefdeadbeef");
        configPOD.setOperatorDescription(operatorDesc);
        taskInfo->setStreamConfigPOD(configPOD);
    }
    if (rocksDb) {
        taskInfo->setRocksdbStorePaths({std::filesystem::temp_directory_path().string()});
        auto jobId = omnistream::JobIDPOD(1, 2);
        auto attempt = omnistream::ExecutionAttemptIDPOD::randomId();
        auto* store = new TaskLocalStateStore(jobId, omnistream::JobVertexID(3, 4), 0, nullptr);
        env2->SetTaskStateManager(std::make_shared<omnistream::TaskStateManager>(
            jobId, attempt, store, new omnistream::NoOpCheckpoingResponder()));
        env2->setRocksDBSharedResources(
            RocksDBMemoryControllerUtils::allocateRocksDBSharedResources(32 * 1024 * 1024, 0.5, 0.1, false));
    } else {
        env2->SetTaskStateManager(std::make_shared<omnistream::TaskStateManager>());
    }
    env2->setTaskConfiguration(*taskInfo);
    auto* initializer = rocksDb
        ? new StreamTaskStateInitializerImpl(new EmbeddedRocksDBStateBackend(*taskInfo), env2)
        : new StreamTaskStateInitializerImpl(env2);
    auto* typeInfo = new std::vector<omnistream::RowField>(
        {omnistream::RowField("col0", BasicLogicalType::BIGINT)});
    TypeSerializer* ser = new RowDataSerializer(new omnistream::RowType(false, *typeInfo));
    keyedOp->initializeState(initializer, ser);
    keyedOp->open();
    return keyedOp;
}

std::string readVarchar(omnistream::VectorBatch* batch, int col, int row)
{
    auto value =
        reinterpret_cast<omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>*>(
            batch->Get(col))
            ->GetValue(row);
    return std::string(value);
}

std::string objectAggDescription()
{
    // accTypes carries the RAW MapView accumulator (mirrors the real Flink plan). GroupAggFunction
    // filters RAW entries out, so accumulatorArity == 0 and the JSON handler occupies no acc slot.
    // The value column (col2) already holds the JSON_STRING output (quoted for strings), matching the
    // planner's WrapJsonAggFunctionArgumentsRule; the handler stores it verbatim.
    return R"DELIM({"input_channels":[0],
        "operators":[{"description":{
            "aggInfoList":{"accTypes":["*org.apache.flink.table.runtime.functions.aggregate.JsonObjectAggFunction$Accumulator<`map` RAW('org.apache.flink.table.api.dataview.MapView', '...')>*"],"aggValueTypes":["VARCHAR(2147483647)"],
                "aggregateCalls":[{"aggregationFunction":"JsonObjectAggFunction","argIndexes":[1,2],"consumeRetraction":"false","filterArg":-1,"name":"JSON_OBJECTAGG_NULL_ON_NULL($1, $2)"}],
                "indexOfCountStar":-1},
            "grouping":[0],
            "distinctInfos":[],
            "inputTypes":["BIGINT","VARCHAR(2147483647)","VARCHAR(2147483647)"],
            "outputTypes":["BIGINT","VARCHAR(2147483647)"]},
            "id":"org.apache.flink.streaming.api.operators.KeyedProcessOperator",
            "name":"GroupAggregate[3]"}],
        "partition":{"channelNumber":1,"partitionName":"forward"}})DELIM";

}

} // namespace

TEST(JsonAggFunctionTest, ObjectAggRocksDbReadsFreshEntriesAcrossBatches)
{
    BatchOutputTest output;
    auto* keyedOp = buildKeyedOp(objectAggDescription(), &output, true);
    using Strings = omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>;
    auto append = [&](int64_t group, std::string_view key, std::string_view value) {
        auto* batch = omnistream::VectorBatch::CreateVectorBatch(1, {OMNI_LONG, OMNI_VARCHAR, OMNI_VARCHAR});
        batch->setRowKind(0, RowKind::INSERT);
        batch->SetValueAt<int64_t>(0, 0, group);
        static_cast<Strings*>(batch->Get(1))->SetValue(0, key);
        static_cast<Strings*>(batch->Get(2))->SetValue(0, value);
        keyedOp->processBatch(new StreamRecord(batch));
        auto* result = output.getVectorBatch();
        return readVarchar(result, 1, result->GetRowCount() - 1);
    };
    EXPECT_EQ(append(1, "-998668", "-998668"), R"({"-998668":-998668})");
    EXPECT_EQ(append(2, "", "null"), R"({"":null})");
    EXPECT_EQ(append(1, "键", R"("中文字符串超过短字符串长度")"),
              R"({"-998668":-998668,"键":"中文字符串超过短字符串长度"})");
}

// JSON_OBJECTAGG: single group, three key/value pairs, VARCHAR values -> sorted JSON object.
TEST(JsonAggFunctionTest, ObjectAggSingleGroupVarcharValues)
{
    BatchOutputTest* output = new BatchOutputTest();
    auto* keyedOp = buildKeyedOp(objectAggDescription(), output);

    // Build input batch: col0 = group key (BIGINT), col1 = json key (VARCHAR), col2 = JSON_STRING(value)
    // i.e. the already-serialized value fragment (strings are quoted: "z"/"x"/"y").
    // Insertion order is deliberately unsorted (c, a, b) to verify deterministic sorted output.
    const int n = 3;
    auto* vbatch = new omnistream::VectorBatch(n);
    auto* keyCol = new omniruntime::vec::Vector<int64_t>(n);
    auto* jsonKeyCol = new omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>(n);
    auto* valCol = new omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>(n);
    std::array<std::string_view, n> jsonKeys = {"c", "a", "b"};
    std::array<std::string_view, n> values = {"\"z\"", "\"x\"", "\"y\""};
    for (int i = 0; i < n; ++i) {
        keyCol->SetValue(i, 100L);
        jsonKeyCol->SetValue(i, jsonKeys[i]);
        valCol->SetValue(i, values[i]);
        vbatch->setRowKind(i, RowKind::INSERT);
    }
    vbatch->Append(keyCol);
    vbatch->Append(jsonKeyCol);
    vbatch->Append(valCol);

    keyedOp->processBatch(new StreamRecord(vbatch));
    auto* resultBatch = reinterpret_cast<omnistream::VectorBatch*>(output->getVectorBatch());
    ASSERT_EQ(resultBatch->GetRowCount(), 1);
    EXPECT_EQ(resultBatch->GetValueAt<int64_t>(0, 0), 100L);
    EXPECT_EQ(readVarchar(resultBatch, 1, 0), R"({"a":"x","b":"y","c":"z"})");
}

// JSON_ARRAYAGG: single group, three items -> JSON array in insertion order.
TEST(JsonAggFunctionTest, ArrayAggSingleGroupVarcharItems)
{
    // accTypes carries the RAW ListView accumulator (mirrors the real Flink plan) -> filtered out ->
    // accumulatorArity == 0. The item column already holds the JSON_STRING output (quoted strings).
    std::string description = R"DELIM({"input_channels":[0],
        "operators":[{"description":{
            "aggInfoList":{"accTypes":["*org.apache.flink.table.runtime.functions.aggregate.JsonArrayAggFunction$Accumulator<`list` RAW('org.apache.flink.table.api.dataview.ListView', '...')>*"],"aggValueTypes":["VARCHAR(2147483647)"],
                "aggregateCalls":[{"aggregationFunction":"JsonArrayAggFunction","argIndexes":[1],"consumeRetraction":"false","filterArg":-1,"name":"JSON_ARRAYAGG_ABSENT_ON_NULL($1)"}],
                "indexOfCountStar":-1},
            "grouping":[0],
            "distinctInfos":[],
            "inputTypes":["BIGINT","VARCHAR(2147483647)"],
            "outputTypes":["BIGINT","VARCHAR(2147483647)"]},
            "id":"org.apache.flink.streaming.api.operators.KeyedProcessOperator",
            "name":"GroupAggregate[3]"}],
        "partition":{"channelNumber":1,"partitionName":"forward"}})DELIM";

    BatchOutputTest* output = new BatchOutputTest();
    auto* keyedOp = buildKeyedOp(description, output);

    const int n = 3;
    auto* vbatch = new omnistream::VectorBatch(n);
    auto* keyCol = new omniruntime::vec::Vector<int64_t>(n);
    auto* itemCol = new omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>(n);
    // JSON_STRING output for each item (strings are quoted).
    std::array<std::string_view, n> items = {"\"a\"", "\"b\"", "\"c\""};
    for (int i = 0; i < n; ++i) {
        keyCol->SetValue(i, 7L);
        itemCol->SetValue(i, items[i]);
        vbatch->setRowKind(i, RowKind::INSERT);
    }
    vbatch->Append(keyCol);
    vbatch->Append(itemCol);

    keyedOp->processBatch(new StreamRecord(vbatch));
    auto* resultBatch = reinterpret_cast<omnistream::VectorBatch*>(output->getVectorBatch());
    ASSERT_EQ(resultBatch->GetRowCount(), 1);
    EXPECT_EQ(resultBatch->GetValueAt<int64_t>(0, 0), 7L);
    EXPECT_EQ(readVarchar(resultBatch, 1, 0), R"(["a","b","c"])");
}

// JSON_OBJECTAGG FILTER (WHERE ...): skip false/NULL filter rows; also skip a filtered-out null key
// (must not throw, matching SUM/COUNT which apply FILTER before accumulating).
TEST(JsonAggFunctionTest, ObjectAggFilterWhereSkipsRows)
{
    std::string description = R"DELIM({"input_channels":[0],
        "operators":[{"description":{
            "aggInfoList":{"accTypes":["*org.apache.flink.table.runtime.functions.aggregate.JsonObjectAggFunction$Accumulator<`map` RAW('org.apache.flink.table.api.dataview.MapView', '...')>*"],"aggValueTypes":["VARCHAR(2147483647)"],
                "aggregateCalls":[{"aggregationFunction":"JsonObjectAggFunction","argIndexes":[1,2],"consumeRetraction":"false","filterArg":3,"name":"JSON_OBJECTAGG_NULL_ON_NULL($1, $2) FILTER $3"}],
                "indexOfCountStar":-1},
            "grouping":[0],
            "distinctInfos":[],
            "inputTypes":["BIGINT","VARCHAR(2147483647)","VARCHAR(2147483647)","BOOLEAN"],
            "outputTypes":["BIGINT","VARCHAR(2147483647)"]},
            "id":"org.apache.flink.streaming.api.operators.KeyedProcessOperator",
            "name":"GroupAggregate[3]"}],
        "partition":{"channelNumber":1,"partitionName":"forward"}})DELIM";

    BatchOutputTest* output = new BatchOutputTest();
    auto* keyedOp = buildKeyedOp(description, output);

    // rows: (keep a), (drop b, filter=false), (keep c), (drop d, filter=NULL), (drop null-key, filter=false)
    const int n = 5;
    auto* vbatch = new omnistream::VectorBatch(n);
    auto* keyCol = new omniruntime::vec::Vector<int64_t>(n);
    auto* jsonKeyCol = new omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>(n);
    auto* valCol = new omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>(n);
    auto* filterCol = new omniruntime::vec::Vector<bool>(n);
    std::array<std::string_view, n> jsonKeys = {"c", "b", "a", "d", "x"};
    std::array<std::string_view, n> values = {"\"z\"", "\"y\"", "\"x\"", "\"w\"", "\"drop\""};
    std::array<bool, n> filters = {true, false, true, true, false};
    for (int i = 0; i < n; ++i) {
        keyCol->SetValue(i, 100L);
        jsonKeyCol->SetValue(i, jsonKeys[i]);
        valCol->SetValue(i, values[i]);
        filterCol->SetValue(i, filters[i]);
        vbatch->setRowKind(i, RowKind::INSERT);
    }
    filterCol->SetNull(3);
    jsonKeyCol->SetNull(4);
    vbatch->Append(keyCol);
    vbatch->Append(jsonKeyCol);
    vbatch->Append(valCol);
    vbatch->Append(filterCol);

    keyedOp->processBatch(new StreamRecord(vbatch));
    auto* resultBatch = reinterpret_cast<omnistream::VectorBatch*>(output->getVectorBatch());
    ASSERT_EQ(resultBatch->GetRowCount(), 1);
    EXPECT_EQ(resultBatch->GetValueAt<int64_t>(0, 0), 100L);
    EXPECT_EQ(readVarchar(resultBatch, 1, 0), R"({"a":"x","c":"z"})");
}

// JSON_ARRAYAGG FILTER (WHERE ...): keep true rows, drop false/NULL filter rows, preserve insertion order.
TEST(JsonAggFunctionTest, ArrayAggFilterWhereSkipsRows)
{
    std::string description = R"DELIM({"input_channels":[0],
        "operators":[{"description":{
            "aggInfoList":{"accTypes":["*org.apache.flink.table.runtime.functions.aggregate.JsonArrayAggFunction$Accumulator<`list` RAW('org.apache.flink.table.api.dataview.ListView', '...')>*"],"aggValueTypes":["VARCHAR(2147483647)"],
                "aggregateCalls":[{"aggregationFunction":"JsonArrayAggFunction","argIndexes":[1],"consumeRetraction":"false","filterArg":2,"name":"JSON_ARRAYAGG_ABSENT_ON_NULL($1) FILTER $2"}],
                "indexOfCountStar":-1},
            "grouping":[0],
            "distinctInfos":[],
            "inputTypes":["BIGINT","VARCHAR(2147483647)","BOOLEAN"],
            "outputTypes":["BIGINT","VARCHAR(2147483647)"]},
            "id":"org.apache.flink.streaming.api.operators.KeyedProcessOperator",
            "name":"GroupAggregate[3]"}],
        "partition":{"channelNumber":1,"partitionName":"forward"}})DELIM";

    BatchOutputTest* output = new BatchOutputTest();
    auto* keyedOp = buildKeyedOp(description, output);

    const int n = 4;
    auto* vbatch = new omnistream::VectorBatch(n);
    auto* keyCol = new omniruntime::vec::Vector<int64_t>(n);
    auto* itemCol = new omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>(n);
    auto* filterCol = new omniruntime::vec::Vector<bool>(n);
    std::array<std::string_view, n> items = {"\"a\"", "\"b\"", "\"c\"", "\"d\""};
    std::array<bool, n> filters = {true, false, true, true};
    for (int i = 0; i < n; ++i) {
        keyCol->SetValue(i, 7L);
        itemCol->SetValue(i, items[i]);
        filterCol->SetValue(i, filters[i]);
        vbatch->setRowKind(i, RowKind::INSERT);
    }
    filterCol->SetNull(3);
    vbatch->Append(keyCol);
    vbatch->Append(itemCol);
    vbatch->Append(filterCol);

    keyedOp->processBatch(new StreamRecord(vbatch));
    auto* resultBatch = reinterpret_cast<omnistream::VectorBatch*>(output->getVectorBatch());
    ASSERT_EQ(resultBatch->GetRowCount(), 1);
    EXPECT_EQ(resultBatch->GetValueAt<int64_t>(0, 0), 7L);
    EXPECT_EQ(readVarchar(resultBatch, 1, 0), R"(["a","c"])");
}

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
// Description: Window deduplication with real heap state, event timers and serialized candidates.

#include <gtest/gtest.h>
#include <set>
#include "table/runtime/operators/deduplicate/window/RowTimeWindowDeduplicateProcessor.h"
#include "runtime/state/HeapKeyedStateBackend.h"
#include "runtime/state/InternalKeyContextImpl.h"
#include "core/memory/DataInputDeserializer.h"
#include "table/runtime/operators/InternalTimerServiceImpl.h"
#include "streaming/api/operators/StreamOperatorFactory.h"
#include "table/runtime/operators/window/SlicingWindowOperator.h"
#include "streaming/runtime/tasks/WatermarkGaugeExposingOutput.h"

namespace {

using Processor = RowTimeWindowDeduplicateProcessor;
using Key = Processor::KeyType;
using Timer = TimerHeapInternalTimer<Key, int64_t>;
using Queue = HeapPriorityQueueSet<Key, std::shared_ptr<Timer>, Timer::MinHeapComparator>;
using Strings = omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>;

nlohmann::json config(bool last = true)
{
    std::vector<std::string> types = {"BIGINT", "VARCHAR", "TIMESTAMP_WITHOUT_TIME_ZONE(3)",
                                    "TIMESTAMP_WITHOUT_TIME_ZONE(3)"};
    return {{"nativeOperatorKind", "WINDOW_DEDUPLICATE"}, {"inputTypes", types}, {"outputTypes", types},
            {"grouping", {0}}, {"rowtimeIndex", 2}, {"windowEndIndex", 3}, {"keepLastRow", last},
            {"isRowtime", true}, {"shiftTimeZone", "UTC"}, {"windowKind", "TUMBLE"}};
}

struct Input {
    int64_t key;
    std::string payload;
    int64_t time;
    int64_t end;
};

std::unique_ptr<omnistream::VectorBatch> batch(const std::vector<Input>& rows)
{
    auto result = std::unique_ptr<omnistream::VectorBatch>(
        omnistream::VectorBatch::CreateVectorBatch(
            rows.size(), {OMNI_LONG, OMNI_VARCHAR, OMNI_TIMESTAMP, OMNI_TIMESTAMP}));
    for (size_t i = 0; i < rows.size(); ++i) {
        static_cast<omniruntime::vec::Vector<int64_t>*>(result->Get(0))->SetValue(i, rows[i].key);
        static_cast<Strings*>(result->Get(1))->SetValue(i, rows[i].payload);
        static_cast<omniruntime::vec::Vector<int64_t>*>(result->Get(2))->SetValue(i, rows[i].time);
        static_cast<omniruntime::vec::Vector<int64_t>*>(result->Get(3))->SetValue(i, rows[i].end);
        result->setRowKind(i, RowKind::INSERT);
    }
    return result;
}

class CollectOutput : public WatermarkGaugeExposingOutput {
public:
    std::vector<std::unique_ptr<omnistream::VectorBatch>> rows;
    void collect(void* value) override
    {
        std::unique_ptr<StreamRecord> record(static_cast<StreamRecord*>(value));
        rows.emplace_back(static_cast<omnistream::VectorBatch*>(record->getValue()));
    }
    void close() override {}
    void emitWatermark(Watermark*) override {}
    void emitWatermarkStatus(WatermarkStatus*) override {}
};

class Harness : public KeyContext<Key>, public Triggerable<Key, int64_t> {
public:
    KeyGroupRange range{0, 0};
    InternalKeyContextImpl<Key> context{&range, 1};
    CollectOutput output;
    Processor processor;
    HeapKeyedStateBackend<Key> backend;
    std::shared_ptr<Queue> processing = std::make_shared<Queue>(&range, 16, 1);
    std::shared_ptr<Queue> events = std::make_shared<Queue>(&range, 16, 1);
    InternalTimerServiceImpl<Key, int64_t> timers{&range, this, nullptr, processing, events};
    BinaryRowDataSerializer timerKeySerializer;
    LongSerializer timerNamespaceSerializer;

    explicit Harness(nlohmann::json description = config())
        : processor(description, &output),
          backend(new BinaryRowDataSerializer(description["grouping"].size()), &context),
          timerKeySerializer(description["grouping"].size())
    {
        timers.startTimerService(&timerKeySerializer, &timerNamespaceSerializer, this);
        processor.open(&backend, description, nullptr, &timers);
        processor.initializeWatermark(INT64_MIN);
    }
    void setCurrentKey(Key key) override { backend.setCurrentKey(std::move(key)); }
    Key getCurrentKey() override { return backend.getCurrentKey(); }
    void onEventTime(Timer* timer) override
    {
        processor.fireWindow(timer->getNamespace());
        processor.clearWindow(timer->getNamespace());
    }
    void onProcessingTime(Timer*) override { ADD_FAILURE() << "Unexpected processing-time timer"; }
    void watermark(int64_t time)
    {
        processor.advanceProgress(time);
        timers.advanceWatermark(time);
    }
    void input(const std::vector<Input>& rows)
    {
        auto value = batch(rows);
        processor.processBatch(value.get());
    }
    InternalValueState<Key, int64_t, RowData*>* state(int64_t key, int64_t end)
    {
        auto row = std::shared_ptr<BinaryRowData>(BinaryRowData::createBinaryRowDataWithMem(1));
        row->setLong(0, key);
        backend.setCurrentKey(row);
        auto* registration = backend.getRegisteredState("window_deduplicate");
        auto* value = backend.getOrCreateKeyedState<int64_t, InternalValueState<Key, int64_t, RowData*>, RowData*>(
            &timerNamespaceSerializer, std::get<1>(*registration));
        value->setCurrentNamespace(end);
        return value;
    }
    std::string payload(size_t i)
    {
        return std::string(static_cast<Strings*>(output.rows.at(i)->Get(1))->GetValue(0));
    }
};

TEST(WindowDeduplicateProcessorTest, FirstKeepsEarlierArrivalOnTieAcrossBatches)
{
    Harness h(config(false));
    h.input({{1, "later-time", 500, 1000}, {1, "first-minimum", 100, 1000}});
    h.input({{1, "equal-time-later-arrival", 100, 1000}, {1, "middle-time", 300, 1000}});
    EXPECT_TRUE(h.output.rows.empty());
    h.watermark(998);
    EXPECT_TRUE(h.output.rows.empty());
    h.watermark(999);
    ASSERT_EQ(h.output.rows.size(), 1);
    EXPECT_EQ(h.payload(0), "first-minimum");
    EXPECT_EQ(h.state(1, 1000)->value(), nullptr);
    EXPECT_EQ(h.output.rows[0]->getRowKind(0), RowKind::INSERT);
}

TEST(WindowDeduplicateProcessorTest, LastKeepsLaterArrivalOnTieAndOwnsLongStrings)
{
    Harness h;
    std::string large(4096, 'x');
    h.input({{1, "older", 100, 1000}, {1, "newer", 800, 1000}});
    h.input({{1, large, 800, 1000}, {1, "out-of-order", 200, 1000}});
    h.processor.prepareCheckpoint();
    EXPECT_TRUE(h.output.rows.empty());
    h.watermark(999);
    ASSERT_EQ(h.output.rows.size(), 1);
    EXPECT_EQ(h.payload(0), large);
    h.watermark(999);
    EXPECT_EQ(h.output.rows.size(), 1);
}

TEST(WindowDeduplicateProcessorTest, KeysAndAttachedHopWindowsAreIndependent)
{
    auto description = config();
    description["windowKind"] = "HOP";
    Harness h(description);
    h.input({{1, "a", 100, 1000}, {2, "b", 100, 1000}, {1, "c", 100, 2000}});
    h.watermark(999);
    ASSERT_EQ(h.output.rows.size(), 2);
    EXPECT_NE(h.state(1, 2000)->value(), nullptr);
    h.watermark(1999);
    ASSERT_EQ(h.output.rows.size(), 3);
    EXPECT_EQ(h.payload(2), "c");
}

TEST(WindowDeduplicateProcessorTest, LateRowsDoNotRecreateClearedState)
{
    Harness h;
    h.input({{1, "winner", 900, 1000}});
    h.watermark(999);
    auto late = batch({{1, "late", 950, 1000}});
    EXPECT_TRUE(h.processor.processBatch(late.get()));
    h.watermark(1999);
    EXPECT_EQ(h.output.rows.size(), 1);
    EXPECT_EQ(h.state(1, 1000)->value(), nullptr);
    EXPECT_TRUE(h.events->isEmpty());
}

TEST(WindowDeduplicateProcessorTest, NullKeyAndPayloadSurviveInputRelease)
{
    Harness h;
    {
        auto value = batch({{1, "unused", 100, 1000}});
        value->Get(0)->SetNull(0);
        value->Get(1)->SetNull(0);
        h.processor.processBatch(value.get());
    }
    h.watermark(999);
    ASSERT_EQ(h.output.rows.size(), 1);
    EXPECT_TRUE(h.output.rows[0]->Get(0)->IsNull(0));
    EXPECT_TRUE(h.output.rows[0]->Get(1)->IsNull(0));
}

TEST(WindowDeduplicateProcessorTest, EmptyBusinessKeyUsesOnePartition)
{
    auto description = config();
    description["grouping"] = nlohmann::json::array();
    Harness h(description);
    h.input({{1, "a", 100, 1000}, {2, "b", 200, 1000}});
    h.watermark(999);
    ASSERT_EQ(h.output.rows.size(), 1);
    EXPECT_EQ(h.payload(0), "b");
}

TEST(WindowDeduplicateProcessorTest, CompositeBusinessKeysRemainIndependent)
{
    auto description = config();
    description["inputTypes"].push_back("BIGINT");
    description["outputTypes"] = description["inputTypes"];
    description["grouping"] = {0, 4};
    Harness h(description);
    auto value = batch({{1, "second-key-10-old", 100, 1000}, {1, "second-key-20", 200, 1000},
                        {1, "second-key-10-new", 300, 1000}});
    auto keys = std::make_unique<omniruntime::vec::Vector<int64_t>>(3);
    keys->SetValue(0, 10);
    keys->SetValue(1, 20);
    keys->SetValue(2, 10);
    value->Append(keys.release());
    h.processor.processBatch(value.get());
    h.watermark(999);
    ASSERT_EQ(h.output.rows.size(), 2);
    std::set<std::string> payloads = {h.payload(0), h.payload(1)};
    EXPECT_EQ(payloads, (std::set<std::string>{"second-key-10-new", "second-key-20"}));
}

TEST(WindowDeduplicateProcessorTest, PreservesIntegerPayloadAndSortsOnConfiguredTimeField)
{
    auto description = config();
    description["inputTypes"][1] = "INTEGER";
    description["inputTypes"].push_back("TIMESTAMP_WITHOUT_TIME_ZONE(3)");
    description["outputTypes"] = description["inputTypes"];
    description["rowtimeIndex"] = 4;
    Harness h(description);
    auto value = std::unique_ptr<omnistream::VectorBatch>(omnistream::VectorBatch::CreateVectorBatch(
        2, {OMNI_LONG, OMNI_INT, OMNI_TIMESTAMP, OMNI_TIMESTAMP, OMNI_TIMESTAMP}));
    for (int i = 0; i < 2; ++i) {
        static_cast<omniruntime::vec::Vector<int64_t>*>(value->Get(0))->SetValue(i, 1);
        static_cast<omniruntime::vec::Vector<int32_t>*>(value->Get(1))->SetValue(i, i + 10);
        static_cast<omniruntime::vec::Vector<int64_t>*>(value->Get(2))->SetValue(i, 900 - i * 100);
        static_cast<omniruntime::vec::Vector<int64_t>*>(value->Get(3))->SetValue(i, 1000);
        static_cast<omniruntime::vec::Vector<int64_t>*>(value->Get(4))->SetValue(i, 100 + i * 100);
        value->setRowKind(i, RowKind::INSERT);
    }
    h.processor.processBatch(value.get());
    value.reset();
    h.watermark(999);
    ASSERT_EQ(h.output.rows.size(), 1);
    EXPECT_EQ(static_cast<omniruntime::vec::Vector<int32_t>*>(h.output.rows[0]->Get(1))->GetValue(0), 11);
}

TEST(WindowDeduplicateProcessorTest, RejectsRetractsAndNullTime)
{
    Harness h;
    for (auto kind : {RowKind::UPDATE_BEFORE, RowKind::DELETE, RowKind::UPDATE_AFTER}) {
        auto value = batch({{1, "a", 100, 1000}});
        value->setRowKind(0, kind);
        EXPECT_THROW(h.processor.processBatch(value.get()), std::invalid_argument);
    }
    auto value = batch({{1, "a", 100, 1000}});
    value->Get(2)->SetNull(0);
    EXPECT_THROW(h.processor.processBatch(value.get()), std::invalid_argument);
    EXPECT_TRUE(h.events->isEmpty());
}

TEST(WindowDeduplicateProcessorTest, SerializedCandidateAndTimersRestoreBeforeWindowCloses)
{
    Harness original;
    original.input({{1, std::string(4096, 'x'), 600, 1000}});
    original.processor.prepareCheckpoint();
    DataOutputSerializer bytes(128);
    BinaryRowDataSerializer serializer(4);
    serializer.serialize(original.state(1, 1000)->value(), bytes);
    std::unique_ptr<std::vector<uint8_t>> buffer(bytes.getCopyOfBuffer());
    auto timers = original.timers.snapshotTimersForKeyGroup(0);

    Harness restored;
    DataInputDeserializer input(buffer->data(), buffer->size());
    auto candidate = std::unique_ptr<RowData>(static_cast<RowData*>(serializer.deserialize(input))->copy());
    restored.state(1, 1000)->update(candidate.get());
    candidate.release();
    restored.timers.restoreTimersForKeyGroup(timers, 0);
    restored.processor.initializeWatermark(500);
    restored.input({{1, "after-restart-tie", 600, 1000}});
    restored.watermark(999);
    ASSERT_EQ(restored.output.rows.size(), 1);
    EXPECT_EQ(restored.payload(0), "after-restart-tie");
    EXPECT_EQ(restored.state(1, 1000)->value(), nullptr);
}

TEST(WindowDeduplicateProcessorTest, RejectsUnsupportedConfiguration)
{
    CollectOutput output;
    auto invalid = config();
    invalid["rowtimeIndex"] = 99;
    EXPECT_THROW(Processor(invalid, &output), std::invalid_argument);
    invalid = config();
    invalid["rowtimeIndex"] = 0;
    EXPECT_THROW(Processor(invalid, &output), std::invalid_argument);
    invalid = config();
    invalid["shiftTimeZone"] = "Asia/Shanghai";
    EXPECT_THROW(Processor(invalid, &output), std::invalid_argument);
    invalid = config();
    invalid["windowKind"] = "SESSION";
    EXPECT_THROW(Processor(invalid, &output), std::invalid_argument);
}

TEST(WindowDeduplicateProcessorTest, PreservesCharBooleanDateAndTimePayloads)
{
    auto description = config();
    description["inputTypes"] = {"BIGINT", "CHAR(12)", "TIMESTAMP_WITHOUT_TIME_ZONE(3)",
                                 "TIMESTAMP_WITHOUT_TIME_ZONE(3)", "BOOLEAN", "DATE", "TIME_WITHOUT_TIME_ZONE(0)"};
    description["outputTypes"] = description["inputTypes"];
    Harness h(description);
    auto input = std::unique_ptr<omnistream::VectorBatch>(omnistream::VectorBatch::CreateVectorBatch(
        2, {OMNI_LONG, OMNI_CHAR, OMNI_TIMESTAMP, OMNI_TIMESTAMP, OMNI_BOOLEAN, OMNI_DATE32,
            OMNI_TIME_WITHOUT_TIME_ZONE}));
    for (int row = 0; row < 2; ++row) {
        input->setRowKind(row, RowKind::INSERT);
        input->SetValueAt<int64_t>(0, row, 1);
        input->SetValueAt<int64_t>(2, row, row * 1000 + 100);
        input->SetValueAt<int64_t>(3, row, (row + 1) * 1000);
    }
    static_cast<Strings*>(input->Get(1))->SetValue(0, "payload     ");
    input->SetValueAt<bool>(4, 0, true);
    input->SetValueAt<int32_t>(5, 0, -1);
    input->SetValueAt<int64_t>(6, 0, 86399000);
    for (int col : {1, 4, 5, 6}) {
        input->Get(col)->SetNull(1);
    }
    h.processor.processBatch(input.get());
    input.reset();
    h.watermark(1999);
    ASSERT_EQ(h.output.rows.size(), 2);
    EXPECT_EQ(h.payload(0), "payload     ");
    EXPECT_TRUE(h.output.rows[0]->GetValueAt<bool>(4, 0));
    EXPECT_EQ(h.output.rows[0]->GetValueAt<int32_t>(5, 0), -1);
    EXPECT_EQ(h.output.rows[0]->GetValueAt<int64_t>(6, 0), 86399000);
    for (int col : {1, 4, 5, 6}) {
        EXPECT_TRUE(h.output.rows[1]->Get(col)->IsNull(0));
    }
}

TEST(WindowDeduplicateProcessorTest, HandlesEmptyBatchesAndFinalWatermark)
{
    auto description = config();
    description["windowKind"] = "CUMULATE";
    Harness h(description);
    h.input({});
    h.input({{1, "short-window", 100, 1000}, {1, "long-window", 100, 2000}});
    h.watermark(INT64_MAX);
    ASSERT_EQ(h.output.rows.size(), 2);
    EXPECT_EQ(h.payload(0), "short-window");
    EXPECT_EQ(h.payload(1), "long-window");
    EXPECT_TRUE(h.events->isEmpty());
}

TEST(WindowDeduplicateProcessorTest, RestoredProgressRejectsLateRowsWithoutNewTimers)
{
    Harness h;
    h.processor.initializeWatermark(999);
    auto value = batch({{1, "late-after-restore", 200, 1000}});
    EXPECT_TRUE(h.processor.processBatch(value.get()));
    EXPECT_TRUE(h.events->isEmpty());
    h.processor.advanceProgress(500);
    EXPECT_TRUE(h.processor.processBatch(value.get()));
}

TEST(WindowDeduplicateProcessorTest, ReadsConstantVectorsAndConstantNulls)
{
    Harness h;
    auto value = std::make_unique<omnistream::VectorBatch>(2);
    value->Append(new omniruntime::vec::ConstVector<int64_t>(1, OMNI_LONG));
    auto nullPayload = std::make_unique<omniruntime::vec::ConstVector<std::string_view>>("", OMNI_VARCHAR);
    nullPayload->SetNull(0);
    value->Append(nullPayload.release());
    value->Append(new omniruntime::vec::ConstVector<int64_t>(100, OMNI_TIMESTAMP));
    value->Append(new omniruntime::vec::ConstVector<int64_t>(1000, OMNI_TIMESTAMP));
    value->setRowKind(0, RowKind::INSERT);
    value->setRowKind(1, RowKind::INSERT);
    h.processor.processBatch(value.get());
    value.reset();
    h.watermark(999);
    ASSERT_EQ(h.output.rows.size(), 1);
    EXPECT_TRUE(h.output.rows[0]->Get(1)->IsNull(0));
}

TEST(WindowDeduplicateProcessorTest, WindowStateViewDoesNotDeleteBackendState)
{
    Harness h;
    h.input({{1, "still-alive", 100, 1000}});
    {
        WindowValueState<Key, int64_t, RowData*> view(h.state(1, 1000));
        ASSERT_NE(view.value(1000), nullptr);
    }
    h.watermark(999);
    ASSERT_EQ(h.output.rows.size(), 1);
    EXPECT_EQ(h.payload(0), "still-alive");
}

TEST(WindowDeduplicateProcessorTest, ReusesRegisteredStateWithoutOwningItsDescriptor)
{
    Harness h;
    h.input({{1, "registered-state", 100, 1000}});
    {
        Processor reopened(config(), &h.output);
        reopened.open(&h.backend, config(), nullptr, &h.timers);
        reopened.initializeWatermark(500);
        auto value = batch({{1, "after-open", 600, 1000}});
        reopened.processBatch(value.get());
    }
    h.watermark(999);
    ASSERT_EQ(h.output.rows.size(), 1);
    EXPECT_EQ(h.payload(0), "after-open");
}

TEST(WindowDeduplicateProcessorTest, RejectsIncompatibleRegisteredSchemaBeforeModifyingState)
{
    Harness h;
    h.input({{1, "original-schema", 100, 1000}});
    auto changed = config();
    changed["inputTypes"][1] = "INTEGER";
    changed["outputTypes"] = changed["inputTypes"];
    Processor incompatible(changed, &h.output);
    EXPECT_THROW(incompatible.open(&h.backend, changed, nullptr, &h.timers), std::invalid_argument);
    h.watermark(999);
    ASSERT_EQ(h.output.rows.size(), 1);
    EXPECT_EQ(h.payload(0), "original-schema");
}

TEST(WindowDeduplicateProcessorTest, ReadsDictionaryPayloadAfterFlatSourceIsReleased)
{
    Harness h;
    auto value = batch({{1, "dictionary-winner", 100, 1000}, {1, "dictionary-loser", 200, 1000}});
    std::unique_ptr<omniruntime::vec::BaseVector> original(value->Get(1));
    int32_t positions[] = {1, 0};
    auto dictionary = std::make_shared<omniruntime::vec::DictionaryContainer<std::string_view>>(
        positions, 2,
        omniruntime::vec::unsafe::UnsafeStringVector::GetContainer(static_cast<Strings*>(original.get())), 2, 0);
    omniruntime::vec::NullsBuffer nulls(2);
    auto dictionaryVector = std::make_unique<
        omniruntime::vec::Vector<omniruntime::vec::DictionaryContainer<std::string_view>>>(
        2, dictionary, &nulls, OMNI_VARCHAR);
    value->SetVector(1, dictionaryVector.release());
    original.reset();
    h.processor.processBatch(value.get());
    value.reset();
    h.watermark(999);
    ASSERT_EQ(h.output.rows.size(), 1);
    EXPECT_EQ(h.payload(0), "dictionary-winner");
}

TEST(WindowDeduplicateProcessorTest, BothFactoryEntrypointsSelectDeduplication)
{
    const std::string id = "org.apache.flink.table.runtime.operators.window.slicing.SlicingWindowOperator";
    auto description = config();
    CollectOutput output;
    omnistream::OperatorConfig oldConfig(id, "WindowDeduplicate", nlohmann::json::array(),
                                        nlohmann::json::object(), description);
    std::unique_ptr<StreamOperator> oldOperator(
        omnistream::StreamOperatorFactory::createOperatorAndCollector(oldConfig, &output));
    EXPECT_NE((dynamic_cast<SlicingWindowOperator<Key, int64_t>*>(oldOperator.get())), nullptr);

    omnistream::OperatorPOD pod;
    pod.setId(id);
    pod.setDescription(description.dump());
    pod.setVOperatorType(omnistream::Type_o::SQL);
    std::unique_ptr<StreamOperator> op(
        omnistream::StreamOperatorFactory::createOperatorAndCollector(pod, &output, nullptr));
    auto* native = dynamic_cast<AbstractStreamOperator<Key>*>(op.get());
    ASSERT_NE(native, nullptr);
    EXPECT_EQ(native->getSavepointAdaptorInfo().type, FlinkSavepointAdaptorType::None);
    EXPECT_EQ(native->getOperatorDescription(), description);

    description["nativeOperatorKind"] = "UNKNOWN";
    pod.setDescription(description.dump());
    EXPECT_THROW(omnistream::StreamOperatorFactory::createOperatorAndCollector(pod, &output, nullptr),
                 std::invalid_argument);
}

TEST(WindowDeduplicateProcessorTest, SerializerGrowsForLargeRowsAndCopiesSurviveReuse)
{
    BinaryRowDataSerializer serializer(4);
    DataOutputSerializer bytes(128);
    auto value = batch({{1, std::string(8192, 'x'), 100, 1000}, {2, "small", 200, 1000}});
    std::unique_ptr<RowData> first(value->extractRowData(0));
    std::unique_ptr<RowData> second(value->extractRowData(1));
    serializer.serialize(first.get(), bytes);
    serializer.serialize(second.get(), bytes);
    std::unique_ptr<std::vector<uint8_t>> buffer(bytes.getCopyOfBuffer());
    DataInputDeserializer input(buffer->data(), buffer->size());
    auto restored = std::unique_ptr<RowData>(static_cast<RowData*>(serializer.deserialize(input))->copy());
    auto* smaller = static_cast<RowData*>(serializer.deserialize(input));
    EXPECT_EQ(restored->getStringView(1), std::string(8192, 'x'));
    EXPECT_EQ(smaller->getStringView(1), "small");
    EXPECT_EQ(*restored->getLong(0), 1);
    EXPECT_EQ(*smaller->getLong(0), 2);
}

TEST(WindowDeduplicateProcessorTest, SerializerPreservesReusableRowObjectWhenBufferGrows)
{
    BinaryRowDataSerializer serializer(4);
    DataOutputSerializer bytes(128);
    auto value = batch({{1, "small", 100, 1000}, {2, std::string(8192, 'x'), 200, 1000}});
    std::unique_ptr<RowData> first(value->extractRowData(0));
    std::unique_ptr<RowData> second(value->extractRowData(1));
    serializer.serialize(first.get(), bytes);
    serializer.serialize(second.get(), bytes);
    std::unique_ptr<std::vector<uint8_t>> buffer(bytes.getCopyOfBuffer());
    DataInputDeserializer input(buffer->data(), buffer->size());
    auto* reused = static_cast<RowData*>(serializer.deserialize(input));
    auto copy = std::unique_ptr<RowData>(reused->copy());
    EXPECT_EQ(serializer.deserialize(input), reused);
    EXPECT_EQ(copy->getStringView(1), "small");
    EXPECT_EQ(reused->getStringView(1), std::string(8192, 'x'));
}

TEST(WindowDeduplicateProcessorTest, SerializerRejectsInvalidAndTruncatedRows)
{
    BinaryRowDataSerializer serializer(4);
    for (int length : {-1, 0, 8}) {
        DataOutputSerializer bytes(8);
        bytes.writeInt(length);
        std::unique_ptr<std::vector<uint8_t>> buffer(bytes.getCopyOfBuffer());
        DataInputDeserializer input(buffer->data(), buffer->size());
        EXPECT_THROW(serializer.deserialize(input), std::runtime_error);
    }
    DataOutputSerializer bytes(8);
    bytes.writeInt(8192);
    std::unique_ptr<std::vector<uint8_t>> buffer(bytes.getCopyOfBuffer());
    DataInputDeserializer input(buffer->data(), buffer->size());
    EXPECT_ANY_THROW(serializer.deserialize(input));
}

} // namespace

/* Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved. */
#include "TemporalSortTestHarness.h"
#include "core/memory/DataInputDeserializer.h"

using namespace temporal_sort_test;

namespace {
void trigger(Harness& harness, bool rowtime)
{
    if (rowtime) {
        harness.watermark(1);
    } else {
        harness.clock.advance(1);
    }
}

void expectPayloads(const Harness& harness)
{
    ASSERT_EQ(harness.output.batches.size(), 1);
    auto* output = harness.output.batches.front().get();
    ASSERT_EQ(output->GetRowCount(), 3);
    EXPECT_EQ(harness.values(), (std::vector<int>{1, 2, 3}));
    using Strings = omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>;
    auto* strings = static_cast<Strings*>(output->Get(2));
    EXPECT_EQ(strings->GetValue(0), "short");
    EXPECT_EQ(strings->GetValue(1), std::string(3000, 'x'));
    EXPECT_EQ(strings->GetValue(2), std::string(5000, 'y'));
}
} // namespace

TEST(TemporalSortBoundaryTest, LongRowsSurviveBothOperatorsAndBackends)
{
    for (bool rowtime : {true, false}) {
        for (bool rocks : {false, true}) {
            SCOPED_TRACE(::testing::Message() << "rowtime=" << rowtime << ", rocks=" << rocks);
            // Use the selected backend for the actual state read/write path.
            Harness stored(config(rowtime), rocks);
            stored.send(
                batch({{2, 1, std::string(3000, 'x'), 2}, {1, 1, "short", 1}, {3, 1, std::string(5000, 'y'), 3}}));
            Harness restored(config(rowtime), false, false);
            stored.restoreInto(restored);
            trigger(stored, rowtime);
            trigger(restored, rowtime);
            expectPayloads(stored);
            expectPayloads(restored);
        }
    }
}

TEST(TemporalSortBoundaryTest, TimePayloadPreservesValuesAndNulls)
{
    for (bool rowtime : {true, false}) {
        for (bool rocks : {false, true}) {
            for (int precision = 0; precision <= 3; ++precision) {
                auto description = config(rowtime);
                const auto type = "TIME_WITHOUT_TIME_ZONE(" + std::to_string(precision) + ")";
                description["inputTypes"].push_back(type);
                description["outputTypes"].push_back(type);
                Harness h(description, rocks);
                auto* input = batch({{2, 1, "second", 2}, {1, 1, "first", 1}, {3, 1, "null", 3}});
                auto* times = new omniruntime::vec::Vector<int64_t>(3, omniruntime::type::OMNI_TIME_WITHOUT_TIME_ZONE);
                times->SetValue(0, 86399000);
                times->SetValue(1, 0);
                times->SetNull(2);
                input->Append(times);
                h.send(input);
                trigger(h, rowtime);
                ASSERT_EQ(h.output.batches.size(), 1);
                EXPECT_EQ(h.values(), (std::vector<int>{1, 2, 3}));
                auto* output = static_cast<omniruntime::vec::Vector<int64_t>*>(h.output.batches[0]->Get(4));
                EXPECT_EQ(output->GetValue(0), 0);
                EXPECT_EQ(output->GetValue(1), 86399000);
                EXPECT_TRUE(output->IsNull(2));
            }
        }
    }
}

TEST(TemporalSortBoundaryTest, SerializerHandlesWideRowsAndReusesGrowingBuffer)
{
    // More than 2048 bytes even without variable-length fields.
    const int fields = 300;
    BinaryRowDataSerializer serializer(fields);
    for (size_t length : {size_t(3000), size_t(3), size_t(5000), size_t(0)}) {
        std::unique_ptr<BinaryRowData> row(BinaryRowData::createBinaryRowDataWithMem(fields));
        row->setLong(0, 123);
        row->setNullAt(280);
        row->setStringView(298, std::string(length, 'z'));
        row->setLong(299, 456);
        DataOutputSerializer output(64);
        serializer.serialize(row.get(), output);
        DataInputDeserializer input(output.getData(), output.length());
        auto* restored = static_cast<BinaryRowData*>(serializer.deserialize(input));
        EXPECT_EQ(restored->getArity(), fields);
        EXPECT_EQ(restored->getSizeInBytes(), row->getSizeInBytes());
        EXPECT_EQ(*restored->getLong(0), 123);
        EXPECT_TRUE(restored->isNullAt(280));
        EXPECT_EQ(restored->getStringView(298), std::string(length, 'z'));
        EXPECT_EQ(*restored->getLong(299), 456);
        EXPECT_EQ(input.Available(), 0);
    }
}

TEST(TemporalSortBoundaryTest, SerializerRejectsInvalidAndTruncatedRows)
{
    BinaryRowDataSerializer serializer(4);
    for (int length : {-1, 0, 8, 3000}) {
        DataOutputSerializer output(64);
        output.writeInt(length);
        DataInputDeserializer input(output.getData(), output.length());
        EXPECT_THROW(serializer.deserialize(input), std::exception);
    }
}

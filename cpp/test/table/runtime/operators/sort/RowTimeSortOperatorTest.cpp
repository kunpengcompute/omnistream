/* Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved. */
#include "TemporalSortTestHarness.h"
#include <limits>
#include "core/api/common/eventtime/WatermarkStrategy.h"
#include "streaming/api/operators/source/SourceOutputWithWatermarks.h"
using namespace temporal_sort_test;

TEST(RowTimeSortOperatorTest, SortLateRowsAndCheckpointRestoreBothBackends)
{
    for (bool rocks : {false, true}) {
        Harness h(config(true), rocks);
        h.send(batch(
            {{3, 3, "Hello world", 3},
             {2, 2, "Hello", 2},
             {6, 2, "Luke", 6},
             {5, 3, "fine", 5},
             {7, 1, "first", 7},
             {9, 4, "nine", 9},
             {10, 4, "ten", 10},
             {8, 4, "eight", 8},
             {1, 1, "Hi", 2},
             {1, 1, "Hi", 1},
             {4, 3, "four", 4},
             {4, 5, "pending", 4}}));
        EXPECT_TRUE(h.output.batches.empty());
        h.watermark(4);
        EXPECT_EQ(h.values(), (std::vector<int>{1, 1, 7, 2, 6, 3, 4, 5, 8, 9, 10}));
        EXPECT_EQ(h.values(3), (std::vector<int>{2, 1, 7, 2, 6, 3, 4, 5, 8, 9, 10}));
        ASSERT_EQ(h.output.batches.size(), 4);
        EXPECT_EQ(h.output.events.back(), "wm:4");
        Harness restored(config(true), false, false);
        h.restoreInto(restored);
        restored.send(batch({{5, 3, "late", 6}}));
        restored.watermark(5);
        EXPECT_EQ(restored.values(), (std::vector<int>{4}));
        EXPECT_EQ(restored.output.events, (std::vector<std::string>{"batch", "wm:5"}));
        restored.watermark(11);
        restored.watermark(12);
        EXPECT_EQ(restored.output.batches.size(), 1);
    }
}

TEST(RowTimeSortOperatorTest, TimeOnlyKeepsArrivalOrderAndSkipsHoles)
{
    Harness h(config(true, {}, {}, {}));
    h.send(batch({{3, 3, "c", 3}, {2, 1, "a", 2}, {1, 1, "b", 1}, {4, 5, "d", 4}}));
    h.watermark(9);
    EXPECT_EQ(h.values(), (std::vector<int>{2, 1, 3, 4}));
    EXPECT_EQ(h.output.batches.size(), 3);
    EXPECT_EQ(h.output.events.back(), "wm:9");
}

TEST(RowTimeSortOperatorTest, WatermarkBeforeDataDoesNotActAsLastTrigger)
{
    Harness h(config(true));
    h.watermark(5);
    h.send(batch({{1, 3, "a", 0}}));
    EXPECT_TRUE(h.output.batches.empty());
    h.watermark(4);
    EXPECT_EQ(h.values(), (std::vector<int>{1}));
}

TEST(RowTimeSortOperatorTest, AbsentLastTriggerSurvivesRecoveryBothBackends)
{
    for (bool rocks : {false, true}) {
        SCOPED_TRACE(::testing::Message() << "rocks=" << rocks);
        Harness stored(config(true), rocks);
        stored.send(batch({{1, 1, "pending", 0}}));
        Harness restored(config(true), false, false);
        stored.restoreInto(restored);
        restored.send(batch({{2, -1, "before first trigger", 1}, {3, 0, "zero", 2}}));
        restored.watermark(0);
        EXPECT_EQ(restored.values(), (std::vector<int>{2, 3}));
        restored.watermark(1);
        EXPECT_EQ(restored.values(), (std::vector<int>{2, 3, 1}));
    }
}

TEST(RowTimeSortOperatorTest, LastTriggerPreservesNegativeZeroAndMaxLongBothBackends)
{
    for (bool rocks : {false, true}) {
        for (int64_t time : {int64_t(-1), int64_t(0), std::numeric_limits<int64_t>::max()}) {
            SCOPED_TRACE(::testing::Message() << "rocks=" << rocks << ", time=" << time);
            Harness stored(config(true), rocks);
            stored.send(batch({{1, time, "first", 0}}));
            stored.watermark(time);
            ASSERT_EQ(stored.values(), (std::vector<int>{1}));
            // Check a live cached value and then the checkpoint-restored value.
            stored.send(batch({{2, time, "late before recovery", 1}}));
            stored.watermark(time);
            EXPECT_EQ(stored.values(), (std::vector<int>{1}));
            Harness restored(config(true), false, false);
            stored.restoreInto(restored);
            restored.send(batch({{3, time, "late after recovery", 2}}));
            restored.watermark(time);
            EXPECT_TRUE(restored.values().empty());
        }
    }
}

TEST(RowTimeSortOperatorTest, MultiColumnDescendingAndNullPlacement)
{
    for (bool nullsLast : {false, true}) {
        Harness h(config(true, {0, 3}, {true, false}, {nullsLast, true}));
        h.send(batch({{1, 7, "a", 1}, {1, 7, "b", 3}, {2, 7, "c", 0}, {std::nullopt, 7, "n", 0}}));
        h.watermark(7);
        EXPECT_EQ(h.values(3), nullsLast ? (std::vector<int>{3, 1, 0, 0}) : (std::vector<int>{0, 3, 1, 0}));
        auto* b = h.output.batches.front().get();
        EXPECT_TRUE(b->Get(0)->IsNull(nullsLast ? 3 : 0));
    }
}

TEST(RowTimeSortOperatorTest, WrongTimerCallbackThrows)
{
    Harness h(config(true));
    EXPECT_THROW(h.op->onProcessingTime(nullptr), std::logic_error);
}

namespace {
class CapturedWatermark : public WatermarkOutput {
public:
    int64_t value = INT64_MIN;
    void emitWatermark(Watermark* watermark) override
    {
        value = watermark->getTimestamp();
    }
};
} // namespace

TEST(TemporalSortWatermarkTest, SqlExpressionIncludesExactBucketBoundary)
{
    auto strategy = WatermarkStrategy::ForBoundedOutOfOrderness(1, 96, true);
    std::unique_ptr<WatermarkGenerator> generator(strategy->CreateWatermarkGenerator());
    CapturedWatermark output;
    generator->OnPeriodicEmit(&output);
    EXPECT_EQ(output.value, INT64_MIN);
    generator->OnEvent(nullptr, 100, &output);
    generator->OnPeriodicEmit(&output);
    EXPECT_EQ(output.value, 4);
    generator->OnEvent(nullptr, 99, &output);
    generator->OnPeriodicEmit(&output);
    EXPECT_EQ(output.value, 4);
}

TEST(TemporalSortWatermarkTest, DataStreamBoundedKeepsExclusiveTimestamp)
{
    auto strategy = WatermarkStrategy::ForBoundedOutOfOrderness(1, 96);
    std::unique_ptr<WatermarkGenerator> generator(strategy->CreateWatermarkGenerator());
    CapturedWatermark output;
    generator->OnEvent(nullptr, 100, &output);
    generator->OnPeriodicEmit(&output);
    EXPECT_EQ(output.value, 3);
}

TEST(TemporalSortWatermarkTest, SqlZeroDelayIncludesZeroAndNegativeTimestamps)
{
    auto strategy = WatermarkStrategy::ForBoundedOutOfOrderness(1, 0, true);
    std::unique_ptr<WatermarkGenerator> generator(strategy->CreateWatermarkGenerator());
    CapturedWatermark output;
    generator->OnPeriodicEmit(&output);
    EXPECT_EQ(output.value, INT64_MIN);
    generator->OnEvent(nullptr, -1, &output);
    generator->OnPeriodicEmit(&output);
    EXPECT_EQ(output.value, -1);
    generator->OnEvent(nullptr, 0, &output);
    generator->OnPeriodicEmit(&output);
    EXPECT_EQ(output.value, 0);
}

namespace {
class SourceToTemporalSort : public omnistream::OmniPushingAsyncDataInput::OmniDataOutput, public WatermarkOutput {
public:
    explicit SourceToTemporalSort(Harness& harness) : harness_(harness)
    {
    }
    void emitRecord(StreamRecord* record) override
    {
        harness_.send(static_cast<omnistream::VectorBatch*>(record->getValue()));
    }
    void emitWatermark(Watermark* watermark) override
    {
        lastWatermark = watermark->getTimestamp();
        harness_.watermark(lastWatermark);
    }
    void emitWatermarkStatus(WatermarkStatus*) override
    {
    }
    int64_t lastWatermark = INT64_MIN;

private:
    Harness& harness_;
};

std::unique_ptr<SourceOutputWithWatermarks> sourceFor(
    SourceToTemporalSort& output, RecordTimestampAssigner& assigner, long interval = 100)
{
    auto strategy = WatermarkStrategy::ForBoundedOutOfOrderness(1, 10, true);
    return std::unique_ptr<SourceOutputWithWatermarks>(SourceOutputWithWatermarks::createWithSeparateOutputs(
        &output, &output, &output, &assigner, strategy->CreateWatermarkGenerator(), interval));
}
} // namespace

TEST(TemporalSortWatermarkTest, NegativeSourceBatchesDoNotMakeValidRowsLate)
{
    for (bool rocks : {false, true}) {
        SCOPED_TRACE(::testing::Message() << "rocks=" << rocks);
        Harness h(config(true), rocks);
        SourceToTemporalSort output(h);
        RecordTimestampAssigner assigner(1);
        auto source = sourceFor(output, assigner);
        source->Collect(batch({{1, -200, "first", 1}, {2, -100, "pending", 2}}));
        source->EmitPeriodicWatermark();
        EXPECT_EQ(output.lastWatermark, -110);
        EXPECT_EQ(h.values(), (std::vector<int>{1}));
        source->Collect(batch({{3, -150, "still valid", 3}}));
        source->EmitPeriodicWatermark();
        EXPECT_EQ(output.lastWatermark, -110);
        source->Collect(batch({{4, 20000, "advance", 4}}));
        source->EmitPeriodicWatermark();
        EXPECT_EQ(h.values(), (std::vector<int>{1, 3, 2}));
    }
}

TEST(TemporalSortWatermarkTest, NegativeTrailingSliceKeepsValidLateRowsBothBackends)
{
    for (bool rocks : {false, true}) {
        Harness h(config(true), rocks);
        SourceToTemporalSort output(h);
        RecordTimestampAssigner assigner(1);
        auto source = sourceFor(output, assigner, 50);
        source->Collect(batch({{1, -300, "first", 1}, {2, -200, "second", 2}, {3, -150, "pending", 3}}));
        source->EmitPeriodicWatermark();
        EXPECT_EQ(output.lastWatermark, -160);
        EXPECT_EQ(h.values(), (std::vector<int>{1, 2}));
        source->Collect(batch({{4, -175, "still valid", 4}}));
        source->EmitPeriodicWatermark();
        EXPECT_EQ(output.lastWatermark, -160);
        source->Collect(batch({{5, 100, "advance", 5}}));
        source->EmitPeriodicWatermark();
        EXPECT_EQ(h.values(), (std::vector<int>{1, 2, 4, 3}));
    }
}

TEST(TemporalSortWatermarkTest, NonPositiveSourceBatchRetainsZeroBothBackends)
{
    for (bool rocks : {false, true}) {
        Harness h(config(true), rocks);
        SourceToTemporalSort output(h);
        RecordTimestampAssigner assigner(1);
        auto source = sourceFor(output, assigner);
        source->Collect(batch({{1, -200, "negative", 1}, {2, -100, "negative", 2}, {3, 0, "zero", 3}}));
        source->EmitPeriodicWatermark();
        EXPECT_EQ(output.lastWatermark, -10);
        EXPECT_EQ(h.values(), (std::vector<int>{1, 2}));
        source->Collect(batch({{4, 100, "advance", 4}}));
        source->EmitPeriodicWatermark();
        EXPECT_EQ(h.values(), (std::vector<int>{1, 2, 3}));
    }
}

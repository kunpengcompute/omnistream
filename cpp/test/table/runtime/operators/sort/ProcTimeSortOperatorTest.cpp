/* Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved. */
#include "TemporalSortTestHarness.h"
using namespace temporal_sort_test;

TEST(ProcTimeSortOperatorTest, OneMillisecondWindowsAndWatermarkBothBackends)
{
    for (bool rocks : {false, true}) {
        Harness h(config(false), rocks);
        h.send(batch({{3, 3, "a", 3}, {2, 2, "b", 2}, {6, 2, "c", 6}, {5, 3, "d", 5}, {7, 1, "e", 7}, {9, 4, "f", 9}}));
        h.watermark(10);
        EXPECT_TRUE(h.output.batches.empty());
        EXPECT_EQ(h.output.events, (std::vector<std::string>{"wm:10"}));
        h.clock.advance(1);
        EXPECT_EQ(h.values(), (std::vector<int>{2, 3, 5, 6, 7, 9}));
        h.send(batch({{8, 0, "later", 8}, {1, 0, "later", 1}}));
        h.clock.advance(2);
        ASSERT_EQ(h.output.batches.size(), 2);
        EXPECT_EQ(h.values(), (std::vector<int>{2, 3, 5, 6, 7, 9, 1, 8}));
    }
}

TEST(ProcTimeSortOperatorTest, RestoredTimersFlushOldAndNewRowsOnce)
{
    for (bool rocks : {false, true}) {
        Harness h(config(false), rocks);
        h.clock.now = 1;
        h.send(batch(
            {{10, 4, "ten", 10},
             {8, 4, "eight", 8},
             {1, 1, "Hi", 2},
             {1, 1, "Hi", 1},
             {4, 3, "four", 3},
             {4, 5, "four", 5}}));
        Harness restored(config(false), false, false);
        h.restoreInto(restored);
        restored.send(batch({{5, 3, "new", 6}}));
        restored.clock.advance(1);
        EXPECT_EQ(restored.values(), (std::vector<int>{1, 1, 4, 4, 5, 8, 10}));
        EXPECT_EQ(restored.values(3), (std::vector<int>{2, 1, 3, 5, 6, 8, 10}));
        restored.clock.advance(2);
        EXPECT_EQ(restored.output.batches.size(), 1);
    }
}

TEST(ProcTimeSortOperatorTest, StableDescendingNullsAndMultipleKeys)
{
    Harness h(config(false, {0, 3}, {false, true}, {true, true}));
    h.send(batch({{1, 0, "a", 2}, {2, 0, "b", 1}, {2, 0, "c", 1}, {std::nullopt, 0, "n", 4}}));
    h.clock.advance(1);
    EXPECT_EQ(h.values(3), (std::vector<int>{1, 1, 2, 4}));
    ASSERT_EQ(h.output.batches.size(), 1);
    EXPECT_TRUE(h.output.batches[0]->Get(0)->IsNull(3));
    auto* strings = static_cast<omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>*>(
        h.output.batches[0]->Get(2));
    EXPECT_EQ(strings->GetValue(0), "b");
    EXPECT_EQ(strings->GetValue(1), "c");
}

TEST(ProcTimeSortOperatorTest, StringAndLongSecondaryKeys)
{
    for (int field : {1, 2}) {
        Harness h(config(false, {field}, {true}, {true}));
        h.send(batch({{1, 10, "b", 1}, {2, 2, "a", 2}}));
        h.clock.advance(1);
        EXPECT_EQ(h.values(), (std::vector<int>{2, 1}));
    }
}

TEST(ProcTimeSortOperatorTest, RejectEmptySecondaryAndWrongCallback)
{
    Capture output;
    EXPECT_THROW(ProcTimeSortOperator(config(false, {}, {}, {}), &output), std::invalid_argument);
    Harness h(config(false));
    EXPECT_THROW(h.op->onEventTime(nullptr), std::logic_error);
}

TEST(ProcTimeSortOperatorTest, MillisecondTimestampSecondaryTypes)
{
    // Both timestamp variants use millisecond values, including after state serialization.
    for (const std::string type : {"TIMESTAMP_WITHOUT_TIME_ZONE(3)", "TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)"}) {
        auto description = config(false, {1}, {true}, {true});
        description["inputTypes"][1] = type;
        description["outputTypes"][1] = type;
        Harness h(description);
        h.send(batch({{1, 1000, "later", 1}, {2, 500, "earlier", 2}}));
        h.clock.advance(1);
        EXPECT_EQ(h.values(), (std::vector<int>{2, 1}));
    }
}

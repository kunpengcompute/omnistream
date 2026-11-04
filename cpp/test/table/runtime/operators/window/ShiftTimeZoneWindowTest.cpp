/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

#include <ctime>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include "OmniOperatorJIT/core/test/util/test_util.h"
#include "table/data/vectorbatch/VectorBatch.h"
#include "table/runtime/operators/window/slicing/SliceAssigners.h"
#include "table/utils/TimeWindowUtil.h"

namespace {

constexpr int64_t kShanghaiEpochMillis = 1704067205388L;
constexpr int64_t kUtcWallClockMillis = 1704096005388L;
constexpr int64_t kHourMillis = 3600000L;
constexpr int64_t kShanghaiOffsetMillis = 8L * kHourMillis;

int64_t ExpectedSliceEndWithoutShift()
{
    return TimeWindow1::getWindowStartWithOffset(kShanghaiEpochMillis, 0, kHourMillis) + kHourMillis;
}

int64_t ExpectedSliceEndWithShanghaiShift()
{
    return TimeWindow1::getWindowStartWithOffset(kUtcWallClockMillis, 0, kHourMillis) + kHourMillis;
}

nlohmann::json MakeHourlyTumbleDescription(const char* shiftTimeZone)
{
    nlohmann::json description = {
        {"window", "TUMBLE(size=[3600 s], offset=[0 s])"},
        {"windowSize", kHourMillis},
        {"windowOffset", 0},
        {"timeAttributeIndex", 0},
        {"inputTypes", {"TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)"}},
        {"outputTypes", {"BIGINT"}},
        {"grouping", nlohmann::json::array()}};
    if (shiftTimeZone != nullptr) {
        description["shiftTimeZone"] = shiftTimeZone;
    }
    return description;
}

omnistream::VectorBatch* CreateSingleTimestampBatch(int64_t epochMillis)
{
    auto* batch = new omnistream::VectorBatch(1);
    batch->Append(omniruntime::TestUtil::CreateVector<int64_t>(1, &epochMillis));
    return batch;
}

int64_t AssignSliceEnd(SliceAssigner* assigner, int64_t epochMillis)
{
    omnistream::VectorBatch* batch = CreateSingleTimestampBatch(epochMillis);
    ClockService clock;
    const int64_t sliceEnd = assigner->assignSliceEnd(batch, 0, &clock);
    delete batch;
    return sliceEnd;
}

} // namespace

TEST(ShiftTimeZoneWindowTest, ResolveShiftTimeZoneDefaultsToUtcWhenMissing)
{
    SliceAssigner* assigner = AssignerAtt::createSliceAssigner(MakeHourlyTumbleDescription(nullptr));
    ASSERT_NE(assigner, nullptr);
    EXPECT_EQ(ResolveShiftTimeZoneId(assigner), "UTC");
    delete assigner;
}

TEST(ShiftTimeZoneWindowTest, ResolveShiftTimeZoneReadsAsiaShanghaiFromJson)
{
    SliceAssigner* assigner = AssignerAtt::createSliceAssigner(MakeHourlyTumbleDescription("Asia/Shanghai"));
    ASSERT_NE(assigner, nullptr);
    EXPECT_EQ(ResolveShiftTimeZoneId(assigner), "Asia/Shanghai");
    delete assigner;
}

TEST(ShiftTimeZoneWindowTest, ResolveShiftTimeZoneExplicitUtcMatchesMissingField)
{
    SliceAssigner* withoutShift = AssignerAtt::createSliceAssigner(MakeHourlyTumbleDescription(nullptr));
    SliceAssigner* withUtc = AssignerAtt::createSliceAssigner(MakeHourlyTumbleDescription("UTC"));
    ASSERT_NE(withoutShift, nullptr);
    ASSERT_NE(withUtc, nullptr);
    EXPECT_EQ(ResolveShiftTimeZoneId(withoutShift), ResolveShiftTimeZoneId(withUtc));
    EXPECT_EQ(AssignSliceEnd(withoutShift, kShanghaiEpochMillis), AssignSliceEnd(withUtc, kShanghaiEpochMillis));
    delete withoutShift;
    delete withUtc;
}

TEST(ShiftTimeZoneWindowTest, TumbleAssignSliceEndWithoutShiftTimezone)
{
    SliceAssigner* assigner = AssignerAtt::createSliceAssigner(MakeHourlyTumbleDescription(nullptr));
    ASSERT_NE(assigner, nullptr);
    EXPECT_EQ(AssignSliceEnd(assigner, kShanghaiEpochMillis), ExpectedSliceEndWithoutShift());
    delete assigner;
}

TEST(ShiftTimeZoneWindowTest, TumbleAssignSliceEndWithAsiaShanghai)
{
    SliceAssigner* assigner = AssignerAtt::createSliceAssigner(MakeHourlyTumbleDescription("Asia/Shanghai"));
    ASSERT_NE(assigner, nullptr);
    EXPECT_EQ(AssignSliceEnd(assigner, kShanghaiEpochMillis), ExpectedSliceEndWithShanghaiShift());
    delete assigner;
}

TEST(ShiftTimeZoneWindowTest, TumbleAssignSliceEndShiftedAndUnshiftedDifferByEightHours)
{
    SliceAssigner* utcAssigner = AssignerAtt::createSliceAssigner(MakeHourlyTumbleDescription("UTC"));
    SliceAssigner* shanghaiAssigner = AssignerAtt::createSliceAssigner(MakeHourlyTumbleDescription("Asia/Shanghai"));
    ASSERT_NE(utcAssigner, nullptr);
    ASSERT_NE(shanghaiAssigner, nullptr);

    const int64_t utcSliceEnd = AssignSliceEnd(utcAssigner, kShanghaiEpochMillis);
    const int64_t shanghaiSliceEnd = AssignSliceEnd(shanghaiAssigner, kShanghaiEpochMillis);
    EXPECT_EQ(shanghaiSliceEnd - utcSliceEnd, kShanghaiOffsetMillis);

    delete utcAssigner;
    delete shanghaiAssigner;
}

TEST(ShiftTimeZoneWindowTest, IsWindowFiredWithoutShiftTimezone)
{
    const int64_t windowEnd = ExpectedSliceEndWithoutShift();
    const int64_t triggerTime = TimeWindowUtil::toEpochMillsForTimer(windowEnd - 1, "UTC");
    EXPECT_EQ(triggerTime, windowEnd - 1);
    EXPECT_FALSE(TimeWindowUtil::isWindowFired(windowEnd, triggerTime - 1, "UTC"));
    EXPECT_TRUE(TimeWindowUtil::isWindowFired(windowEnd, triggerTime, "UTC"));
}

TEST(ShiftTimeZoneWindowTest, IsWindowFiredWithAsiaShanghai)
{
    const int64_t windowEnd = ExpectedSliceEndWithShanghaiShift();
    const int64_t triggerTime = TimeWindowUtil::toEpochMillsForTimer(windowEnd - 1, "Asia/Shanghai");
    EXPECT_EQ(triggerTime, 1704070799999L);
    EXPECT_FALSE(TimeWindowUtil::isWindowFired(windowEnd, triggerTime - 1, "Asia/Shanghai"));
    EXPECT_TRUE(TimeWindowUtil::isWindowFired(windowEnd, triggerTime, "Asia/Shanghai"));
}

TEST(ShiftTimeZoneWindowTest, WindowJoinTimerRegistrationWithoutShiftTimezone)
{
    const int64_t windowEnd = 10000L;
    EXPECT_EQ(TimeWindowUtil::toEpochMillsForTimer(windowEnd - 1, "UTC"), windowEnd - 1);
}

TEST(ShiftTimeZoneWindowTest, WindowJoinTimerRegistrationWithAsiaShanghai)
{
    const int64_t windowEnd = ExpectedSliceEndWithShanghaiShift();
    EXPECT_EQ(TimeWindowUtil::toEpochMillsForTimer(windowEnd - 1, "Asia/Shanghai"), 1704070799999L);
}

TEST(ShiftTimeZoneWindowTest, WindowJoinLateDetectionWithoutShiftTimezone)
{
    const int64_t windowEnd = 10000L;
    const int64_t triggerTime = TimeWindowUtil::toEpochMillsForTimer(windowEnd - 1, "UTC");
    EXPECT_FALSE(TimeWindowUtil::isWindowFired(windowEnd, triggerTime - 1, "UTC"));
    EXPECT_TRUE(TimeWindowUtil::isWindowFired(windowEnd, triggerTime, "UTC"));
}

TEST(ShiftTimeZoneWindowTest, TimeConversionWithoutShiftTimezone)
{
    EXPECT_EQ(TimeWindowUtil::toUtcTimestampMills(kShanghaiEpochMillis, "UTC"), kShanghaiEpochMillis);
    EXPECT_EQ(TimeWindowUtil::toUtcTimestampMills(kShanghaiEpochMillis, ""), kShanghaiEpochMillis);
    EXPECT_EQ(TimeWindowUtil::toEpochMills(kShanghaiEpochMillis, "UTC"), kShanghaiEpochMillis);
    EXPECT_EQ(
        TimeWindowUtil::toCleanupTimerMills(ExpectedSliceEndWithoutShift() - 1, 0, "UTC"),
        ExpectedSliceEndWithoutShift() - 1);
}

TEST(ShiftTimeZoneWindowTest, IsWindowFiredTwoArgMatchesUtcThreeArg)
{
    const int64_t windowEnd = ExpectedSliceEndWithoutShift();
    const int64_t triggerTime = windowEnd - 1;
    EXPECT_EQ(
        TimeWindowUtil::isWindowFired(windowEnd, triggerTime - 1),
        TimeWindowUtil::isWindowFired(windowEnd, triggerTime - 1, "UTC"));
    EXPECT_EQ(
        TimeWindowUtil::isWindowFired(windowEnd, triggerTime),
        TimeWindowUtil::isWindowFired(windowEnd, triggerTime, "UTC"));
}

TEST(ShiftTimeZoneWindowTest, WindowJoinLateDetectionWithAsiaShanghai)
{
    const int64_t windowEnd = ExpectedSliceEndWithShanghaiShift();
    const int64_t triggerTime = TimeWindowUtil::toEpochMillsForTimer(windowEnd - 1, "Asia/Shanghai");
    EXPECT_FALSE(TimeWindowUtil::isWindowFired(windowEnd, triggerTime - 1, "Asia/Shanghai"));
    EXPECT_TRUE(TimeWindowUtil::isWindowFired(windowEnd, triggerTime, "Asia/Shanghai"));
}

// Epoch millis of a UTC wall-clock label, e.g. label "2021-03-14T02:00:00" for the local
// wall-clock 02:00:00 in the shift timezone. timegm interprets the fields as UTC regardless
// of the process TZ, so this is independent of the current TZ environment.
int64_t UtcLabelMillis(int year, int month, int day, int hour, int minute, int second, int millis)
{
    struct tm t{};
    t.tm_year = year - 1900;
    t.tm_mon = month - 1;
    t.tm_mday = day;
    t.tm_hour = hour;
    t.tm_min = minute;
    t.tm_sec = second;
    return timegm(&t) * 1000LL + millis;
}

// Expected values mirror Flink TimeWindowUtilTest#testDaylightSaving (America/Los_Angeles).
// America/Los_Angeles spring-forward 2021-03-14 02:00 local is skipped (PST -> PDT): the
// labels 02:00..02:59 have no valid epoch, so the timer must fire at 03:00 PDT (10:00 UTC)
// the moment the skipped hour has passed.
TEST(ShiftTimeZoneWindowTest, ToEpochMillsForTimerSpringForwardLosAngeles)
{
    const std::string tz = "America/Los_Angeles";
    EXPECT_EQ(TimeWindowUtil::toEpochMillsForTimer(UtcLabelMillis(2021, 3, 14, 0, 0, 0, 0), tz), 1615708800000L);
    EXPECT_EQ(TimeWindowUtil::toEpochMillsForTimer(UtcLabelMillis(2021, 3, 14, 1, 0, 0, 0), tz), 1615712400000L);
    EXPECT_EQ(TimeWindowUtil::toEpochMillsForTimer(UtcLabelMillis(2021, 3, 14, 2, 0, 0, 0), tz), 1615716000000L);
    EXPECT_EQ(TimeWindowUtil::toEpochMillsForTimer(UtcLabelMillis(2021, 3, 14, 2, 30, 0, 0), tz), 1615716000000L);
    EXPECT_EQ(TimeWindowUtil::toEpochMillsForTimer(UtcLabelMillis(2021, 3, 14, 2, 59, 59, 0), tz), 1615716000000L);
    EXPECT_EQ(TimeWindowUtil::toEpochMillsForTimer(UtcLabelMillis(2021, 3, 14, 3, 0, 0, 0), tz), 1615716000000L);
    EXPECT_EQ(TimeWindowUtil::toEpochMillsForTimer(UtcLabelMillis(2021, 3, 14, 3, 30, 0, 0), tz), 1615717800000L);
    EXPECT_EQ(TimeWindowUtil::toEpochMillsForTimer(UtcLabelMillis(2021, 3, 14, 3, 59, 59, 0), tz), 1615719599000L);
}

// America/Los_Angeles fall-back 2021-11-07 01:00 local occurs twice (PDT then PST). The
// timer must register at the second/later occurrence so that data of both repeated hours is
// collected before the window fires.
TEST(ShiftTimeZoneWindowTest, ToEpochMillsForTimerFallBackLosAngeles)
{
    const std::string tz = "America/Los_Angeles";
    EXPECT_EQ(TimeWindowUtil::toEpochMillsForTimer(UtcLabelMillis(2021, 11, 7, 0, 0, 0, 0), tz), 1636268400000L);
    EXPECT_EQ(TimeWindowUtil::toEpochMillsForTimer(UtcLabelMillis(2021, 11, 7, 0, 0, 1, 0), tz), 1636268401000L);
    EXPECT_EQ(TimeWindowUtil::toEpochMillsForTimer(UtcLabelMillis(2021, 11, 7, 1, 0, 0, 0), tz), 1636275600000L);
    EXPECT_EQ(TimeWindowUtil::toEpochMillsForTimer(UtcLabelMillis(2021, 11, 7, 1, 59, 59, 0), tz), 1636279199000L);
    EXPECT_EQ(TimeWindowUtil::toEpochMillsForTimer(UtcLabelMillis(2021, 11, 7, 2, 0, 0, 0), tz), 1636279200000L);
    EXPECT_EQ(TimeWindowUtil::toEpochMillsForTimer(UtcLabelMillis(2021, 11, 7, 2, 0, 1, 0), tz), 1636279201000L);
}

// A window ending at the shifted 2021-03-14 03:00 (the first valid hour after the LA gap)
// must fire at 03:00 PDT = 1615716000000, i.e. immediately once the skipped hour has passed.
// The naive libc mktime normalization would instead register ~10:59:59.999Z and fire about
// one hour late.
TEST(ShiftTimeZoneWindowTest, IsWindowFiredAcrossSkippedHour)
{
    const int64_t windowEnd = UtcLabelMillis(2021, 3, 14, 3, 0, 0, 0);
    const int64_t triggerTime = TimeWindowUtil::toEpochMillsForTimer(windowEnd - 1, "America/Los_Angeles");
    EXPECT_EQ(triggerTime, 1615716000000L);
    EXPECT_FALSE(TimeWindowUtil::isWindowFired(windowEnd, triggerTime - 1, "America/Los_Angeles"));
    EXPECT_TRUE(TimeWindowUtil::isWindowFired(windowEnd, triggerTime, "America/Los_Angeles"));
}

// A window ending at the shifted 2021-11-07 02:00 (right after the LA repeated hour) must
// fire only after BOTH occurrences of local 01:00 have passed, i.e. at 1636279199999
// (09:59:59.999Z, end of the second 01:00 hour). At 1636275599999 (end of the first 01:00
// hour) the window must NOT be considered fired, otherwise the second hour's rows would be
// wrongly dropped as late.
TEST(ShiftTimeZoneWindowTest, IsWindowFiredAfterFallBackOverlap)
{
    const int64_t windowEnd = UtcLabelMillis(2021, 11, 7, 2, 0, 0, 0);
    const int64_t triggerTime = TimeWindowUtil::toEpochMillsForTimer(windowEnd - 1, "America/Los_Angeles");
    EXPECT_EQ(triggerTime, 1636279199999L);
    EXPECT_FALSE(TimeWindowUtil::isWindowFired(windowEnd, 1636275599999L, "America/Los_Angeles"));
    EXPECT_FALSE(TimeWindowUtil::isWindowFired(windowEnd, triggerTime - 1, "America/Los_Angeles"));
    EXPECT_TRUE(TimeWindowUtil::isWindowFired(windowEnd, triggerTime, "America/Los_Angeles"));
}

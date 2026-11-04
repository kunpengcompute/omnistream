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

#include "table/utils/TimeWindowUtil.h"

#include <cstdint>
#include <stdexcept>

#include "type/tz/TimeZoneMap.h"

namespace {
constexpr int64_t MILLIS_PER_HOUR = 60LL * 60LL * 1000LL;

bool IsUtcTimeZone(const std::string& shiftTimeZone)
{
    return shiftTimeZone.empty() || shiftTimeZone == "UTC" || shiftTimeZone == "Z";
}

bool HasFixedOffsetFastPath(const std::string& shiftTimeZone, int64_t& offsetMillis)
{
    if (shiftTimeZone == "Asia/Shanghai" || shiftTimeZone == "GMT+08:00") {
        offsetMillis = 8 * MILLIS_PER_HOUR;
        return true;
    }
    if (shiftTimeZone == "Etc/GMT-8") {
        offsetMillis = 8 * MILLIS_PER_HOUR;
        return true;
    }
    if (shiftTimeZone == "Etc/GMT+8") {
        offsetMillis = -8 * MILLIS_PER_HOUR;
        return true;
    }
    return false;
}

// Resolves the shift timezone in the IANA timezone database. Throws a clear error
// when the timezone cannot be resolved instead of silently producing wrong epochs
// which would mis-fire the window timers.
const omniruntime::tz::TimeZone* ResolveShiftTimeZone(const std::string& shiftTimeZone)
{
    const omniruntime::tz::TimeZone* tz = omniruntime::tz::locateZone(shiftTimeZone, false);
    if (tz == nullptr) {
        throw std::runtime_error("Unknown shift time zone: " + shiftTimeZone);
    }
    return tz;
}

// Converts a "utc timestamp" (a local wall-clock label represented as if it were
// UTC) to the real epoch millis. It mirrors java.time.LocalDateTime.atZone(ZoneId):
// for unique local times the zone offset is applied; for spring-forward gaps the
// pre-transition offset is used; for fall-back overlaps the earlier occurrence is
// used. This matches the tzdb `to_sys(choose::earliest)` behavior (local - first
// offset in every case).
int64_t ToEpochMillsInShiftZone(const omniruntime::tz::TimeZone* tz, int64_t utcTimestampMills)
{
    return tz->to_sys(omniruntime::tz::TimeZone::milliseconds{utcTimestampMills},
        omniruntime::tz::TimeZone::TChoose::kEarliest)
        .count();
}
} // namespace

int64_t TimeWindowUtil::toUtcTimestampMills(int64_t epochMills, const std::string& shiftTimeZone)
{
    if (IsUtcTimeZone(shiftTimeZone) || epochMills == INT64_MAX) {
        return epochMills;
    }

    int64_t fixedOffsetMillis = 0;
    if (HasFixedOffsetFastPath(shiftTimeZone, fixedOffsetMillis)) {
        return epochMills + fixedOffsetMillis;
    }

    const omniruntime::tz::TimeZone* tz = ResolveShiftTimeZone(shiftTimeZone);
    return tz->to_local(omniruntime::tz::TimeZone::milliseconds{epochMills}).count();
}

int64_t TimeWindowUtil::toEpochMills(int64_t utcTimestampMills, const std::string& shiftTimeZone)
{
    if (IsUtcTimeZone(shiftTimeZone) || utcTimestampMills == INT64_MAX) {
        return utcTimestampMills;
    }

    int64_t fixedOffsetMillis = 0;
    if (HasFixedOffsetFastPath(shiftTimeZone, fixedOffsetMillis)) {
        return utcTimestampMills - fixedOffsetMillis;
    }

    const omniruntime::tz::TimeZone* tz = ResolveShiftTimeZone(shiftTimeZone);
    return ToEpochMillsInShiftZone(tz, utcTimestampMills);
}

int64_t TimeWindowUtil::toEpochMillsForTimer(int64_t utcTimestampMills, const std::string& shiftTimeZone)
{
    if (IsUtcTimeZone(shiftTimeZone) || utcTimestampMills == INT64_MAX) {
        return utcTimestampMills;
    }

    int64_t fixedOffsetMillis = 0;
    if (HasFixedOffsetFastPath(shiftTimeZone, fixedOffsetMillis)) {
        return utcTimestampMills - fixedOffsetMillis;
    }

    const omniruntime::tz::TimeZone* tz = ResolveShiftTimeZone(shiftTimeZone);

    // Mirrors Flink TimeWindowUtil#toEpochMillsForTimer: probe the labels one hour
    // apart to handle daylight saving transitions.
    //  - t1 == t2 means the local label falls in a spring-forward skipped hour, so
    //    the timer must fire at the moment the gap has passed, i.e. the gap start
    //    (the top of the hour in UTC).
    //  - t2 - t1 > 1h means the local label falls in a fall-back repeated hour, so
    //    the timer must fire after the later occurrence to collect both hours.
    const int64_t t1 = ToEpochMillsInShiftZone(tz, utcTimestampMills);
    if (utcTimestampMills > INT64_MAX - MILLIS_PER_HOUR) {
        return t1;
    }
    const int64_t t2 = ToEpochMillsInShiftZone(tz, utcTimestampMills + MILLIS_PER_HOUR);
    if (t1 == t2) {
        return t1 - t1 % MILLIS_PER_HOUR;
    }
    if (t2 - t1 > MILLIS_PER_HOUR) {
        return t1 + MILLIS_PER_HOUR;
    }
    return t1;
}

int64_t TimeWindowUtil::toCleanupTimerMills(
    int64_t windowMaxTimestamp, int64_t allowedLateness, const std::string& shiftTimeZone)
{
    if (windowMaxTimestamp == INT64_MAX) {
        return INT64_MAX;
    }
    const int64_t cleanupUtcTimestamp = windowMaxTimestamp + allowedLateness;
    if (cleanupUtcTimestamp < windowMaxTimestamp) {
        return INT64_MAX;
    }
    return toEpochMillsForTimer(cleanupUtcTimestamp, shiftTimeZone);
}

bool TimeWindowUtil::isWindowFired(int64_t windowEnd, int64_t currentProgress, const std::string& shiftTimeZone)
{
    if (windowEnd == LONG_MAX) {
        return false;
    }
    const int64_t windowTriggerTime = toEpochMillsForTimer(windowEnd - 1, shiftTimeZone);
    return currentProgress >= windowTriggerTime;
}

bool TimeWindowUtil::isWindowFired(int64_t windowEnd, int64_t currentProgress)
{
    if (windowEnd == LONG_MAX) {
        return false;
    }
    return currentProgress >= windowEnd - 1;
}

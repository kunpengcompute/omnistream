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

#include "table/runtime/operators/join/window/EmptyKeyWindowTimerCache.h"
#include <gtest/gtest.h>
#include <set>
#include <stdexcept>

TEST(EmptyKeyWindowTimerCacheTest, RegistersOncePerWindowAndAllowsRegistrationAfterFire)
{
    EmptyKeyWindowTimerCache cache;
    int calls = 0;
    auto add = [&] { ++calls; };
    for (int i = 0; i < 10000; ++i) cache.registerTimer(10, true, add);
    cache.registerTimer(20, true, add);
    EXPECT_EQ(calls, 2);
    cache.onTimer(10);
    cache.registerTimer(20, true, add);
    EXPECT_EQ(calls, 2);
    cache.registerTimer(10, true, add);
    EXPECT_EQ(calls, 3);
}

TEST(EmptyKeyWindowTimerCacheTest, KeyedCallsAlwaysDelegate)
{
    EmptyKeyWindowTimerCache cache;
    int calls = 0;
    for (int i = 0; i < 3; ++i) cache.registerTimer(10, false, [&] { ++calls; });
    EXPECT_EQ(calls, 3);
}

TEST(EmptyKeyWindowTimerCacheTest, FailedRegistrationCanBeRetried)
{
    EmptyKeyWindowTimerCache cache;
    EXPECT_THROW(cache.registerTimer(10, true, [] { throw std::runtime_error("failure"); }), std::runtime_error);
    int calls = 0;
    cache.registerTimer(10, true, [&] { ++calls; });
    EXPECT_EQ(calls, 1);
}

TEST(EmptyKeyWindowTimerCacheTest, FreshHintDelegatesToRestoredQueue)
{
    EmptyKeyWindowTimerCache cache;
    std::set<int64_t> queue{10};
    int calls = 0;
    auto add = [&] {
        ++calls;
        queue.insert(10);
    };
    cache.registerTimer(10, true, add);
    cache.registerTimer(10, true, add);
    EXPECT_EQ(calls, 1);
    EXPECT_EQ(queue.size(), 1U);
}

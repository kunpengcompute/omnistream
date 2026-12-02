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

#include "table/runtime/operators/join/window/EmptyWindowJoinKeyReuse.h"
#include <gtest/gtest.h>
#include <memory>

namespace {
struct TestWindowKey {
    int arity;
    int getArity() const
    {
        return arity;
    }
};
} // namespace

TEST(EmptyWindowJoinKeyReuseTest, RequiresUnkeyedJoinAndInstalledEmptyKey)
{
    std::shared_ptr<TestWindowKey> key;
    EXPECT_FALSE(CanReuseEmptyWindowJoinKey(true, key));
    key = std::make_shared<TestWindowKey>(TestWindowKey{0});
    EXPECT_TRUE(CanReuseEmptyWindowJoinKey(true, key));
    EXPECT_FALSE(CanReuseEmptyWindowJoinKey(false, key));
    key = std::make_shared<TestWindowKey>(TestWindowKey{1});
    EXPECT_FALSE(CanReuseEmptyWindowJoinKey(true, key));
}

TEST(EmptyWindowJoinKeyReuseTest, ObservesReplacedAndResetBackendKey)
{
    auto first = std::make_shared<TestWindowKey>(TestWindowKey{0});
    auto current = std::make_shared<TestWindowKey>(TestWindowKey{0});
    EXPECT_NE(first, current);
    EXPECT_TRUE(CanReuseEmptyWindowJoinKey(true, current));
    current.reset();
    EXPECT_FALSE(CanReuseEmptyWindowJoinKey(true, current));
}

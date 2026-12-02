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

#pragma once

#include <cstdint>
#include <unordered_set>

// Optional runtime hint only. The timer queue remains the source of truth.
// Recreated empty after restore; a first duplicate registration is harmless.
class EmptyKeyWindowTimerCache {
public:
    template <typename Register>
    void registerTimer(int64_t windowEnd, bool emptyJoinKeys, Register&& registerTimer)
    {
        if (!emptyJoinKeys) {
            registerTimer();
            return;
        }
        if (registeredWindows_.find(windowEnd) != registeredWindows_.end()) {
            return;
        }
        registerTimer();
        registeredWindows_.insert(windowEnd);
    }

    void onTimer(int64_t windowEnd)
    {
        registeredWindows_.erase(windowEnd);
    }

private:
    std::unordered_set<int64_t> registeredWindows_;
};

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

#pragma once

#include "WatermarkGenerator.h"

class BoundedOutOfOrdernessWatermarks : public WatermarkGenerator {
public:
    explicit BoundedOutOfOrdernessWatermarks(long outOfOrdernessMillis, bool inclusive = false)
        : maxTimestamp(INT64_MIN + outOfOrdernessMillis + (inclusive ? 0 : 1)),
          outOfOrdernessMillis(outOfOrdernessMillis),
          inclusive_(inclusive)
    {
    }

    void OnEvent(void* event, long eventTimestamp, WatermarkOutput* output) override
    {
        maxTimestamp = std::max(maxTimestamp, eventTimestamp);
    }

    void OnPeriodicEmit(WatermarkOutput* output) override
    {
        lastEmittedMaxTimestamp_ = maxTimestamp;
        // SQL evaluates the watermark expression directly. DataStream bounded
        // watermarks additionally exclude the current timestamp (Flink's -1).
        auto watermark = Watermark(maxTimestamp - outOfOrdernessMillis - (inclusive_ ? 0 : 1));
        output->emitWatermark(&watermark);
    }

    int64_t getLastEmittedMaxTimestamp() override
    {
        return lastEmittedMaxTimestamp_;
    }

    ~BoundedOutOfOrdernessWatermarks() override = default;

private:
    long maxTimestamp;
    const long outOfOrdernessMillis;
    const bool inclusive_;
    int64_t lastEmittedMaxTimestamp_ = INT64_MIN;
};

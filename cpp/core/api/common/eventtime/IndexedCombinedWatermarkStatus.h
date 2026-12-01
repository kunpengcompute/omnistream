/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2023-2024. All rights reserved.
 */

#ifndef OMNISTREAM_INDEXEDCOMBINEDWATERMARKSTATUS_H
#define OMNISTREAM_INDEXEDCOMBINEDWATERMARKSTATUS_H

#include <cstddef>
#include <vector>
#include <stdexcept>
#include "CombinedWatermarkStatus.h"
namespace omnistream {

class IndexedCombinedWatermarkStatus {
public:
    explicit IndexedCombinedWatermarkStatus(int inputsCount)
    {
        for (int i = 0; i < inputsCount; i++) {
            combinedWatermarkStatus.Add(new PartialWatermark());
        }
    }

    bool UpdateWatermark(int index, long timestamp)
    {
        combinedWatermarkStatus.SetWatermark(index, timestamp);
        return combinedWatermarkStatus.UpdateCombinedWatermark();
    }

    long GetCombinedWatermark()
    {
        return combinedWatermarkStatus.GetCombinedWatermark();
    }

    // Idle/active handling aligned with Flink's StatusWatermarkValve. An idle input is excluded
    // from the combined (min) watermark so it no longer holds back the active inputs; when every
    // input becomes idle the combined watermark is flushed to the maximum across all inputs, and
    // the reported idle state (IsIdle) transitions to true. Returns true when the combined
    // watermark actually advanced (so the caller should advance timers and re-emit a watermark).
    bool UpdateStatus(int index, bool idle)
    {
        if (index < 0 || static_cast<std::size_t>(index) >= combinedWatermarkStatus.GetInputCount()) {
            throw std::invalid_argument("Index out of bounds");
        }
        combinedWatermarkStatus.SetIdle(static_cast<std::size_t>(index), idle);
        bool advanced = combinedWatermarkStatus.UpdateCombinedWatermark();
        if (combinedWatermarkStatus.IsAllIdle()) {
            advanced = combinedWatermarkStatus.UpdateCombinedWatermarkToMax() || advanced;
        }
        return advanced;
    }

    bool IsIdle()
    {
        return combinedWatermarkStatus.IsIdle();
    }

private:
    CombinedWatermarkStatus combinedWatermarkStatus;
};
} // namespace omnistream
#endif // OMNISTREAM_INDEXEDCOMBINEDWATERMARKSTATUS_H

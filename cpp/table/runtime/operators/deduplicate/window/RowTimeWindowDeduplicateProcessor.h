/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */
// Description: Event-time window deduplication over attached window boundaries.

#pragma once

#include <limits>
#include <memory>
#include "core/typeutils/LongSerializer.h"
#include "table/runtime/operators/window/processor/SlicingWindowProcessor.h"
#include "table/runtime/operators/window/state/WindowValueState.h"
#include "table/typeutils/BinaryRowDataSerializer.h"
#include "table/types/logical/LogicalType.h"

class RowTimeWindowDeduplicateProcessor final
    : public SlicingWindowProcessor<std::shared_ptr<RowData>, int64_t> {
public:
    using KeyType = std::shared_ptr<RowData>;

    RowTimeWindowDeduplicateProcessor(const nlohmann::json& config, Output* output);
    void open(AbstractKeyedStateBackend<KeyType>* backend, const nlohmann::json& config,
              StreamingRuntimeContext<KeyType>* runtimeContext,
              InternalTimerServiceImpl<KeyType, int64_t>* timerService) override;
    void initializeWatermark(int64_t watermark) override;
    bool processBatch(omnistream::VectorBatch* batch) override;
    void advanceProgress(long progress) override;
    void prepareCheckpoint() override;
    void fireWindow(int64_t windowEnd) override;
    void clearWindow(int64_t windowEnd) override;
    void close() override;
    TypeSerializer* createWindowSerializer() override;
    Output* getOutput() override;

private:
    Output* output = nullptr;
    AbstractKeyedStateBackend<KeyType>* backend = nullptr;
    InternalTimerServiceImpl<KeyType, int64_t>* timerService = nullptr;
    std::unique_ptr<BinaryRowData> copyRow(omnistream::VectorBatch* batch, int row) const;
    std::vector<int32_t> keyFields;
    std::unique_ptr<BinaryRowDataSerializer> rowSerializer;
    std::unique_ptr<LongSerializer> namespaceSerializer;
    InternalValueState<KeyType, int64_t, RowData*>* state = nullptr;
    RocksdbValueState<KeyType, int64_t, RowData*>* rocksState = nullptr;
    std::vector<int32_t> typeIds;
    int rowtimeIndex = -1;
    int windowEndIndex = -1;
    bool keepLastRow = false;
    bool heapState = false;
    int64_t currentProgress = std::numeric_limits<int64_t>::min();
    std::string shiftTimeZone;
};

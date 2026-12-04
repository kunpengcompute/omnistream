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

#ifndef FLINK_TNEL_DROPUPDATEBEFOREOPERATOR_H
#define FLINK_TNEL_DROPUPDATEBEFOREOPERATOR_H

#include <memory>
#include <string>

#include <nlohmann/json.hpp>

#include "streaming/api/operators/AbstractStreamOperator.h"
#include "streaming/api/operators/OneInputStreamOperator.h"

class TimestampedCollector;

namespace omnistream {

/**
 * Native DropUpdateBefore operator.
 *
 * <p>Flink maps a DropUpdateBefore plan node to a filter operator: the planner node
 * org.apache.flink.table.planner.plan.nodes.exec.stream.StreamExecDropUpdateBefore builds a
 * StreamFilter<RowData> whose user function is
 * org.apache.flink.table.runtime.operators.misc.DropUpdateBeforeFunction, an implementation of
 * FilterFunction<RowData> that only rejects RowKind::UPDATE_BEFORE. The StreamFilter forwards the
 * original element unchanged for every accepted row.
 *
 * <p>OmniStream fuses that generic StreamFilter wrapper and the built-in predicate into this
 * dedicated native operator (SQL StreamFilter is currently only produced for DropUpdateBefore; see
 * StreamOperatorFactory::CreateFilterOp). It applies the same row-level predicate to a
 * VectorBatch: drop UPDATE_BEFORE rows and forward all remaining rows (INSERT, UPDATE_AFTER,
 * DELETE) in their original order, preserving per-row timestamps and row kinds, which is the batch
 * equivalent of StreamFilter forwarding the original RowData.
 */
class DropUpdateBeforeOperator : public OneInputStreamOperator, public AbstractStreamOperator<int> {
public:
    explicit DropUpdateBeforeOperator(const nlohmann::json& description, Output* output);

    ~DropUpdateBeforeOperator() override;

    void processBatch(StreamRecord* input) override;

    void processElement(StreamRecord* record) override;

    void open() override;

    void close() override;

    const char* getName() override;

    void initializeState(StreamTaskStateInitializerImpl* initializer, TypeSerializer* keySerializer) override;

    void SetOperatorID(const std::string& operatorId) override;

    OperatorSnapshotFutures* SnapshotState(
        long checkpointId,
        long timestamp,
        CheckpointOptions* checkpointOptions,
        std::shared_ptr<CheckpointStreamFactory> storageLocation,
        const std::shared_ptr<OmniTaskBridge>& bridge) override;

    void ProcessWatermark(Watermark* watermark) override;

    void processWatermarkStatus(WatermarkStatus* watermarkStatus) override;

    std::string getTypeName() override;

    std::shared_ptr<omnistream::TaskMetricGroup> GetMectrics() override;

private:
    nlohmann::json description_;
    TimestampedCollector* timestampedCollector_ = nullptr;
};

} // namespace omnistream

#endif // FLINK_TNEL_DROPUPDATEBEFOREOPERATOR_H

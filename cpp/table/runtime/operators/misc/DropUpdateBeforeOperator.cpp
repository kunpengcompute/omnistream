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

#include "DropUpdateBeforeOperator.h"

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "core/include/common.h"
#include "streaming/api/operators/TimestampedCollector.h"
#include "streaming/runtime/streamrecord/StreamRecord.h"
#include "table/data/RowKind.h"
#include "table/data/util/VectorBatchUtil.h"
#include "table/data/vectorbatch/VectorBatch.h"

namespace omnistream {

DropUpdateBeforeOperator::DropUpdateBeforeOperator(const nlohmann::json& description, Output* output)
    : description_(description)
{
    this->setOutput(output);
    this->setDescription(description);
    LOG("DropUpdateBeforeOperator description: " << description);
}

DropUpdateBeforeOperator::~DropUpdateBeforeOperator() = default;

void DropUpdateBeforeOperator::processBatch(StreamRecord* input)
{
    // The operator takes ownership of the incoming StreamRecord and must release it on every
    // path (see StreamCalcBatch.cpp and KeyedProcessOperator). The VectorBatch it wraps is
    // released or forwarded separately below.
    auto inputGuard = std::unique_ptr<StreamRecord>(input);
    // Align with Flink's StreamFilter, which forwards the original element and therefore keeps
    // its record-level timestamp. Both collect paths below must carry this timestamp.
    timestampedCollector_->setTimestamp(input);
    auto* record = reinterpret_cast<VectorBatch*>(input->getValue());
    const int32_t rowCount = record->GetRowCount();
    if (rowCount <= 0) {
        delete record;
        return;
    }
    RowKind* rowKinds = record->getRowKinds();
    std::vector<int32_t> keptRowIds;
    keptRowIds.reserve(rowCount);
    for (int32_t i = 0; i < rowCount; ++i) {
        if (rowKinds[i] != RowKind::UPDATE_BEFORE) {
            keptRowIds.push_back(i);
        }
    }
    if (keptRowIds.empty()) {
        // All rows are UPDATE_BEFORE: emit nothing.
        delete record;
        return;
    }
    if (static_cast<size_t>(rowCount) == keptRowIds.size()) {
        // Nothing to drop: forward the original batch as-is.
        timestampedCollector_->collect(record);
        return;
    }
    auto* outputBatch = VectorBatchUtil::buildNewVectorBatchByRowIds(record, keptRowIds);
    timestampedCollector_->collect(outputBatch);
    delete record;
}

void DropUpdateBeforeOperator::processElement(StreamRecord* record)
{
    NOT_IMPL_EXCEPTION;
}

void DropUpdateBeforeOperator::open()
{
    INFO_RELEASE("DropUpdateBefore descriptionJson: " << description_.dump());
    timestampedCollector_ = new TimestampedCollector(this->output);
}

void DropUpdateBeforeOperator::close()
{
    if (timestampedCollector_ != nullptr) {
        timestampedCollector_->close();
        delete timestampedCollector_;
        timestampedCollector_ = nullptr;
    }
    AbstractStreamOperator<int>::close();
}

const char* DropUpdateBeforeOperator::getName()
{
    return "DropUpdateBefore";
}

void DropUpdateBeforeOperator::initializeState(
    StreamTaskStateInitializerImpl* initializer, TypeSerializer* /*keySerializer*/)
{
    LOG("DropUpdateBeforeOperator initializeState()");
    // Flink maps DropUpdateBefore to a non-keyed StreamFilter, so StreamConfig carries no
    // state key serializer and no keyed state backend is created. Force a null key
    // serializer here to reproduce that exactly: only an empty operator state backend is
    // created, so checkpoints/savepoints contain no entry for this operator.
    auto* abstractOp = static_cast<AbstractStreamOperator<int>*>(this);
    auto operatorID = abstractOp->GetOperatorID();
    auto* context = initializer->streamOperatorStateContext<int>(
        nullptr,
        abstractOp,
        getProcessingTimeService(),
        &operatorID,
        getSavepointAdaptorInfo(),
        getOperatorDescription());
    stateHandler = new StreamOperatorStateHandler<int>(context);
    if (runtimeContext != nullptr) {
        runtimeContext->setKeyedStateStore(stateHandler->getKeyedStateStore());
        runtimeContext->setEnvironment(initializer->getEnvironment());
    }
    timeServiceManager = context->getInternalTimeServiceManager();
    stateHandler->initializeOperatorState(abstractOp);
}

void DropUpdateBeforeOperator::SetOperatorID(const std::string& operatorId)
{
    // DropUpdateBefore extends AbstractStreamOperator<int>, a template instantiation that
    // OperatorChain's operator-id assignment does not cover. Set both StreamOperator
    // subobjects explicitly so initializeState/restore use the configured operator id.
    OneInputStreamOperator::SetOperatorID(operatorId);
    AbstractStreamOperator<int>::SetOperatorID(operatorId);
}

OperatorSnapshotFutures* DropUpdateBeforeOperator::SnapshotState(
    long checkpointId,
    long timestamp,
    CheckpointOptions* checkpointOptions,
    std::shared_ptr<CheckpointStreamFactory> storageLocation,
    const std::shared_ptr<OmniTaskBridge>& bridge)
{
    // OperatorChain's int-template dispatch is missing; explicitly use the standard
    // lifecycle so the empty operator state snapshot matches Flink exactly.
    return AbstractStreamOperator<int>::SnapshotState(
        checkpointId, timestamp, checkpointOptions, storageLocation, bridge);
}

void DropUpdateBeforeOperator::ProcessWatermark(Watermark* watermark)
{
    output->emitWatermark(watermark);
}

void DropUpdateBeforeOperator::processWatermarkStatus(WatermarkStatus* watermarkStatus)
{
    output->emitWatermarkStatus(watermarkStatus);
}

std::string DropUpdateBeforeOperator::getTypeName()
{
    std::string typeName = "DropUpdateBefore";
    typeName.append(__PRETTY_FUNCTION__);
    return typeName;
}

std::shared_ptr<omnistream::TaskMetricGroup> DropUpdateBeforeOperator::GetMectrics()
{
    return AbstractStreamOperator<int>::GetMectrics();
}

} // namespace omnistream

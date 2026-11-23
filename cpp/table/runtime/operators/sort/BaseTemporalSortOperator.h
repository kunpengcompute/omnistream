/* Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved. */
#pragma once

#include <memory>
#include "GenericRecordComparator.h"
#include "streaming/api/operators/OneInputStreamOperator.h"
#include "streaming/api/operators/AbstractStreamOperator.h"
#include "streaming/api/operators/StreamingRuntimeContext.h"
#include "streaming/api/operators/Triggerable.h"
#include "runtime/state/VoidNamespaceSerializer.h"
#include "table/data/binary/BinaryRowData.h"
#include "table/data/vectorbatch/VectorBatch.h"

class BaseTemporalSortOperator : public OneInputStreamOperator,
                                 public AbstractStreamOperator<RowData*>,
                                 public Triggerable<RowData*, VoidNamespace> {
public:
    BaseTemporalSortOperator(const nlohmann::json& description, Output* output);
    void open() override;
    void close() override
    {
        AbstractStreamOperator<RowData*>::close();
    }
    void processElement(StreamRecord*) override;
    void ProcessWatermark(Watermark* mark) override
    {
        AbstractStreamOperator<RowData*>::ProcessWatermark(mark);
    }
    void processWatermarkStatus(WatermarkStatus* status) override
    {
        AbstractStreamOperator<RowData*>::processWatermarkStatus(status);
    }
    RowData* getCurrentKey() override
    {
        return AbstractStreamOperator<RowData*>::getCurrentKey();
    }
    using AbstractStreamOperator<RowData*>::setup;
    void initializeState(StreamTaskStateInitializerImpl* initializer, TypeSerializer* keySerializer) override
    {
        AbstractStreamOperator<RowData*>::SetOperatorID(OneInputStreamOperator::GetOperatorID().toString());
        AbstractStreamOperator<RowData*>::initializeState(initializer, keySerializer);
    }
    using AbstractStreamOperator<RowData*>::setProcessingTimeService;
    OperatorSnapshotFutures* SnapshotState(
        long id,
        long timestamp,
        CheckpointOptions* options,
        std::shared_ptr<CheckpointStreamFactory> factory,
        const std::shared_ptr<omnistream::OmniTaskBridge>& bridge) override
    {
        return AbstractStreamOperator<RowData*>::SnapshotState(id, timestamp, options, factory, bridge);
    }
    std::string getTypeName() override
    {
        return "TemporalSort";
    }
    void notifyCheckpointComplete(long id) override
    {
        AbstractStreamOperator<RowData*>::notifyCheckpointComplete(id);
    }
    void notifyCheckpointAborted(long id) override
    {
        AbstractStreamOperator<RowData*>::notifyCheckpointAborted(id);
    }
    std::shared_ptr<omnistream::TaskMetricGroup> GetMectrics() override
    {
        return AbstractStreamOperator<RowData*>::GetMectrics();
    }

protected:
    void selectEmptyKey();
    void emitRows(const std::vector<RowData*>& rows);
    omnistream::VectorBatch* createOutputBatch(const std::vector<RowData*>& rows) const;
    std::vector<std::string> inputTypes_;
    std::vector<int> typeIds_;
    GenericRecordComparator comparator_;
    InternalTimerServiceImpl<RowData*, VoidNamespace>* timerService_ = nullptr;
    bool rocksdb_ = false;

private:
    std::unique_ptr<BinaryRowData> emptyKey_;
};

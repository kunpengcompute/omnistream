/* Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved. */
#include "ProcTimeSortOperator.h"
#include "core/api/common/state/ListStateDescriptor.h"
#include "table/typeutils/RowDataSerializer.h"

ProcTimeSortOperator::ProcTimeSortOperator(const nlohmann::json& description, Output* output)
    : BaseTemporalSortOperator(description, output)
{
    if (description.at("timeMode") != "proctime" || comparator_.empty())
        throw std::invalid_argument("ProcTimeSortOperator requires secondary sort fields");
}

void ProcTimeSortOperator::open()
{
    BaseTemporalSortOperator::open();
    omnistream::RowType input(false, inputTypes_);
    std::string name = "sortState";
    sortState_ =
        getRuntimeContext()->getListState(new ListStateDescriptor<RowData*>(name, new RowDataSerializer(&input)));
}

void ProcTimeSortOperator::processBatch(StreamRecord* record)
{
    auto batch = std::unique_ptr<omnistream::VectorBatch>(static_cast<omnistream::VectorBatch*>(record->getValue()));
    selectEmptyKey();
    for (int i = 0; i < batch->GetRowCount(); ++i) {
        if (batch->getRowKind(i) != RowKind::INSERT) throw std::invalid_argument("TemporalSort requires INSERT rows");
        auto row = std::unique_ptr<RowData>(batch->extractRowData(i));
        if (row->getRowKind() != RowKind::INSERT) throw std::invalid_argument("TemporalSort requires INSERT rows");
        sortState_->add(row.get());
        if (!rocksdb_) row.release();
        timerService_->registerProcessingTimeTimer(VoidNamespace(), timerService_->currentProcessingTime() + 1);
    }
}

void ProcTimeSortOperator::close()
{
    if (sortState_ != nullptr && !rocksdb_) {
        selectEmptyKey();
        auto* rows = sortState_->get();
        if (rows != nullptr)
            for (auto* row : *rows) delete row;
        sortState_->clear();
    }
    sortState_ = nullptr;
    BaseTemporalSortOperator::close();
}

void ProcTimeSortOperator::onProcessingTime(TimerHeapInternalTimer<RowData*, VoidNamespace>*)
{
    selectEmptyKey();
    auto* rows = sortState_->get();
    if (rows == nullptr) return;
    emitRows(*rows);
    for (auto* row : *rows) delete row;
    if (rocksdb_) delete rows;
    sortState_->clear();
}

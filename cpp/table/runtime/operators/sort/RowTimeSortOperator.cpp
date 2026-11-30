/* Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved. */
#include "RowTimeSortOperator.h"
#include "core/api/common/state/MapStateDescriptor.h"
#include "core/api/common/state/ValueStateDescriptor.h"
#include "core/typeutils/LongSerializer.h"
#include "core/typeutils/ListSerializer.h"
#include "table/typeutils/RowDataSerializer.h"

RowTimeSortOperator::RowTimeSortOperator(const nlohmann::json& description, Output* output)
    : BaseTemporalSortOperator(description, output),
      rowTimeIndex_(description.at("rowTimeIndex").get<int>())
{
    if (description.at("timeMode") != "rowtime" || rowTimeIndex_ < 0 ||
        rowTimeIndex_ >= static_cast<int>(inputTypes_.size()))
        throw std::invalid_argument("Invalid RowTimeSortOperator time mode or column");
}

void RowTimeSortOperator::open()
{
    BaseTemporalSortOperator::open();
    omnistream::RowType input(false, inputTypes_);
    auto* map = new MapStateDescriptor<int64_t, std::vector<RowData*>*>(
        "dataState", new LongSerializer(), new ListSerializer(new RowDataSerializer(&input)));
    map->setKeyValueBackendTypeId(BackendDataType::BIGINT_BK, BackendDataType::ROW_LIST_BK);
    dataState_ = getRuntimeContext()->getMapState(map);
    lastTriggeringTsState_ = getRuntimeContext()->getState(
        new ValueStateDescriptor<int64_t>("lastTriggeringTsState", LongSerializer::INSTANCE));
}

void RowTimeSortOperator::processBatch(StreamRecord* record)
{
    auto batch = std::unique_ptr<omnistream::VectorBatch>(static_cast<omnistream::VectorBatch*>(record->getValue()));
    selectEmptyKey();
    int64_t last = 0;
    const bool hasLast = lastTriggeringTsState_->getIfPresent(last);
    for (int i = 0; i < batch->GetRowCount(); ++i) {
        if (batch->getRowKind(i) != RowKind::INSERT) throw std::invalid_argument("TemporalSort requires INSERT rows");
        auto row = std::unique_ptr<RowData>(batch->extractRowData(i));
        if (row->getRowKind() != RowKind::INSERT || row->isNullAt(rowTimeIndex_))
            throw std::invalid_argument("TemporalSort requires INSERT rows with non-null rowtime");
        const int64_t time = *row->getLong(rowTimeIndex_);
        if (hasLast && time <= last) continue;
        auto existing = dataState_->get(time);
        auto* rows = existing.has_value() ? existing.value() : nullptr;
        const bool first = rows == nullptr;
        if (first) rows = new std::vector<RowData*>();
        rows->push_back(row.release());
        dataState_->put(time, rows);
        // Heap accepts ownership; RocksDB writes bytes and returns owned copies.
        if (rocksdb_) {
            for (auto* item : *rows) delete item;
            delete rows;
        }
        if (first) timerService_->registerEventTimeTimer(VoidNamespace(), time);
    }
}

void RowTimeSortOperator::close()
{
    if (dataState_ != nullptr && !rocksdb_) {
        selectEmptyKey();
        auto* map = dataState_->entries();
        if (map != nullptr)
            for (auto& entry : *map) {
                if (entry.second != nullptr) {
                    for (auto* row : *entry.second) delete row;
                    delete entry.second;
                }
            }
        dataState_->clear();
    }
    dataState_ = nullptr;
    lastTriggeringTsState_ = nullptr;
    BaseTemporalSortOperator::close();
}

void RowTimeSortOperator::onEventTime(TimerHeapInternalTimer<RowData*, VoidNamespace>* timer)
{
    selectEmptyKey();
    auto existing = dataState_->get(timer->getTimestamp());
    if (!existing.has_value() || existing.value() == nullptr || existing.value()->empty()) return;
    auto* rows = existing.value();
    emitRows(*rows);
    dataState_->remove(timer->getTimestamp());
    for (auto* row : *rows) delete row;
    delete rows;
    lastTriggeringTsState_->update(timer->getTimestamp());
}

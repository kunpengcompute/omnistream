/* Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved. */
#include "BaseTemporalSortOperator.h"
#include <algorithm>
#include "table/data/util/VectorBatchUtil.h"

BaseTemporalSortOperator::BaseTemporalSortOperator(const nlohmann::json& description, Output* output)
    : AbstractStreamOperator<RowData*>(output),
      inputTypes_(description.at("inputTypes").get<std::vector<std::string>>()),
      comparator_(description),
      emptyKey_(BinaryRowData::createBinaryRowDataWithMem(0))
{
    if (inputTypes_ != description.at("outputTypes").get<std::vector<std::string>>())
        throw std::invalid_argument("TemporalSort input and output types must match");
    for (const auto& type : inputTypes_) typeIds_.push_back(LogicalType::flinkTypeToOmniTypeId(type));
    setDescription(description);
    AbstractStreamOperator<RowData*>::setFlinkSavepointUnsupported(
        "TemporalSort Flink savepoint interop is not implemented");
}

void BaseTemporalSortOperator::open()
{
    auto backend = AbstractStreamOperator<RowData*>::getRuntimeContext()->getStateType();
    if (backend != omnistream::StateType::HEAP && backend != omnistream::StateType::ROCKSDB)
        throw std::invalid_argument("TemporalSort supports hashmap and RocksDB state backends");
    rocksdb_ = backend == omnistream::StateType::ROCKSDB;
    selectEmptyKey();
    timerService_ = getInternalTimerService<VoidNamespace>("user-timers", VoidNamespaceSerializer::INSTANCE, this);
}

void BaseTemporalSortOperator::selectEmptyKey()
{
    AbstractStreamOperator<RowData*>::setCurrentKey(emptyKey_.get());
}

void BaseTemporalSortOperator::processElement(StreamRecord*)
{
    throw std::logic_error("TemporalSort expects a VectorBatch");
}

namespace {
template <typename T, typename Getter>
void appendColumn(omnistream::VectorBatch* batch, const std::vector<RowData*>& rows, int column, Getter getter)
{
    auto* vector = new omniruntime::vec::Vector<T>(rows.size());
    for (size_t i = 0; i < rows.size(); ++i) {
        if (rows[i]->isNullAt(column))
            vector->SetNull(i);
        else
            vector->SetValue(i, getter(rows[i], column));
    }
    batch->Append(vector);
}
} // namespace

omnistream::VectorBatch* BaseTemporalSortOperator::createOutputBatch(const std::vector<RowData*>& rows) const
{
    using namespace omniruntime::type;
    auto batch = std::make_unique<omnistream::VectorBatch>(rows.size());
    for (size_t col = 0; col < typeIds_.size(); ++col) {
        switch (typeIds_[col]) {
            case OMNI_LONG:
            case OMNI_TIME_WITHOUT_TIME_ZONE:
            case OMNI_TIMESTAMP:
            case OMNI_TIMESTAMP_WITHOUT_TIME_ZONE:
            case OMNI_TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                appendColumn<int64_t>(batch.get(), rows, col, [](RowData* r, int c) { return *r->getLong(c); });
                break;
            case OMNI_INT:
            case OMNI_DATE32:
            case OMNI_TIME32:
                appendColumn<int32_t>(batch.get(), rows, col, [](RowData* r, int c) { return *r->getInt(c); });
                break;
            case OMNI_BOOLEAN:
                appendColumn<bool>(batch.get(), rows, col, [](RowData* r, int c) { return *r->getBool(c); });
                break;
            case OMNI_DECIMAL64: {
                auto* vector = new omniruntime::vec::Vector<int64_t>(rows.size(), OMNI_DECIMAL64);
                for (size_t i = 0; i < rows.size(); ++i) {
                    if (rows[i]->isNullAt(col))
                        vector->SetNull(i);
                    else
                        vector->SetValue(i, *rows[i]->getLong(col));
                }
                batch->Append(vector);
                break;
            }
            case OMNI_DECIMAL128:
                appendColumn<Decimal128>(batch.get(), rows, col, [](RowData* r, int c) {
                    return *static_cast<BinaryRowData*>(r)->getDecimal128(c, 38);
                });
                break;
            case OMNI_VARCHAR:
            case OMNI_CHAR: {
                using Strings = omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>;
                auto* vector = new Strings(rows.size());
                for (size_t row = 0; row < rows.size(); ++row) {
                    if (rows[row]->isNullAt(col))
                        vector->SetNull(row);
                    else {
                        auto value = std::string(rows[row]->getStringView(col));
                        omniruntime::vec::VectorHelper::VectorSetValue<OMNI_VARCHAR>(vector, row, &value);
                    }
                }
                batch->Append(vector);
                break;
            }
            default: throw std::invalid_argument("Unsupported TemporalSort output type: " + inputTypes_[col]);
        }
    }
    for (size_t row = 0; row < rows.size(); ++row) batch->setRowKind(row, RowKind::INSERT);
    return batch.release();
}

void BaseTemporalSortOperator::emitRows(const std::vector<RowData*>& rows)
{
    if (rows.empty()) return;
    auto sorted = rows;
    if (!comparator_.empty()) std::stable_sort(sorted.begin(), sorted.end(), comparator_);
    AbstractStreamOperator<RowData*>::output->collect(new StreamRecord(createOutputBatch(sorted)));
}

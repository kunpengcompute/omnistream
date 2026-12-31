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

#include "MinMaxFunction.h"
#include <stdexcept>
#include <iostream>
#include <common.h>
#include "table/data/binary/BinaryRowData.h"
#include "runtime/dataview/PerKeyStateDataViewStore.h"
#include "core/typeutils/LongSerializer.h"

void MinMaxFunction::accumulate(RowData* accInput)
{
    bool isFilter = true;
    if (hasFilter) {
        bool isFilterNull = accInput->isNullAt(filterIndex);
        isFilter = !isFilterNull && *(accInput->getBool(filterIndex));
    }
    if (isFilter) {
        switch (typeId) {
            case DataTypeId::OMNI_INT: {
                accumulateLong(accInput);
                break;
            }
            case DataTypeId::OMNI_TIMESTAMP:
            case DataTypeId::OMNI_LONG: {
                accumulateLong(accInput);
                break;
            }
            case DataTypeId::OMNI_VARCHAR: {
                accumulateString(accInput);
                break;
            }
            default: LOG("Data type is not supported."); throw std::runtime_error("Data type is not supported.");
        }
    }
}

void MinMaxFunction::accumulateLong(RowData* accInput)
{
    bool isFieldNull = accInput->isNullAt(aggIdx);
    long fieldValue = limit;
    if (!isFieldNull) {
        switch (typeId) {
            case DataTypeId::OMNI_INT: {
                fieldValue = *accInput->getInt(aggIdx);
                break;
            }
            case DataTypeId::OMNI_TIMESTAMP:
            case DataTypeId::OMNI_LONG: {
                fieldValue = *accInput->getLong(aggIdx);
                break;
            }
            default: LOG("Data type is not supported."); throw std::runtime_error("Data type is not supported.");
        }
    }

    if (isFieldNull) {
        aggValue = valueIsNull ? limit : aggValue;
    } else {
        bool toUpdate = !valueIsNull && (aggOperator == MAX_FUNC ? fieldValue > aggValue : fieldValue < aggValue);
        if (valueIsNull || toUpdate) {
            aggValue = fieldValue;
            valueIsNull = false;
        } else {
            valueIsNull = valueIsNull;
        }
        // 2026-12-29 SIT OverAggregate_009: multiset maintenance for the
        // bounded-frame retract path (no-op when the store was never wired -
        // unbounded frames / plain usages).
        if (longMapView != nullptr) {
            const auto cntOpt = longMapView->get(std::optional<long>{fieldValue});
            longMapView->put(std::optional<long>{fieldValue}, cntOpt.value_or(0L) + 1L);
        }
    }
}

void MinMaxFunction::accumulateString(RowData* accInput)
{
    bool isFieldNull = accInput->isNullAt(aggIdx);
    std::string fieldValue = isFieldNull ? stringAggValueLimit : std::string(accInput->getStringView(aggIdx));

    if (isFieldNull) {
        stringAggValue = valueIsNull ? stringAggValueLimit : stringAggValue;
    } else {
        bool toUpdate =
            !valueIsNull && (aggOperator == MAX_FUNC ? compareStrRowDataSimple(fieldValue, stringAggValue) > 0
                                                     : compareStrRowDataSimple(fieldValue, stringAggValue) < 0);
        if (valueIsNull || toUpdate) {
            stringAggValue = fieldValue;
            valueIsNull = false;
        } else {
            valueIsNull = valueIsNull;
        }
    }
}

void MinMaxFunction::accumulate(omnistream::VectorBatch* input, const std::vector<int>& indices)
{
    auto columnData = input->Get(aggIdx);
    const bool hasFilterCol = hasFilter;
    const auto filterData =
        hasFilterCol ? reinterpret_cast<omniruntime::vec::Vector<bool>*>(input->Get(filterIndex)) : nullptr;
    for (int rowIndex : indices) {
        bool shouldDoAccumulate = true;
        if (hasFilterCol) {
            bool isFilterNull = filterData->IsNull(rowIndex);
            shouldDoAccumulate = !isFilterNull && filterData->GetValue(rowIndex);
        }
        if (!shouldDoAccumulate) continue;
        switch (typeId) {
            case DataTypeId::OMNI_INT: {
                accumulateLong(columnData, rowIndex);
                break;
            }
            case DataTypeId::OMNI_TIMESTAMP:
            case DataTypeId::OMNI_LONG: {
                accumulateLong(columnData, rowIndex);
                break;
            }
            case DataTypeId::OMNI_VARCHAR: {
                accumulateString(columnData, rowIndex);
                break;
            }
            default: LOG("Data type is not supported."); throw std::runtime_error("Data type is not supported.");
        }
    }
}

void MinMaxFunction::accumulateLong(omniruntime::vec::BaseVector* columnData, int rowIndex)
{
    bool toUpdate = false;
    bool isFieldNull = columnData->IsNull(rowIndex);
    long fieldValue = limit;
    if (!isFieldNull) {
        switch (typeId) {
            case DataTypeId::OMNI_INT: {
                fieldValue = dynamic_cast<omniruntime::vec::Vector<int>*>(columnData)->GetValue(rowIndex);
                break;
            }
            case DataTypeId::OMNI_TIMESTAMP:
            case DataTypeId::OMNI_LONG: {
                fieldValue = dynamic_cast<omniruntime::vec::Vector<long>*>(columnData)->GetValue(rowIndex);
                break;
            }
            default: LOG("Data type is not supported."); throw std::runtime_error("Data type is not supported.");
        }
    }
    if (isFieldNull) {
        //?? why:  we need to set aggValue when fieldValue is null, and why we set it to limit?
        aggValue = valueIsNull ? limit : aggValue;
    } else {
        toUpdate = !valueIsNull && (aggOperator == MAX_FUNC ? fieldValue > aggValue : fieldValue < aggValue);
        if (valueIsNull || toUpdate) {
            aggValue = fieldValue;
            valueIsNull = false;
        }
        // 2026-12-29 SIT OverAggregate_009: multiset maintenance - see the
        // RowData accumulateLong variant.
        if (longMapView != nullptr) {
            const auto cntOpt = longMapView->get(std::optional<long>{fieldValue});
            longMapView->put(std::optional<long>{fieldValue}, cntOpt.value_or(0L) + 1L);
        }
    }
}

void MinMaxFunction::accumulateString(omniruntime::vec::BaseVector* columnData, int rowIndex)
{
    bool toUpdate = false;
    bool isFieldNull = columnData->IsNull(rowIndex);
    std::string_view result;
    if (!isFieldNull) {
        if (columnData->GetEncoding() == omniruntime::vec::OMNI_FLAT) {
            auto casted =
                reinterpret_cast<omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>*>(
                    columnData);

            result = casted->GetValue(rowIndex);
        } else { // DICTIONARY
            auto casted = reinterpret_cast<omniruntime::vec::Vector<
                omniruntime::vec::DictionaryContainer<std::string_view, omniruntime::vec::LargeStringContainer>>*>(
                columnData);

            result = casted->GetValue(rowIndex);
        }
    }
    std::string resultStringData = "";
    if (isFieldNull) {
        stringAggValue = valueIsNull ? stringAggValueLimit : stringAggValue;
    } else {
        resultStringData = std::string(result);
        toUpdate =
            !valueIsNull && (aggOperator == MAX_FUNC ? compareStrRowDataSimple(resultStringData, stringAggValue) >= 0
                                                     : compareStrRowDataSimple(resultStringData, stringAggValue) <= 0);
        if ((valueIsNull || toUpdate)) {
            stringAggValue = resultStringData;
            valueIsNull = false;
        }
    }
}

int MinMaxFunction::compareStrRowDataSimple(const std::string& leftStr, const std::string& rightStr)
{
    if (leftStr.empty() || rightStr.empty()) {
        return leftStr.empty() ? (rightStr.empty() ? 0 : -1) : 1;
    }

    return leftStr.compare(rightStr);
}

// 2026-12-29 SIT OverAggregate_009: bounded over-agg frames retract evicted
// rows; MAX/MIN now keep a keyed value->count multiset (the Flink
// MaxWithRetract/MinWithRetract MapView shape) so the current extreme can be
// recomputed once its last instance leaves the window. The old retract was a
// silent no-op, which left a stale extreme after eviction - a store-less
// MinMax must never be retracted, so that path now fails loudly.
void MinMaxFunction::retract(RowData* retractInput)
{
    bool isFilter = true;
    if (hasFilter) {
        bool isFilterNull = retractInput->isNullAt(filterIndex);
        isFilter = !isFilterNull && *(retractInput->getBool(filterIndex));
    }
    if (!isFilter) {
        return;
    }
    bool isFieldNull = retractInput->isNullAt(aggIdx);
    if (isFieldNull) {
        // Null values never entered the multiset (MAX/MIN skip nulls, same as
        // Flink's WithRetract variants): retracting one is a no-op.
        return;
    }
    long fieldValue = 0;
    switch (typeId) {
        case DataTypeId::OMNI_INT: {
            fieldValue = *retractInput->getInt(aggIdx);
            break;
        }
        case DataTypeId::OMNI_TIMESTAMP:
        case DataTypeId::OMNI_LONG: {
            fieldValue = *retractInput->getLong(aggIdx);
            break;
        }
        default: LOG("Data type is not supported."); throw std::runtime_error("Data type is not supported.");
    }
    retractLong(fieldValue);
}

void MinMaxFunction::retract(omnistream::VectorBatch* input, const std::vector<int>& indices)
{
    auto columnData = input->Get(aggIdx);
    const bool hasFilterCol = hasFilter;
    const auto filterData =
        hasFilterCol ? reinterpret_cast<omniruntime::vec::Vector<bool>*>(input->Get(filterIndex)) : nullptr;
    for (int rowIndex : indices) {
        bool shouldDoRetract = true;
        if (hasFilterCol) {
            bool isFilterNull = filterData->IsNull(rowIndex);
            shouldDoRetract = !isFilterNull && filterData->GetValue(rowIndex);
        }
        if (!shouldDoRetract) continue;
        if (columnData->IsNull(rowIndex)) {
            continue;
        }
        long fieldValue = 0;
        switch (typeId) {
            case DataTypeId::OMNI_INT: {
                fieldValue = dynamic_cast<omniruntime::vec::Vector<int>*>(columnData)->GetValue(rowIndex);
                break;
            }
            case DataTypeId::OMNI_TIMESTAMP:
            case DataTypeId::OMNI_LONG: {
                fieldValue = dynamic_cast<omniruntime::vec::Vector<long>*>(columnData)->GetValue(rowIndex);
                break;
            }
            default: LOG("Data type is not supported."); throw std::runtime_error("Data type is not supported.");
        }
        retractLong(fieldValue);
    }
}

void MinMaxFunction::retractLong(long fieldValue)
{
    if (longMapView == nullptr) {
        LOG("MinMaxFunction::retract requires the keyed multiset state store.");
        throw std::runtime_error(
            "MinMaxFunction::retract called without a keyed multiset state store (open() was never wired)");
    }
    const auto cntOpt = longMapView->get(std::optional<long>{fieldValue});
    const long cnt = cntOpt.value_or(0L);
    if (cnt <= 1) {
        longMapView->remove(std::optional<long>{fieldValue});
    } else {
        longMapView->put(std::optional<long>{fieldValue}, cnt - 1L);
    }
    // The current extreme just lost its last instance: rescan the multiset
    // for the new extreme (Flink's MaxWithRetract does the same iteration).
    if (cnt == 1 && !valueIsNull && fieldValue == aggValue) {
        // RocksDB serves a cached entries() snapshot and the put()/remove()
        // above did not invalidate it - clear it before the rescan (heap's
        // clearEntriesCache is a no-op and entries() reads the live map).
        longMapView->cleanup();
        // Borrowed pointer (heap: the state's internal map, rocks: the cache
        // slot) - never deleted here and only read during the scan.
        auto* entries = longMapView->entries();
        if (entries == nullptr || entries->empty()) {
            valueIsNull = true;
            aggValue = limit;
        } else {
            long best = aggOperator == MAX_FUNC ? std::numeric_limits<long>::min() : std::numeric_limits<long>::max();
            for (const auto& entry : *entries) {
                if (aggOperator == MAX_FUNC ? entry.first > best : entry.first < best) {
                    best = entry.first;
                }
            }
            aggValue = best;
        }
    }
}

void MinMaxFunction::merge(RowData* otherAcc)
{
    throw std::runtime_error("This function does not require merge method, but merge was called.");
}

void MinMaxFunction::setAccumulators(RowData* _acc)
{
    valueIsNull = _acc->isNullAt(accIndex);
    switch (typeId) {
        case DataTypeId::OMNI_INT: {
            aggValue = valueIsNull ? limit : *_acc->getInt(accIndex);
            break;
        }
        case DataTypeId::OMNI_TIMESTAMP:
        case DataTypeId::OMNI_LONG: {
            aggValue = valueIsNull ? limit : *_acc->getLong(accIndex);
            break;
        }
        case DataTypeId::OMNI_VARCHAR: {
            stringAggValue = valueIsNull ? stringAggValueLimit : std::string(_acc->getStringView(accIndex));
            break;
        }
        default: LOG("Data type is not supported."); throw std::runtime_error("Data type is not supported.");
    }
}

void MinMaxFunction::resetAccumulators()
{
    aggValue = aggOperator == MAX_FUNC ? std::numeric_limits<long>::min() : std::numeric_limits<long>::max();
    stringAggValue = "";
    valueIsNull = true;
    // Keep the acc row and the keyed multiset in sync: a cleared accumulator
    // must not leave stale multiset entries for the next accumulate round.
    if (longMapView != nullptr) {
        longMapView->clear();
    }
}

void MinMaxFunction::createAccumulators(BinaryRowData* accumulators)
{
    switch (typeId) {
        case DataTypeId::OMNI_INT: {
            accumulators->setNullAt(accIndex);
            break;
        }
        case DataTypeId::OMNI_TIMESTAMP:
        case DataTypeId::OMNI_LONG: {
            accumulators->setNullAt(accIndex);
            break;
        }
        case DataTypeId::OMNI_VARCHAR: {
            accumulators->setNullAt(accIndex);
            break;
        }
        default: LOG("Data type is not supported."); throw std::runtime_error("Data type is not supported.");
    }
}
void MinMaxFunction::getAccumulators(BinaryRowData* accumulators)
{
    if (valueIsNull) {
        accumulators->setNullAt(accIndex);
    } else {
        switch (typeId) {
            case DataTypeId::OMNI_INT: {
                accumulators->setInt(accIndex, static_cast<int>(aggValue));
                break;
            }
            case DataTypeId::OMNI_TIMESTAMP:
            case DataTypeId::OMNI_LONG: {
                accumulators->setLong(accIndex, aggValue);
                break;
            }
            case DataTypeId::OMNI_VARCHAR: {
                std::string_view sv = stringAggValue;
                accumulators->setStringView(accIndex, sv);
                break;
            }
            default: LOG("Data type is not supported."); throw std::runtime_error("Data type is not supported.");
        }
    }
}

void MinMaxFunction::getValue(BinaryRowData* newAggValue)
{
    if (valueIsNull) {
        newAggValue->setNullAt(valueIndex);
    } else {
        switch (typeId) {
            case DataTypeId::OMNI_INT: {
                newAggValue->setInt(valueIndex, static_cast<int>(aggValue));
                break;
            }
            case DataTypeId::OMNI_TIMESTAMP:
            case DataTypeId::OMNI_LONG: {
                newAggValue->setLong(valueIndex, aggValue);
                break;
            }
            case DataTypeId::OMNI_VARCHAR: {
                std::string_view sv = stringAggValue;
                newAggValue->setStringView(valueIndex, sv);
                break;
            }
            default: LOG("Data type is not supported."); throw std::runtime_error("Data type is not supported.");
        }
    }
}

void MinMaxFunction::open(StateDataViewStore* store)
{
    this->store = store;
    auto* perKeyViewStore = reinterpret_cast<PerKeyStateDataViewStore<RowData*>*>(store);
    // 2026-12-29 SIT OverAggregate_009: wire the keyed value->count multiset
    // used by retract(); only the bounded over-agg operators call this. The
    // multiset is long-keyed (INT args are widened), so the numeric types are
    // covered and everything else fails loudly instead of corrupting the acc.
    switch (typeId) {
        case DataTypeId::OMNI_INT:
        case DataTypeId::OMNI_TIMESTAMP:
        case DataTypeId::OMNI_LONG: {
            longMapView = reinterpret_cast<KeyedStateMapViewWithKeysNullable<VoidNamespace, long, long>*>(
                perKeyViewStore->getStateMapView<VoidNamespace, long, long>(
                    "minmax_acc" + std::to_string(aggFuncIndex),
                    true,
                    new LongSerializer(),
                    new LongSerializer()));
            break;
        }
        default:
            LOG("MinMaxFunction retract data type is not supported.");
            throw std::runtime_error("MinMaxFunction retract data type is not supported.");
    }
}

bool MinMaxFunction::equaliser(BinaryRowData* r1, BinaryRowData* r2)
{
    if (r1->isNullAt(valueIndex) || r2->isNullAt(valueIndex)) {
        return false;
    }
    bool isEqual = false;
    switch (typeId) {
        case DataTypeId::OMNI_INT: {
            isEqual = *r1->getInt(valueIndex) == *r2->getInt(valueIndex);
            break;
        }
        case DataTypeId::OMNI_TIMESTAMP:
        case DataTypeId::OMNI_LONG: {
            isEqual = *r1->getLong(valueIndex) == *r2->getLong(valueIndex);
            break;
        }
        case DataTypeId::OMNI_VARCHAR: {
            // operator == for std::string_view compares the string it refer to
            isEqual = r1->getStringView(valueIndex) == r2->getStringView(valueIndex);
            break;
        }
        default: LOG("Data type is not supported."); throw std::runtime_error("Data type is not supported.");
    }
    return isEqual;
}

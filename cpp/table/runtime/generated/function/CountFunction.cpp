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
#include "CountFunction.h"

bool CountFunction::equaliser(BinaryRowData* r1, BinaryRowData* r2)
{
    return !r1->isNullAt(valueIndex) && !r2->isNullAt(valueIndex) &&
           *r1->getLong(valueIndex) == *r2->getLong(valueIndex);
}

void CountFunction::open(StateDataViewStore* store)
{
    this->store = store;
}

void CountFunction::accumulate(RowData* accInput)
{
    bool shouldDoAccumulate = true;
    if (!isCountStar && hasFilter) {
        bool isFilterNull = accInput->isNullAt(filterIndex);
        shouldDoAccumulate = !isFilterNull && *(accInput->getBool(filterIndex));
    }
    if (shouldDoAccumulate) {
        if (isCountStar || aggIdx == -1) {
            aggCount = valueIsNull ? 1L : aggCount + 1;
            valueIsNull = false;
        } else {
            bool isFieldNull = accInput->isNullAt(aggIdx);
            if (!isFieldNull) {
                if (!valueIsNull) {
                    // input data not null and aggCount not null, aggCount++
                    aggCount++;
                } else {
                    aggCount = 1L;
                    valueIsNull = false;
                }
            }
        }
        LOG("Accumulate. Count:  " << aggCount << " countIsNull: " << valueIsNull);
    }
}

void CountFunction::accumulate(omnistream::VectorBatch* input, const std::vector<int>& indices)
{
    const bool hasFilterCol = hasFilter;
    const auto filterData =
        hasFilterCol ? reinterpret_cast<omniruntime::vec::Vector<bool>*>(input->Get(filterIndex)) : nullptr;

    // COUNT(*) has no input column: aggIdx is -1 and must not be used to index the batch.
    omniruntime::vec::BaseVector* columnData = nullptr;
    if (!isCountStar && aggIdx >= 0) {
        columnData = input->Get(aggIdx);
    }

    for (int rowIndex : indices) {
        bool shouldDoAccumulate = true;

        // Apply filter if needed
        if (hasFilterCol) {
            bool isFilterNull = filterData->IsNull(rowIndex);
            shouldDoAccumulate = !isFilterNull && filterData->GetValue(rowIndex);
        }

        if (!shouldDoAccumulate) continue;
        if (isCountStar || aggIdx == -1) {
            if (aggCount == -1) {
                aggCount = 0;
            }
            aggCount++;
            valueIsNull = false;
        } else {
            bool isFieldNull = columnData->IsNull(rowIndex);
            if (!isFieldNull) {
                if (!valueIsNull) {
                    aggCount++;
                } else {
                    aggCount = 1L;
                    valueIsNull = false;
                }
            }
        }
    }

    LOG("Accumulate. Count: " << aggCount << " valueIsNull: " << valueIsNull);
}

void CountFunction::retract(RowData* retractInput)
{
    if (!isCountStar && hasFilter && (retractInput->isNullAt(filterIndex) || !*retractInput->getBool(filterIndex))) {
        return;
    }
    if (isCountStar) {
        aggCount = !valueIsNull ? aggCount - 1 : aggCount;
        return;
    }
    if (aggIdx == -1) {
        // COUNT(*) has no input column, keep the same semantics as the batch overload.
        aggCount = aggCount != -1 ? aggCount - 1 : aggCount;
        valueIsNull = false;
        return;
    }
    bool isFieldNull = retractInput->isNullAt(aggIdx);
    if (!isFieldNull) {
        aggCount = !valueIsNull ? aggCount - 1 : aggCount;
    }
}

void CountFunction::retract(omnistream::VectorBatch* input, const std::vector<int>& indices)
{
    auto* filterData = hasFilter && !isCountStar
                           ? reinterpret_cast<omniruntime::vec::Vector<bool>*>(input->Get(filterIndex))
                           : nullptr;
    // COUNT(*) has no input column: aggIdx is -1 and must not be used to index the batch.
    omniruntime::vec::BaseVector* columnData = nullptr;
    if (!isCountStar && aggIdx >= 0) {
        columnData = input->Get(aggIdx);
    }
    for (int rowIndex : indices) {
        if (filterData && (filterData->IsNull(rowIndex) || !filterData->GetValue(rowIndex))) {
            continue;
        }
        if (isCountStar || aggIdx == -1) {
            aggCount = aggCount != -1 ? aggCount - 1 : aggCount;
            valueIsNull = false;
        } else {
            bool isFieldNull = columnData->IsNull(rowIndex);
            if (!isFieldNull) {
                aggCount = !valueIsNull ? aggCount - 1 : -1L;
                valueIsNull = false;
            }
        }
    }
}

void CountFunction::merge(RowData* otherAcc)
{
    throw std::runtime_error("This function does not require merge method, but the merge method is called.");
}

void CountFunction::setAccumulators(RowData* acc)
{
    aggCount = acc->isNullAt(accIndex) ? 0L : *acc->getLong(accIndex);
    valueIsNull = false;
    LOG("Set Acc. Count:  " << aggCount);
}

void CountFunction::resetAccumulators()
{
    aggCount = (static_cast<long>(0L));
    valueIsNull = false;
    LOG("Reset Acc. Count:  " << aggCount << " countIsNull: " << valueIsNull);
}

void CountFunction::getAccumulators(BinaryRowData* accumulators)
{
    if (valueIsNull) {
        accumulators->setNullAt(accIndex);
    } else {
        accumulators->setLong(accIndex, aggCount);
    }
    LOG("Get acc: " << aggCount);
}

void CountFunction::createAccumulators(BinaryRowData* accumulators)
{
    if (false) { // This condition is always false, but it's in the original code.
        accumulators->setNullAt(accIndex);
    } else {
        accumulators->setLong(accIndex, 0L);
    }
    LOG("Create Count acc");
}

void CountFunction::getValue(BinaryRowData* newAggValue)
{
    LOG("newAggValue->getArity : " << newAggValue->getArity());
    LOG("valueIndex : " << valueIndex);
    if (valueIndex != -1) {
        if (valueIsNull) {
            LOG("setNullAt ");
            newAggValue->setNullAt(valueIndex);
        } else {
            LOG("setLong aggCount :" << aggCount);
            newAggValue->setLong(valueIndex, aggCount);
        }
        LOG("Get value: " << aggCount);
    }
}

void CountFunction::setCountStart(bool isCountStartFunc)
{
    this->isCountStar = isCountStartFunc;
}

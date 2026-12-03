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

#include "SharedDistinctCountContainerFunction.h"
#include <algorithm>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include "core/typeutils/ExternalSerializer.h"
#include "JsonAggUtil.h"
#include "core/include/common.h"
#include "core/typeutils/StringSerializer.h"
#include "runtime/dataview/PerKeyStateDataViewStore.h"

using namespace omniruntime::type;

SharedDistinctCountContainerFunction::SharedDistinctCountContainerFunction(std::string stateName)
    : stateName_(std::move(stateName))
{
}

void SharedDistinctCountContainerFunction::addDistinctEntry(
    int aggFuncIndex, const std::string& aggType, int aggIdx, int filterIndex, const std::string& inputType)
{
    auto* entry = new DistinctEntry();
    entry->aggFuncIndex = aggFuncIndex;
    entry->aggType = aggType;
    entry->aggIdx = aggIdx;
    entry->filterIndex = filterIndex;
    entry->inputType = inputType;
    entry->typeId = LogicalType::flinkTypeToOmniTypeId(inputType);
    entries_.push_back(entry);
    finalized_ = false;
}

void SharedDistinctCountContainerFunction::getOrCreateGroup(DistinctEntry* entry)
{
    int aggIdx = entry->aggIdx;
    auto found = distinctGroupMap.find(aggIdx);
    if (found != distinctGroupMap.end()) {
        groups_[found->second].groupEntries.push_back(entry);
    } else {
        DistinctGroup group;
        group.aggIdx = aggIdx;
        group.typeId = entry->typeId;
        group.stateName = stateName_ + "_" + std::to_string(groups_.size());
        if (entry->typeId == DataTypeId::OMNI_VARCHAR) {
            group.state.emplace<DistinctKeyState<std::u32string>>();
        }
        groups_.push_back(std::move(group));
        groups_.back().groupEntries.push_back(entry);
        distinctGroupMap.emplace(aggIdx, groups_.size() - 1);
    }
}

void SharedDistinctCountContainerFunction::finalizeEntries()
{
    if (finalized_) {
        return;
    }
    if (entries_.empty()) {
        throw std::runtime_error("SharedDistinctCountContainerFunction has no entries.");
    }

    entryIndexToAggFuncIndex.clear();
    entryIndexToAggFuncIndex.reserve(entries_.size());
    groups_.clear();
    distinctGroupMap.clear();

    for (int i = 0; i < entries_.size(); ++i) {
        auto& entry = entries_[i];
        if (entryIndexToAggFuncIndex.find(entry->aggFuncIndex) != entryIndexToAggFuncIndex.end()) {
            throw std::runtime_error("Duplicated aggFuncIndex in shared DISTINCT container.");
        }
        if (entry->typeId != DataTypeId::OMNI_INT && entry->typeId != DataTypeId::OMNI_LONG &&
            entry->typeId != DataTypeId::OMNI_VARCHAR) {
            throw std::runtime_error("Shared DISTINCT only supports INT, LONG and VARCHAR key types.");
        }
        getOrCreateGroup(entry);
        entryIndexToAggFuncIndex.emplace(entry->aggFuncIndex, i);
    }

    for (auto& group : groups_) {
        if (group.groupEntries.size() > 64) {
            throw std::runtime_error(
                "SharedDistinctCountContainerFunction supports at most 64 DISTINCT entries per key column.");
        }

        std::visit([](auto& state) { state.pendingUpdates.reserve(500); }, group.state);
        for (int bitOffset = 0; bitOffset < group.groupEntries.size(); ++bitOffset) {
            group.groupEntries[bitOffset]->bitOffset = static_cast<std::uint8_t>(bitOffset);
        }
    }

    finalized_ = true;
}

void SharedDistinctCountContainerFunction::bindEntryAccValueIndex(int aggFuncIndex, int accIndex, int valueIndex)
{
    if (!finalized_) {
        throw std::runtime_error("bindEntryIndices called before finalizeEntries.");
    }
    auto it = entryIndexToAggFuncIndex.find(aggFuncIndex);
    if (it == entryIndexToAggFuncIndex.end()) {
        throw std::runtime_error("Unknown aggFuncIndex for shared DISTINCT entry binding.");
    }
    auto& entry = entries_[it->second];
    entry->accIndex = accIndex;
    entry->valueIndex = valueIndex;
}

void SharedDistinctCountContainerFunction::bindAccValueIndex(int accStartIndex, int valueStartIndex)
{
    finalizeEntries();
    for (auto& entry : entries_) {
        entry->accIndex = accStartIndex++;
        entry->valueIndex = valueStartIndex++;
    }
}

bool SharedDistinctCountContainerFunction::equaliser(BinaryRowData* r1, BinaryRowData* r2)
{
    for (const auto& entry : entries_) {
        if (entry->valueIndex < 0) {
            continue;
        }
        if (r1->isNullAt(entry->valueIndex) || r2->isNullAt(entry->valueIndex)) {
            return false;
        }
        if (*r1->getLong(entry->valueIndex) != *r2->getLong(entry->valueIndex)) {
            return false;
        }
    }
    return true;
}

void SharedDistinctCountContainerFunction::open(StateDataViewStore* store)
{
    finalizeEntries();
    store_ = store;
    auto* perKeyViewStore = reinterpret_cast<PerKeyStateDataViewStore<RowData*>*>(store_);

    for (auto& group : groups_) {
        if (group.typeId == DataTypeId::OMNI_VARCHAR) {
            std::get<DistinctKeyState<std::u32string>>(group.state)
                .mapView = static_cast<KeyedStateMapViewWithKeysNullable<VoidNamespace, std::u32string, long>*>(
                perKeyViewStore->getStateMapView<VoidNamespace, std::u32string, long>(
                    group.stateName, true, new StringSerializer(), ExternalSerializer::of(BasicLogicalType::BIGINT)));
        } else {
            std::get<DistinctKeyState<long>>(group.state).mapView =
                static_cast<KeyedStateMapViewWithKeysNullable<VoidNamespace, long, long>*>(
                    perKeyViewStore->getStateMapView<VoidNamespace, long, long>(
                        group.stateName,
                        true,
                        ExternalSerializer::of(BasicLogicalType::BIGINT),
                        ExternalSerializer::of(BasicLogicalType::BIGINT)));
        }
    }
}

bool SharedDistinctCountContainerFunction::shouldAccumulateForEntry(DistinctEntry* entry, RowData* inputRow) const
{
    if (entry->filterIndex < 0) {
        return true;
    }
    const bool isFilterNull = inputRow->isNullAt(entry->filterIndex);
    return !isFilterNull && *inputRow->getBool(entry->filterIndex);
}

std::uint64_t SharedDistinctCountContainerFunction::collectCandidateMask(
    RowData* inputRow, const DistinctGroup& group) const
{
    std::uint64_t candidateMask = 0ULL;
    for (auto entry : group.groupEntries) {
        if (shouldAccumulateForEntry(entry, inputRow)) {
            candidateMask |= (1ULL << entry->bitOffset);
        }
    }
    return candidateMask;
}

void SharedDistinctCountContainerFunction::applyMaskDelta(std::size_t groupIndex, std::uint64_t deltaMask)
{
    auto& group = groups_[groupIndex];
    for (auto& entry : group.groupEntries) {
        if ((deltaMask & (1ULL << entry->bitOffset)) == 0ULL) {
            continue;
        }
        if (entry->valueIsNull) {
            entry->aggCount = 1L;
            entry->valueIsNull = false;
        } else {
            entry->aggCount++;
        }
    }
}

template <typename Key>
void SharedDistinctCountContainerFunction::addDistinctValue(
    DistinctKeyState<Key>& state,
    std::size_t groupIndex,
    const Key& key,
    std::uint64_t candidateMask,
    RowData* batchGroupKey)
{
    const std::optional<Key> stateKey{key};
    const auto oldMask = static_cast<std::uint64_t>(state.mapView->get(stateKey).value_or(0L));
    const auto deltaMask = candidateMask & ~oldMask;
    if (deltaMask == 0) {
        return;
    }

    const auto newMask = static_cast<long>(oldMask | candidateMask);
    if (batchGroupKey != nullptr) {
        state.pendingUpdates[batchGroupKey].emplace_back(key, newMask);
    } else {
        state.mapView->put(stateKey, newMask);
    }
    applyMaskDelta(groupIndex, deltaMask);
}

void SharedDistinctCountContainerFunction::accumulate(RowData* accInput)
{
    for (std::size_t groupIndex = 0; groupIndex < groups_.size(); ++groupIndex) {
        auto& group = groups_[groupIndex];
        if (accInput->isNullAt(group.aggIdx)) {
            continue;
        }
        const auto candidateMask = collectCandidateMask(accInput, group);
        if (candidateMask == 0) {
            continue;
        }
        if (group.typeId == DataTypeId::OMNI_VARCHAR) {
            auto& state = std::get<DistinctKeyState<std::u32string>>(group.state);
            addDistinctValue(
                state, groupIndex, to_u32string(accInput->getStringView(group.aggIdx)), candidateMask, nullptr);
        } else {
            auto& state = std::get<DistinctKeyState<long>>(group.state);
            const long key = group.typeId == DataTypeId::OMNI_INT ? static_cast<long>(*accInput->getInt(group.aggIdx))
                                                                  : *accInput->getLong(group.aggIdx);
            addDistinctValue(state, groupIndex, key, candidateMask, nullptr);
        }
    }
}

void SharedDistinctCountContainerFunction::accumulate(omnistream::VectorBatch* input, const std::vector<int>& indices)
{
    if (indices.empty()) {
        return;
    }

    for (std::size_t groupIndex = 0; groupIndex < groups_.size(); ++groupIndex) {
        auto& group = groups_[groupIndex];
        auto* columnData = input->Get(group.aggIdx);
        std::vector<omniruntime::vec::Vector<bool>*> filterColumns;
        filterColumns.reserve(group.groupEntries.size());
        for (const auto& entry : group.groupEntries) {
            if (entry->filterIndex >= 0) {
                filterColumns.push_back(
                    reinterpret_cast<omniruntime::vec::Vector<bool>*>(input->Get(entry->filterIndex)));
            } else {
                filterColumns.push_back(nullptr);
            }
        }

        const auto getCandidateMask = [&](int rowIndex) {
            std::uint64_t candidateMask = 0ULL;
            for (std::size_t i = 0; i < group.groupEntries.size(); ++i) {
                const auto& entry = group.groupEntries[i];
                bool shouldAccumulate = true;
                if (entry->filterIndex >= 0) {
                    auto* filterData = filterColumns[i];
                    const bool isFilterNull = filterData->IsNull(rowIndex);
                    shouldAccumulate = !isFilterNull && filterData->GetValue(rowIndex);
                }
                if (shouldAccumulate) {
                    candidateMask |= (1ULL << entry->bitOffset);
                }
            }
            return candidateMask;
        };

        const auto processBatch = [&](auto& state, const auto& readKey) {
            using Key = decltype(readKey(0));
            std::unordered_map<Key, std::uint64_t> batchRequestMasks;
            batchRequestMasks.reserve(indices.size());
            for (int rowIndex : indices) {
                if (columnData->IsNull(rowIndex)) {
                    continue;
                }
                const auto candidateMask = getCandidateMask(rowIndex);
                if (candidateMask != 0) {
                    batchRequestMasks[readKey(rowIndex)] |= candidateMask;
                }
            }

            RowData* batchGroupKey = backend == 2 ? currentGroupKey_ : nullptr;
            for (const auto& [key, candidateMask] : batchRequestMasks) {
                addDistinctValue(state, groupIndex, key, candidateMask, batchGroupKey);
            }
        };

        if (group.typeId == DataTypeId::OMNI_VARCHAR) {
            if (columnData->GetEncoding() != omniruntime::vec::OMNI_FLAT &&
                columnData->GetEncoding() != omniruntime::vec::OMNI_DICTIONARY) {
                throw std::runtime_error("Unsupported VARCHAR encoding for shared DISTINCT.");
            }
            processBatch(std::get<DistinctKeyState<std::u32string>>(group.state), [columnData](int rowIndex) {
                return to_u32string(omnistream::jsonagg::ReadStringFromColumn(columnData, rowIndex));
            });
        } else if (group.typeId == DataTypeId::OMNI_INT) {
            auto* column = dynamic_cast<omniruntime::vec::Vector<int>*>(columnData);
            if (column == nullptr) {
                throw std::runtime_error("Input column type mismatch for shared DISTINCT.");
            }
            processBatch(std::get<DistinctKeyState<long>>(group.state), [column](int rowIndex) {
                return static_cast<long>(column->GetValue(rowIndex));
            });
        } else {
            auto* column = dynamic_cast<omniruntime::vec::Vector<long>*>(columnData);
            if (column == nullptr) {
                throw std::runtime_error("Input column type mismatch for shared DISTINCT.");
            }
            processBatch(std::get<DistinctKeyState<long>>(group.state), [column](int rowIndex) {
                return column->GetValue(rowIndex);
            });
        }
    }
}

void SharedDistinctCountContainerFunction::merge(RowData* otherAcc)
{
    throw std::runtime_error("SharedDistinctCountContainerFunction does not support merge.");
}

void SharedDistinctCountContainerFunction::setAccumulators(RowData* acc)
{
    for (auto& entry : entries_) {
        if (entry->accIndex < 0) {
            continue;
        }
        entry->aggCount = acc->isNullAt(entry->accIndex) ? 0L : *acc->getLong(entry->accIndex);
        entry->valueIsNull = false;
    }
}

void SharedDistinctCountContainerFunction::resetAccumulators()
{
    for (auto& entry : entries_) {
        entry->aggCount = 0L;
        entry->valueIsNull = false;
    }

    for (auto& group : groups_) {
        std::visit(
            [](auto& state) {
                state.pendingUpdates.clear();
                if (state.mapView == nullptr) {
                    return;
                }
                auto* entries = state.mapView->entries();
                if (entries == nullptr) {
                    return;
                }
                using Key = std::decay_t<decltype(entries->begin()->first)>;
                std::vector<Key> keysToRemove;
                keysToRemove.reserve(entries->size());
                for (const auto& entry : *entries) {
                    keysToRemove.push_back(entry.first);
                }
                for (const auto& key : keysToRemove) {
                    state.mapView->remove(std::optional<Key>{key});
                }
            },
            group.state);
    }
}

void SharedDistinctCountContainerFunction::getAccumulators(BinaryRowData* accumulators)
{
    for (const auto& entry : entries_) {
        if (entry->accIndex < 0) {
            continue;
        }
        if (entry->valueIsNull) {
            accumulators->setNullAt(entry->accIndex);
        } else {
            accumulators->setLong(entry->accIndex, entry->aggCount);
        }
    }
}

void SharedDistinctCountContainerFunction::createAccumulators(BinaryRowData* accumulators)
{
    for (const auto& entry : entries_) {
        if (entry->accIndex >= 0) {
            accumulators->setLong(entry->accIndex, 0L);
        }
    }
}

void SharedDistinctCountContainerFunction::getValue(BinaryRowData* aggValue)
{
    for (const auto& entry : entries_) {
        if (entry->valueIndex < 0) {
            continue;
        }
        if (entry->valueIsNull) {
            aggValue->setNullAt(entry->valueIndex);
        } else {
            aggValue->setLong(entry->valueIndex, entry->aggCount);
        }
    }
}

void SharedDistinctCountContainerFunction::cleanup()
{
    for (auto& group : groups_) {
        std::visit([](auto& state) { state.pendingUpdates.clear(); }, group.state);
    }
}

void SharedDistinctCountContainerFunction::close()
{
    for (auto& group : groups_) {
        std::visit([](auto& state) { state.pendingUpdates.clear(); }, group.state);
    }
}

void SharedDistinctCountContainerFunction::setCurrentGroupKey(RowData* key)
{
    currentGroupKey_ = key;
}

void SharedDistinctCountContainerFunction::updateInnerState()
{
    for (auto& group : groups_) {
        std::visit(
            [](auto& state) {
                if (state.mapView != nullptr && !state.pendingUpdates.empty()) {
                    state.mapView->putByBatch(state.pendingUpdates);
                }
                state.pendingUpdates.clear();
                if (state.mapView != nullptr) {
                    state.mapView->cleanup();
                }
            },
            group.state);
    }
}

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

#include "table/runtime/operators/join/interval/IntervalJoinOperatorBase.h"

#include <algorithm>
#include <exception>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "OmniOperatorJIT/core/src/vector/large_string_container.h"
#include "OmniOperatorJIT/core/src/vector/unsafe_vector.h"
#include "OmniOperatorJIT/core/src/type/data_type.h"
#include "core/api/common/state/MapStateDescriptor.h"
#include "core/api/common/state/ValueStateDescriptor.h"
#include "core/include/common.h"
#include "core/typeutils/LongSerializer.h"
#include "runtime/state/VoidNamespaceSerializer.h"
#include "table/data/RowKind.h"
#include "table/types/logical/LogicalType.h"

namespace interval_join_base_detail {

void FillOutputColumn(
    omniruntime::vec::BaseVector* vector,
    const std::vector<std::pair<RowData*, RowData*>>& rows,
    bool fromLeft,
    int32_t inputColumn,
    int32_t typeId)
{
    for (int32_t i = 0; i < static_cast<int32_t>(rows.size()); ++i) {
        RowData* row = fromLeft ? rows[i].first : rows[i].second;
        if (row == nullptr || row->isNullAt(inputColumn)) {
            vector->SetNull(i);
            continue;
        }
        switch (static_cast<omniruntime::type::DataTypeId>(typeId)) {
            case omniruntime::type::DataTypeId::OMNI_INT:
            case omniruntime::type::DataTypeId::OMNI_DATE32:
                reinterpret_cast<omniruntime::vec::Vector<int32_t>*>(vector)->SetValue(i, *row->getInt(inputColumn));
                break;
            case omniruntime::type::DataTypeId::OMNI_LONG:
            case omniruntime::type::DataTypeId::OMNI_TIME_WITHOUT_TIME_ZONE:
            case omniruntime::type::DataTypeId::OMNI_TIMESTAMP:
            case omniruntime::type::DataTypeId::OMNI_TIMESTAMP_WITHOUT_TIME_ZONE:
            case omniruntime::type::DataTypeId::OMNI_TIMESTAMP_WITH_TIME_ZONE:
            case omniruntime::type::DataTypeId::OMNI_TIMESTAMP_WITH_LOCAL_TIME_ZONE:
            case omniruntime::type::DataTypeId::OMNI_DECIMAL64:
                reinterpret_cast<omniruntime::vec::Vector<int64_t>*>(vector)->SetValue(i, *row->getLong(inputColumn));
                break;
            case omniruntime::type::DataTypeId::OMNI_DOUBLE:
                reinterpret_cast<omniruntime::vec::Vector<double>*>(vector)->SetValue(
                    i, *reinterpret_cast<double*>(row->getLong(inputColumn)));
                break;
            case omniruntime::type::DataTypeId::OMNI_BOOLEAN:
                reinterpret_cast<omniruntime::vec::Vector<bool>*>(vector)->SetValue(
                    i, *row->getBool(inputColumn));
                break;
            case omniruntime::type::DataTypeId::OMNI_CHAR:
            case omniruntime::type::DataTypeId::OMNI_VARCHAR:
                reinterpret_cast<
                    omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>*>(vector)
                    ->SetValue(i, row->getStringView(inputColumn));
                break;
            case omniruntime::type::DataTypeId::OMNI_DECIMAL128:
                reinterpret_cast<omniruntime::vec::Vector<omniruntime::type::Decimal128>*>(vector)->SetValue(
                    i, *row->getDecimal128(inputColumn));
                break;
            default:
                THROW_LOGIC_EXCEPTION(
                    "Unsupported interval join output type: " + std::to_string(typeId));
        }
    }
}

omnistream::VectorBatch* BuildJoinBatch(
    const std::vector<std::pair<RowData*, RowData*>>& rows,
    const std::vector<int32_t>& leftTypes,
    const std::vector<int32_t>& rightTypes,
    int64_t outputTimestamp,
    bool hasOutputTimestamp)
{
    if (rows.empty()) {
        return nullptr;
    }
    std::vector<omniruntime::type::DataTypeId> outputTypes;
    outputTypes.reserve(leftTypes.size() + rightTypes.size());
    for (auto type : leftTypes) {
        outputTypes.push_back(static_cast<omniruntime::type::DataTypeId>(type));
    }
    for (auto type : rightTypes) {
        outputTypes.push_back(static_cast<omniruntime::type::DataTypeId>(type));
    }
    // Hold the batch with RAII so an unsupported output type thrown by FillOutputColumn (or any
    // other failure while filling) releases the batch and its vectors during stack unwinding.
    // Ownership is transferred to the caller only on the successful return path via release().
    std::unique_ptr<omnistream::VectorBatch> batch(
        omnistream::VectorBatch::CreateVectorBatch(static_cast<int32_t>(rows.size()), outputTypes));
    int32_t outputColumn = 0;
    for (int32_t i = 0; i < static_cast<int32_t>(leftTypes.size()); ++i) {
        FillOutputColumn(batch->Get(outputColumn), rows, true, i, leftTypes[i]);
        ++outputColumn;
    }
    for (int32_t i = 0; i < static_cast<int32_t>(rightTypes.size()); ++i) {
        FillOutputColumn(batch->Get(outputColumn), rows, false, i, rightTypes[i]);
        ++outputColumn;
    }
    for (int32_t i = 0; i < static_cast<int32_t>(rows.size()); ++i) {
        batch->setRowKind(i, RowKind::INSERT);
        if (hasOutputTimestamp) {
            // Element-triggered output carries the input element timestamp, mirroring
            // KeyedCoProcessOperator's TimestampedCollector.setTimestamp(element). Row-time
            // cleanup timers also carry the timer timestamp, while processing-time cleanup
            // output intentionally keeps the row timestamp unset (eraseTimestamp).
            batch->setTimestamp(i, outputTimestamp);
        }
    }
    return batch.release();
}

} // namespace interval_join_base_detail

template <typename K>
IntervalJoinOperatorBase<K>::IntervalJoinOperatorBase(const nlohmann::json& config, Output* output)
    : TableStreamOperator<K>(output)
{
    leftTypes_ = ParseTypes(config["leftInputTypes"]);
    rightTypes_ = ParseTypes(config["rightInputTypes"]);
    leftJoinKey_ = config["leftJoinKey"].get<std::vector<int32_t>>();
    rightJoinKey_ = config["rightJoinKey"].get<std::vector<int32_t>>();
    std::vector<int32_t> leftCharLengths = config.contains("leftCharLengths")
                                               ? config["leftCharLengths"].get<std::vector<int32_t>>()
                                               : std::vector<int32_t>(leftTypes_.size(), -1);
    std::vector<int32_t> rightCharLengths = config.contains("rightCharLengths")
                                                ? config["rightCharLengths"].get<std::vector<int32_t>>()
                                                : std::vector<int32_t>(rightTypes_.size(), -1);
    leftCharLengths.resize(leftTypes_.size(), -1);
    rightCharLengths.resize(rightTypes_.size(), -1);
    // The non-equi condition and null-key filtering live in the join function, mirroring
    // Flink's RowTimeIntervalJoin/ProcTimeIntervalJoin + IntervalJoinFunction split. A legacy
    // top-level nonEquiCondition is rejected because silently dropping it would change semantics.
    if (!config.contains("joinFunction") && config.contains("nonEquiCondition") &&
        !config["nonEquiCondition"].is_null()) {
        THROW_LOGIC_EXCEPTION(
            "IntervalJoin legacy top-level nonEquiCondition is no longer supported; "
            "re-plan with a joinFunction description object");
    }
    joinFunction_ = std::make_unique<RowTimeIntervalJoinFunction>(
        config.value("joinFunction", nlohmann::json::object()),
        leftTypes_,
        rightTypes_,
        leftCharLengths,
        rightCharLengths,
        leftJoinKey_,
        rightJoinKey_);
    joinType_ = config.contains("joinType") ? config["joinType"].get<std::string>() : "InnerJoin";
    leftOuter_ = joinType_ == "LeftOuterJoin" || joinType_ == "FullOuterJoin";
    rightOuter_ = joinType_ == "RightOuterJoin" || joinType_ == "FullOuterJoin";
    leftLowerBound_ = config["leftLowerBound"].get<int64_t>();
    leftUpperBound_ = config["leftUpperBound"].get<int64_t>();
    // Mirror Flink's implicit precondition: the planner rewrites inverted (negative-size)
    // windows into Filter/Pad pipelines (StreamExecIntervalJoin#createNegativeWindowSizeJoin),
    // so this operator must only ever see upper >= lower. Fail fast instead of silently
    // computing inverted bounds. Direct comparison avoids int64 overflow of (upper - lower).
    if (leftUpperBound_ < leftLowerBound_) {
        THROW_LOGIC_EXCEPTION(
            "IntervalJoin window size must be non-negative, but got leftLowerBound=" +
            std::to_string(leftLowerBound_) + ", leftUpperBound=" + std::to_string(leftUpperBound_));
    }
    leftRelativeSize_ = -leftLowerBound_;
    rightRelativeSize_ = leftUpperBound_;
    minCleanUpInterval_ = (leftRelativeSize_ + rightRelativeSize_) / 2;
    allowedLateness_ = config.value("allowedLateness", static_cast<int64_t>(0));
    if (allowedLateness_ < 0) {
        THROW_LOGIC_EXCEPTION("The allowed lateness must be non-negative.");
    }
}

template <typename K>
IntervalJoinOperatorBase<K>::~IntervalJoinOperatorBase() = default;

template <typename K>
std::vector<int32_t> IntervalJoinOperatorBase<K>::ParseTypes(const nlohmann::json& types)
{
    std::vector<int32_t> result;
    for (const auto& type : types) {
        result.push_back(static_cast<int32_t>(LogicalType::flinkTypeToOmniTypeId(type.get<std::string>())));
    }
    return result;
}

template <typename K>
void IntervalJoinOperatorBase<K>::open()
{
    std::vector<int32_t> leftKeyTypes;
    std::vector<int32_t> rightKeyTypes;
    for (auto index : leftJoinKey_) {
        leftKeyTypes.push_back(static_cast<int32_t>(leftTypes_[index]));
    }
    for (auto index : rightJoinKey_) {
        rightKeyTypes.push_back(static_cast<int32_t>(rightTypes_[index]));
    }
    // Mirror WindowJoinOperator: an equi join groups both inputs with the same key layout, so
    // mismatched key types would silently split equal values into different key groups.
    if (leftKeyTypes != rightKeyTypes) {
        THROW_LOGIC_EXCEPTION("Left key types do not match right key types");
    }
    internalTimerService_ =
        this->template getInternalTimerService<VoidNamespace>("user-timers", new VoidNamespaceSerializer(), this);

    auto* runtimeContext = this->getRuntimeContext();
    auto* leftCacheDescriptor = new MapStateDescriptor<int64_t, std::shared_ptr<IntervalJoinCache>>(
        "IntervalJoinLeftCache",
        new LongSerializer(),
        CreateLeftCacheSerializer());
    leftCacheDescriptor->setKeyValueBackendTypeId(
        BackendDataType::BIGINT_BK, BackendDataType::INTERVAL_JOIN_CACHE_BK);
    leftCache_ =
        runtimeContext->template getMapState<int64_t, std::shared_ptr<IntervalJoinCache>>(leftCacheDescriptor);

    auto* rightCacheDescriptor = new MapStateDescriptor<int64_t, std::shared_ptr<IntervalJoinCache>>(
        "IntervalJoinRightCache",
        new LongSerializer(),
        CreateRightCacheSerializer());
    rightCacheDescriptor->setKeyValueBackendTypeId(
        BackendDataType::BIGINT_BK, BackendDataType::INTERVAL_JOIN_CACHE_BK);
    rightCache_ =
        runtimeContext->template getMapState<int64_t, std::shared_ptr<IntervalJoinCache>>(rightCacheDescriptor);

    auto* leftTimerDescriptor =
        new ValueStateDescriptor<int64_t>("IntervalJoinLeftTimerState", new LongSerializer());
    leftTimerState_ = runtimeContext->template getState<int64_t>(leftTimerDescriptor);
    auto* rightTimerDescriptor =
        new ValueStateDescriptor<int64_t>("IntervalJoinRightTimerState", new LongSerializer());
    rightTimerState_ = runtimeContext->template getState<int64_t>(rightTimerDescriptor);

    keySelectorLeft_ = std::make_unique<KeySelector<K>>(leftKeyTypes, leftJoinKey_);
    keySelectorRight_ = std::make_unique<KeySelector<K>>(rightKeyTypes, rightJoinKey_);

    joinFunction_->open();
}

template <typename K>
void IntervalJoinOperatorBase<K>::close()
{
    AbstractStreamOperator<K>::close();
}

template <typename K>
void IntervalJoinOperatorBase<K>::processBatch1(StreamRecord* element)
{
    auto record = std::unique_ptr<StreamRecord>(element);
    processBatch(reinterpret_cast<omnistream::VectorBatch*>(record->getValue()), true);
}

template <typename K>
void IntervalJoinOperatorBase<K>::processBatch2(StreamRecord* element)
{
    auto record = std::unique_ptr<StreamRecord>(element);
    processBatch(reinterpret_cast<omnistream::VectorBatch*>(record->getValue()), false);
}

template <typename K>
void IntervalJoinOperatorBase<K>::processElement1(StreamRecord*)
{
}

template <typename K>
void IntervalJoinOperatorBase<K>::processElement2(StreamRecord*)
{
}

template <typename K>
void IntervalJoinOperatorBase<K>::ProcessWatermark1(Watermark* watermark)
{
    ProcessWatermarkInternal(0, watermark);
}

template <typename K>
void IntervalJoinOperatorBase<K>::ProcessWatermark2(Watermark* watermark)
{
    ProcessWatermarkInternal(1, watermark);
}

template <typename K>
void IntervalJoinOperatorBase<K>::ProcessWatermarkStatus1(WatermarkStatus* watermarkStatus)
{
    ProcessWatermarkStatusInternal(0, watermarkStatus);
}

template <typename K>
void IntervalJoinOperatorBase<K>::ProcessWatermarkStatus2(WatermarkStatus* watermarkStatus)
{
    ProcessWatermarkStatusInternal(1, watermarkStatus);
}

template <typename K>
void IntervalJoinOperatorBase<K>::onEventTime(TimerHeapInternalTimer<K, VoidNamespace>* timer)
{
    if (UsesEventTime()) {
        HandleCleanupTimer(timer);
    }
}

template <typename K>
void IntervalJoinOperatorBase<K>::onProcessingTime(TimerHeapInternalTimer<K, VoidNamespace>* timer)
{
    if (!UsesEventTime()) {
        HandleCleanupTimer(timer);
    }
}

template <typename K>
void IntervalJoinOperatorBase<K>::HandleCleanupTimer(TimerHeapInternalTimer<K, VoidNamespace>* timer)
{
    if (timer == nullptr) {
        return;
    }
    this->setCurrentKey(timer->getKey());
    UpdateOperatorTime();
    int64_t timestamp = timer->getTimestamp();
    bool hasOutputTimestamp = UsesEventTime();

    int64_t leftCleanUpTime = 0;
    if (leftTimerState_->getIfPresent(leftCleanUpTime) && timestamp == leftCleanUpTime) {
        rightExpirationTime_ = CalculateExpirationTime(leftOperatorTime_, rightRelativeSize_);
        RemoveExpiredRows(rightCache_, leftTimerState_, false, timestamp, hasOutputTimestamp);
    }

    int64_t rightCleanUpTime = 0;
    if (rightTimerState_->getIfPresent(rightCleanUpTime) && timestamp == rightCleanUpTime) {
        leftExpirationTime_ = CalculateExpirationTime(rightOperatorTime_, leftRelativeSize_);
        RemoveExpiredRows(leftCache_, rightTimerState_, true, timestamp, hasOutputTimestamp);
    }
}

template <typename K>
void IntervalJoinOperatorBase<K>::initializeState(
    StreamTaskStateInitializerImpl* initializer, TypeSerializer* keySerializer)
{
    AbstractStreamOperator<K>::SetOperatorID(TwoInputStreamOperator::GetOperatorID().toString());
    AbstractStreamOperator<K>::initializeState(initializer, keySerializer);
}

template <typename K>
std::shared_ptr<omnistream::TaskMetricGroup> IntervalJoinOperatorBase<K>::GetMectrics()
{
    return this->metrics;
}

template <typename K>
void IntervalJoinOperatorBase<K>::ProcessWatermarkInternal(int32_t index, Watermark* watermark)
{
    if (this->combinedWatermark->UpdateWatermark(index, watermark->getTimestamp())) {
        Watermark combined(this->combinedWatermark->GetCombinedWatermark());
        if (this->timeServiceManager != nullptr) {
            this->timeServiceManager->advanceWatermark(&combined);
        }
        Watermark delayed(combined.getTimestamp() - getMaxOutputDelay());
        this->output->emitWatermark(&delayed);
    }
}

template <typename K>
void IntervalJoinOperatorBase<K>::ProcessWatermarkStatusInternal(
    int32_t index, WatermarkStatus* watermarkStatus)
{
    bool wasIdle = this->combinedWatermark->IsIdle();
    if (this->combinedWatermark->UpdateStatus(index, watermarkStatus->IsIdle())) {
        Watermark combined(this->combinedWatermark->GetCombinedWatermark());
        if (this->timeServiceManager != nullptr) {
            this->timeServiceManager->advanceWatermark(&combined);
        }
        Watermark delayed(combined.getTimestamp() - getMaxOutputDelay());
        this->output->emitWatermark(&delayed);
    }
    bool nowIdle = this->combinedWatermark->IsIdle();
    if (nowIdle != wasIdle) {
        this->output->emitWatermarkStatus(nowIdle ? WatermarkStatus::idle() : WatermarkStatus::active());
    }
}

template <typename K>
int64_t IntervalJoinOperatorBase<K>::CalculateExpirationTime(int64_t operatorTime, int64_t relativeSize) const
{
    if (operatorTime < INT64_MAX) {
        return operatorTime - relativeSize - allowedLateness_ - 1;
    }
    return INT64_MAX;
}

template <typename K>
void IntervalJoinOperatorBase<K>::EmitMatches(
    std::vector<std::pair<RowData*, RowData*>>& matches,
    int64_t outputTimestamp,
    bool hasOutputTimestamp)
{
    if (matches.empty()) {
        return;
    }
    auto* batch = interval_join_base_detail::BuildJoinBatch(
        matches, leftTypes_, rightTypes_, outputTimestamp, hasOutputTimestamp);
    if (batch != nullptr) {
        // Output contract: downstream chaining/record-writer outputs treat the argument as a
        // StreamRecord, so the batch must be wrapped here (same as WatermarkAssignerOperator).
        this->output->collect(new StreamRecord(batch));
    }
    matches.clear();
}

template <typename K>
void IntervalJoinOperatorBase<K>::processBatch(omnistream::VectorBatch* batch, bool isLeft)
{
    auto batchGuard = std::unique_ptr<omnistream::VectorBatch>(batch);
    if (batchGuard == nullptr) {
        return;
    }
    auto* keySelector = isLeft ? keySelectorLeft_.get() : keySelectorRight_.get();
    int32_t rowCount = batchGuard->GetRowCount();
    for (int32_t rowIndex = 0; rowIndex < rowCount; ++rowIndex) {
        K key = keySelector->getKey(batchGuard.get(), rowIndex);
        this->setCurrentKey(key);
        int64_t triggerTimestamp = batchGuard->getTimestamp(rowIndex);
        std::shared_ptr<RowData> row(batchGuard->extractRowData(rowIndex));
        // Flink reads the operator clock at the beginning of every processElement call. Refresh
        // per row (not per batch) so row-cache keys and expiration boundaries stay aligned with
        // Flink for both time domains.
        UpdateOperatorTime();
        if (isLeft) {
            ProcessLeftRow(row, triggerTimestamp);
        } else {
            ProcessRightRow(row, triggerTimestamp);
        }
    }
}

template <typename K>
void IntervalJoinOperatorBase<K>::ProcessLeftRow(
    const std::shared_ptr<RowData>& leftRow, int64_t triggerTimestamp)
{
    int64_t timeForLeftRow = GetTimeForLeftRow(leftRow.get());
    int64_t rightQualifiedLowerBound = timeForLeftRow - rightRelativeSize_;
    int64_t rightQualifiedUpperBound = timeForLeftRow + leftRelativeSize_;
    bool emitted = false;
    std::vector<std::pair<RowData*, RowData*>> matches;
    std::vector<std::pair<int64_t, std::shared_ptr<IntervalJoinCache>>> updates;
    std::vector<int64_t> expiredKeys;
    // RocksDB's MapState iterator owns the deserialized caches and frees them on reset (and on
    // page rollover). Keep every cache that contributed a row to `matches` alive until after
    // EmitMatches, mirroring Flink where the cached RowData stay reachable while emitted.
    std::vector<std::shared_ptr<IntervalJoinCache>> pinnedCaches;
    joinFunction_->setJoinKey(leftRow.get(), true);

    if (rightExpirationTime_ < rightQualifiedUpperBound) {
        rightExpirationTime_ = CalculateExpirationTime(leftOperatorTime_, rightRelativeSize_);
        auto iterator = rightCache_->iteratorV2();
        while (iterator->hasNext()) {
            auto& entry = iterator->next();
            auto keyOption = entry.getKey();
            auto valueOption = entry.getValue();
            if (!keyOption.has_value() || !valueOption.has_value()) {
                continue;
            }
            int64_t rightTime = keyOption.value();
            std::shared_ptr<IntervalJoinCache> cache = valueOption.value();
            bool entryUpdated = false;
            bool cachePinned = false;
            auto pinCache = [&]() {
                if (!cachePinned) {
                    pinnedCaches.push_back(cache);
                    cachePinned = true;
                }
            };
            if (rightTime >= rightQualifiedLowerBound && rightTime <= rightQualifiedUpperBound) {
                for (auto& cached : *cache) {
                    bool matched = joinFunction_->join(leftRow.get(), cached.first.get());
                    if (matched) {
                        pinCache();
                        matches.emplace_back(leftRow.get(), cached.first.get());
                        emitted = true;
                        if (rightOuter_ && !cached.second) {
                            cached.second = true;
                            entryUpdated = true;
                        }
                    }
                }
                if (entryUpdated) {
                    updates.emplace_back(rightTime, cache);
                }
            }
            if (rightTime <= rightExpirationTime_) {
                if (rightOuter_) {
                    for (auto& cached : *cache) {
                        if (!cached.second) {
                            pinCache();
                            matches.emplace_back(nullptr, cached.first.get());
                        }
                    }
                }
                expiredKeys.push_back(rightTime);
            }
        }
        iterator.reset();
        for (auto& update : updates) {
            rightCache_->put(update.first, update.second);
        }
    }

    if (rightOperatorTime_ < rightQualifiedUpperBound) {
        auto existing = leftCache_->get(timeForLeftRow);
        std::shared_ptr<IntervalJoinCache> cache =
            existing.has_value() ? existing.value() : std::make_shared<IntervalJoinCache>();
        cache->emplace_back(leftRow, emitted);
        leftCache_->put(timeForLeftRow, cache);
        int64_t timerValue = 0;
        if (!rightTimerState_->getIfPresent(timerValue)) {
            RegisterCleanUpTimer(timeForLeftRow, true);
        }
    } else if (!emitted && leftOuter_) {
        matches.emplace_back(leftRow.get(), nullptr);
    }
    EmitMatches(matches, triggerTimestamp, true);
    // Evict expired entries only after emitting: matches/padding may reference rows owned
    // by these cache entries (same ordering as Flink's emit-then-remove).
    for (auto key : expiredKeys) {
        rightCache_->remove(key);
    }
}

template <typename K>
void IntervalJoinOperatorBase<K>::ProcessRightRow(
    const std::shared_ptr<RowData>& rightRow, int64_t triggerTimestamp)
{
    int64_t timeForRightRow = GetTimeForRightRow(rightRow.get());
    int64_t leftQualifiedLowerBound = timeForRightRow - leftRelativeSize_;
    int64_t leftQualifiedUpperBound = timeForRightRow + rightRelativeSize_;
    bool emitted = false;
    std::vector<std::pair<RowData*, RowData*>> matches;
    std::vector<std::pair<int64_t, std::shared_ptr<IntervalJoinCache>>> updates;
    std::vector<int64_t> expiredKeys;
    std::vector<std::shared_ptr<IntervalJoinCache>> pinnedCaches;
    joinFunction_->setJoinKey(rightRow.get(), false);

    if (leftExpirationTime_ < leftQualifiedUpperBound) {
        leftExpirationTime_ = CalculateExpirationTime(rightOperatorTime_, leftRelativeSize_);
        auto iterator = leftCache_->iteratorV2();
        while (iterator->hasNext()) {
            auto& entry = iterator->next();
            auto keyOption = entry.getKey();
            auto valueOption = entry.getValue();
            if (!keyOption.has_value() || !valueOption.has_value()) {
                continue;
            }
            int64_t leftTime = keyOption.value();
            std::shared_ptr<IntervalJoinCache> cache = valueOption.value();
            bool entryUpdated = false;
            bool cachePinned = false;
            auto pinCache = [&]() {
                if (!cachePinned) {
                    pinnedCaches.push_back(cache);
                    cachePinned = true;
                }
            };
            if (leftTime >= leftQualifiedLowerBound && leftTime <= leftQualifiedUpperBound) {
                for (auto& cached : *cache) {
                    bool matched = joinFunction_->join(cached.first.get(), rightRow.get());
                    if (matched) {
                        pinCache();
                        matches.emplace_back(cached.first.get(), rightRow.get());
                        emitted = true;
                        if (leftOuter_ && !cached.second) {
                            cached.second = true;
                            entryUpdated = true;
                        }
                    }
                }
                if (entryUpdated) {
                    updates.emplace_back(leftTime, cache);
                }
            }
            if (leftTime <= leftExpirationTime_) {
                if (leftOuter_) {
                    for (auto& cached : *cache) {
                        if (!cached.second) {
                            pinCache();
                            matches.emplace_back(cached.first.get(), nullptr);
                        }
                    }
                }
                expiredKeys.push_back(leftTime);
            }
        }
        iterator.reset();
        for (auto& update : updates) {
            leftCache_->put(update.first, update.second);
        }
    }

    if (leftOperatorTime_ < leftQualifiedUpperBound) {
        auto existing = rightCache_->get(timeForRightRow);
        std::shared_ptr<IntervalJoinCache> cache =
            existing.has_value() ? existing.value() : std::make_shared<IntervalJoinCache>();
        cache->emplace_back(rightRow, emitted);
        rightCache_->put(timeForRightRow, cache);
        int64_t timerValue = 0;
        if (!leftTimerState_->getIfPresent(timerValue)) {
            RegisterCleanUpTimer(timeForRightRow, false);
        }
    } else if (!emitted && rightOuter_) {
        matches.emplace_back(nullptr, rightRow.get());
    }
    EmitMatches(matches, triggerTimestamp, true);
    for (auto key : expiredKeys) {
        leftCache_->remove(key);
    }
}

template <typename K>
void IntervalJoinOperatorBase<K>::RegisterCleanUpTimer(int64_t rowTime, bool leftRow)
{
    if (leftRow) {
        int64_t cleanUpTime =
            rowTime + leftRelativeSize_ + minCleanUpInterval_ + allowedLateness_ + 1;
        RegisterTimer(cleanUpTime);
        rightTimerState_->update(cleanUpTime);
    } else {
        int64_t cleanUpTime =
            rowTime + rightRelativeSize_ + minCleanUpInterval_ + allowedLateness_ + 1;
        RegisterTimer(cleanUpTime);
        leftTimerState_->update(cleanUpTime);
    }
}

template <typename K>
void IntervalJoinOperatorBase<K>::RemoveExpiredRows(
    MapState<int64_t, std::shared_ptr<IntervalJoinCache>>* cache,
    ValueState<int64_t>* timerState,
    bool removeLeft,
    int64_t outputTimestamp,
    bool hasOutputTimestamp)
{
    std::vector<std::pair<RowData*, RowData*>> padding;
    std::vector<int64_t> expiredKeys;
    // Pin iterator-owned caches whose rows are emitted as padding; RocksDB frees the
    // deserialized values when the iterator is reset or paged.
    std::vector<std::shared_ptr<IntervalJoinCache>> pinnedCaches;
    int64_t earliestTimestamp = -1;
    int64_t expirationTime = removeLeft ? leftExpirationTime_ : rightExpirationTime_;
    auto iterator = cache->iteratorV2();
    while (iterator->hasNext()) {
        auto& entry = iterator->next();
        auto keyOption = entry.getKey();
        auto valueOption = entry.getValue();
        if (!keyOption.has_value() || !valueOption.has_value()) {
            continue;
        }
        int64_t rowTime = keyOption.value();
        std::shared_ptr<IntervalJoinCache> rows = valueOption.value();
        if (rowTime <= expirationTime) {
            bool cachePinned = false;
            auto pinCache = [&]() {
                if (!cachePinned) {
                    pinnedCaches.push_back(rows);
                    cachePinned = true;
                }
            };
            if (removeLeft && leftOuter_) {
                for (auto& cached : *rows) {
                    if (!cached.second) {
                        pinCache();
                        padding.emplace_back(cached.first.get(), nullptr);
                    }
                }
            } else if (!removeLeft && rightOuter_) {
                for (auto& cached : *rows) {
                    if (!cached.second) {
                        pinCache();
                        padding.emplace_back(nullptr, cached.first.get());
                    }
                }
            }
            expiredKeys.push_back(rowTime);
        } else if (rowTime < earliestTimestamp || earliestTimestamp < 0) {
            earliestTimestamp = rowTime;
        }
    }
    iterator.reset();
    EmitMatches(padding, outputTimestamp, hasOutputTimestamp);
    // Evict expired entries only after emitting: padding may reference rows owned by the
    // removed cache entries (same ordering as Flink's emit-then-remove).
    for (auto key : expiredKeys) {
        cache->remove(key);
    }
    if (earliestTimestamp > 0) {
        RegisterCleanUpTimer(earliestTimestamp, removeLeft);
    } else {
        timerState->clear();
        cache->clear();
    }
}

template class IntervalJoinOperatorBase<std::shared_ptr<RowData>>;

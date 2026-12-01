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

#pragma once

#include <algorithm>
#include <cstdint>
#include <exception>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "OmniOperatorJIT/core/src/vector/large_string_container.h"
#include "OmniOperatorJIT/core/src/vector/unsafe_vector.h"
#include "core/api/common/state/MapState.h"
#include "core/api/common/state/MapStateDescriptor.h"
#include "core/api/common/state/ValueState.h"
#include "core/api/common/state/ValueStateDescriptor.h"
#include "core/typeutils/LongSerializer.h"
#include "runtime/state/VoidNamespace.h"
#include "runtime/state/VoidNamespaceSerializer.h"
#include "streaming/api/operators/Triggerable.h"
#include "streaming/api/operators/TwoInputStreamOperator.h"
#include "runtime/watermark/WatermarkStatus.h"
#include "streaming/runtime/streamrecord/StreamRecord.h"
#include "table/data/RowData.h"
#include "table/data/RowKind.h"
#include "table/data/vectorbatch/VectorBatch.h"
#include "table/runtime/keyselector/KeySelector.h"
#include "table/runtime/operators/InternalTimerServiceImpl.h"
#include "table/runtime/operators/TableStreamOperator.h"
#include "table/runtime/operators/join/interval/IntervalJoinCache.h"
#include "table/runtime/operators/join/interval/IntervalJoinCacheSerializer.h"
#include "table/runtime/operators/join/interval/RowTimeIntervalJoinFunction.h"
#include "table/types/logical/LogicalType.h"

namespace interval_join_detail {

inline void FillOutputColumn(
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

inline omnistream::VectorBatch* BuildJoinBatch(
    const std::vector<std::pair<RowData*, RowData*>>& rows,
    const std::vector<int32_t>& leftTypes,
    const std::vector<int32_t>& rightTypes,
    int64_t outputTimestamp)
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
    auto* batch = omnistream::VectorBatch::CreateVectorBatch(static_cast<int32_t>(rows.size()), outputTypes);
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
        // Match Flink's TimestampedCollector: every row emitted by this join carries the
        // timestamp of the input element (or timer) that triggered the join.
        batch->setTimestamp(i, outputTimestamp);
    }
    return batch;
}

inline std::string StripFlinkTypeExtras(std::string type)
{
    static const std::string nullSuffix = " NOT NULL";
    if (type.size() >= nullSuffix.size() &&
        type.compare(type.size() - nullSuffix.size(), nullSuffix.size(), nullSuffix) == 0) {
        type.resize(type.size() - nullSuffix.size());
    }
    return type;
}

inline bool TryGetTimestampPrecision(const std::string& rawType, int32_t* precision)
{
    const std::string type = StripFlinkTypeExtras(rawType);
    static const std::vector<std::string> prefixes = {
        "TIMESTAMP_WITHOUT_TIME_ZONE(",
        "TIMESTAMP_WITH_LOCAL_TIME_ZONE(",
        "TIMESTAMP_LTZ(",
        "TIMESTAMP("};
    for (const auto& prefix : prefixes) {
        if (type.rfind(prefix, 0) != 0) {
            continue;
        }
        const size_t end = type.find(')', prefix.size());
        if (end == std::string::npos) {
            return false;
        }
        try {
            *precision = std::stoi(type.substr(prefix.size(), end - prefix.size()));
        } catch (const std::exception&) {
            return false;
        }
        return true;
    }
    return false;
}

inline bool IsTimestampTypeId(int32_t typeId)
{
    return typeId == static_cast<int32_t>(omniruntime::type::DataTypeId::OMNI_TIMESTAMP) ||
           typeId ==
               static_cast<int32_t>(omniruntime::type::DataTypeId::OMNI_TIMESTAMP_WITHOUT_TIME_ZONE) ||
           typeId == static_cast<int32_t>(
                         omniruntime::type::DataTypeId::OMNI_TIMESTAMP_WITH_LOCAL_TIME_ZONE);
}

inline void ValidateTimeColumn(const std::string& rawType, int32_t typeId, const char* side)
{
    const std::string type = StripFlinkTypeExtras(rawType);
    if (type.rfind("TIMESTAMP_WITH_TIME_ZONE", 0) == 0) {
        THROW_LOGIC_EXCEPTION(
            std::string("RowTimeIntervalJoin ") + side +
            " time column must not be a zoned timestamp, but got " + type);
    }
    if (!IsTimestampTypeId(typeId)) {
        THROW_LOGIC_EXCEPTION(
            std::string("RowTimeIntervalJoin ") + side +
            " time column must be TIMESTAMP(p)/TIMESTAMP_LTZ(p) with p in [0,3], but got type id " +
            std::to_string(typeId) + " (" + type + ")");
    }
    int32_t precision = 0;
    if (TryGetTimestampPrecision(rawType, &precision) && (precision < 0 || precision > 3)) {
        THROW_LOGIC_EXCEPTION(
            std::string("RowTimeIntervalJoin ") + side +
            " time column precision must be in [0,3], but got " + type);
    }
}

} // namespace interval_join_detail

template <typename K>
class RowTimeIntervalJoinOperator : public TableStreamOperator<K>,
                                    public Triggerable<K, VoidNamespace>,
                                    public TwoInputStreamOperator {
public:
    RowTimeIntervalJoinOperator(const nlohmann::json& config, Output* output)
        : TableStreamOperator<K>(output)
    {
        leftTypes_ = ParseTypes(config["leftInputTypes"]);
        rightTypes_ = ParseTypes(config["rightInputTypes"]);
        leftJoinKey_ = config["leftJoinKey"].get<std::vector<int32_t>>();
        rightJoinKey_ = config["rightJoinKey"].get<std::vector<int32_t>>();
        // Declared CHAR lengths (one entry per column, -1 for non-CHAR). Carried separately from
        // leftInputTypes because the type name only contains "CHAR" without its length. Used to
        // blank-pad/truncate CHAR non-equi operands to Flink's fixed-length semantics.
        std::vector<int32_t> leftCharLengths = config.contains("leftCharLengths")
                                                   ? config["leftCharLengths"].get<std::vector<int32_t>>()
                                                   : std::vector<int32_t>(leftTypes_.size(), -1);
        std::vector<int32_t> rightCharLengths = config.contains("rightCharLengths")
                                                    ? config["rightCharLengths"].get<std::vector<int32_t>>()
                                                    : std::vector<int32_t>(rightTypes_.size(), -1);
        leftCharLengths.resize(leftTypes_.size(), -1);
        rightCharLengths.resize(rightTypes_.size(), -1);
        // The non-equi condition and null-key filtering now live in the join function, mirroring
        // Flink's RowTimeIntervalJoin/IntervalJoinFunction split. A legacy top-level
        // nonEquiCondition is rejected because silently dropping it would change join semantics.
        if (!config.contains("joinFunction") && config.contains("nonEquiCondition") &&
            !config["nonEquiCondition"].is_null()) {
            THROW_LOGIC_EXCEPTION(
                "RowTimeIntervalJoin legacy top-level nonEquiCondition is no longer supported; "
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
        leftTimeIdx_ = config["leftTimeIndex"].get<int32_t>();
        rightTimeIdx_ = config["rightTimeIndex"].get<int32_t>();
        leftLowerBound_ = config["leftLowerBound"].get<int64_t>();
        leftUpperBound_ = config["leftUpperBound"].get<int64_t>();
        // Mirror Flink's implicit precondition: the planner rewrites inverted (negative-size)
        // windows into Filter/Pad pipelines (StreamExecIntervalJoin#createNegativeWindowSizeJoin),
        // so this operator must only ever see upper >= lower. Fail fast instead of silently
        // computing inverted bounds. Direct comparison avoids int64 overflow of (upper - lower).
        if (leftUpperBound_ < leftLowerBound_) {
            THROW_LOGIC_EXCEPTION(
                "RowTimeIntervalJoin window size must be non-negative, but got leftLowerBound=" +
                std::to_string(leftLowerBound_) + ", leftUpperBound=" + std::to_string(leftUpperBound_));
        }
        leftRelativeSize_ = -leftLowerBound_;
        rightRelativeSize_ = leftUpperBound_;
        minCleanUpInterval_ = (leftRelativeSize_ + rightRelativeSize_) / 2;
        allowedLateness_ = config.value("allowedLateness", static_cast<int64_t>(0));
        if (allowedLateness_ < 0) {
            THROW_LOGIC_EXCEPTION("The allowed lateness must be non-negative.");
        }

        if (leftTimeIdx_ < 0 || leftTimeIdx_ >= static_cast<int32_t>(leftTypes_.size())
            || rightTimeIdx_ < 0 || rightTimeIdx_ >= static_cast<int32_t>(rightTypes_.size())) {
            THROW_LOGIC_EXCEPTION("RowTimeIntervalJoin time index is out of range");
        }
        interval_join_detail::ValidateTimeColumn(
            config["leftInputTypes"].at(static_cast<size_t>(leftTimeIdx_)).get<std::string>(),
            leftTypes_[leftTimeIdx_],
            "left");
        interval_join_detail::ValidateTimeColumn(
            config["rightInputTypes"].at(static_cast<size_t>(rightTimeIdx_)).get<std::string>(),
            rightTypes_[rightTimeIdx_],
            "right");
    }

    ~RowTimeIntervalJoinOperator() override = default;

    void open() override
    {
        internalTimerService_ =
            this->template getInternalTimerService<VoidNamespace>("user-timers", new VoidNamespaceSerializer(), this);

        auto* runtimeContext = this->getRuntimeContext();
        auto* leftCacheDescriptor = new MapStateDescriptor<int64_t, std::shared_ptr<IntervalJoinCache>>(
            "IntervalJoinLeftCache",
            new LongSerializer(),
            new IntervalJoinCacheSerializer(static_cast<int32_t>(leftTypes_.size())));
        leftCacheDescriptor->setKeyValueBackendTypeId(
            BackendDataType::BIGINT_BK, BackendDataType::INTERVAL_JOIN_CACHE_BK);
        leftCache_ =
            runtimeContext->template getMapState<int64_t, std::shared_ptr<IntervalJoinCache>>(leftCacheDescriptor);

        auto* rightCacheDescriptor = new MapStateDescriptor<int64_t, std::shared_ptr<IntervalJoinCache>>(
            "IntervalJoinRightCache",
            new LongSerializer(),
            new IntervalJoinCacheSerializer(static_cast<int32_t>(rightTypes_.size())));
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

        std::vector<int32_t> leftKeyTypes;
        std::vector<int32_t> rightKeyTypes;
        for (auto index : leftJoinKey_) {
            leftKeyTypes.push_back(static_cast<int32_t>(leftTypes_[index]));
        }
        for (auto index : rightJoinKey_) {
            rightKeyTypes.push_back(static_cast<int32_t>(rightTypes_[index]));
        }
        keySelectorLeft_ = std::make_unique<KeySelector<K>>(leftKeyTypes, leftJoinKey_);
        keySelectorRight_ = std::make_unique<KeySelector<K>>(rightKeyTypes, rightJoinKey_);

        joinFunction_->open();
    }

    void close() override
    {
        AbstractStreamOperator<K>::close();
    }

    void processBatch1(StreamRecord* element) override
    {
        auto record = std::unique_ptr<StreamRecord>(element);
        processBatch(reinterpret_cast<omnistream::VectorBatch*>(record->getValue()), true);
    }

    void processBatch2(StreamRecord* element) override
    {
        auto record = std::unique_ptr<StreamRecord>(element);
        processBatch(reinterpret_cast<omnistream::VectorBatch*>(record->getValue()), false);
    }

    void processElement1(StreamRecord* element) override
    {
    }

    void processElement2(StreamRecord* element) override
    {
    }

    void ProcessWatermark1(Watermark* watermark) override
    {
        ProcessWatermarkInternal(0, watermark);
    }

    void ProcessWatermark2(Watermark* watermark) override
    {
        ProcessWatermarkInternal(1, watermark);
    }

    void ProcessWatermarkStatus1(WatermarkStatus* watermarkStatus) override
    {
        ProcessWatermarkStatusInternal(0, watermarkStatus);
    }

    void ProcessWatermarkStatus2(WatermarkStatus* watermarkStatus) override
    {
        ProcessWatermarkStatusInternal(1, watermarkStatus);
    }

    void onEventTime(TimerHeapInternalTimer<K, VoidNamespace>* timer) override
    {
        this->setCurrentKey(timer->getKey());
        UpdateOperatorTime();
        int64_t timestamp = timer->getTimestamp();

        int64_t leftCleanUpTime = 0;
        if (leftTimerState_->getIfPresent(leftCleanUpTime) && timestamp == leftCleanUpTime) {
            rightExpirationTime_ = CalculateExpirationTime(leftOperatorTime_, rightRelativeSize_);
            RemoveExpiredRows(rightCache_, leftTimerState_, false, timestamp);
        }

        int64_t rightCleanUpTime = 0;
        if (rightTimerState_->getIfPresent(rightCleanUpTime) && timestamp == rightCleanUpTime) {
            leftExpirationTime_ = CalculateExpirationTime(rightOperatorTime_, leftRelativeSize_);
            RemoveExpiredRows(leftCache_, rightTimerState_, true, timestamp);
        }
    }

    void onProcessingTime(TimerHeapInternalTimer<K, VoidNamespace>* timer) override
    {
        THROW_LOGIC_EXCEPTION("RowTimeIntervalJoinOperator only supports event time");
    }

    void initializeState(StreamTaskStateInitializerImpl* initializer, TypeSerializer* keySerializer) override
    {
        AbstractStreamOperator<K>::SetOperatorID(TwoInputStreamOperator::GetOperatorID().toString());
        AbstractStreamOperator<K>::initializeState(initializer, keySerializer);
    }

    std::string getTypeName() override
    {
        return "RowTimeIntervalJoinOperator";
    }

    std::shared_ptr<omnistream::TaskMetricGroup> GetMectrics() override
    {
        return this->metrics;
    }

    int64_t getMaxOutputDelay() const
    {
        return std::max(leftRelativeSize_, rightRelativeSize_) + allowedLateness_;
    }

private:
    static std::vector<int32_t> ParseTypes(const nlohmann::json& types)
    {
        std::vector<int32_t> result;
        for (const auto& type : types) {
            result.push_back(static_cast<int32_t>(LogicalType::flinkTypeToOmniTypeId(type.get<std::string>())));
        }
        return result;
    }

    void ProcessWatermarkInternal(int32_t index, Watermark* watermark)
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

    // Mirrors the idle handling of Flink's StatusWatermarkValve + KeyedCoProcessOperatorWithWatermarkDelay:
    // an idle input no longer holds back the combined watermark, so the other input can advance
    // timers and emit the (delayed) watermark; when all inputs become idle the combined watermark is
    // flushed to the max, and the overall idle/active transition is propagated downstream.
    void ProcessWatermarkStatusInternal(int32_t index, WatermarkStatus* watermarkStatus)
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

    void UpdateOperatorTime()
    {
        int64_t watermark = internalTimerService_ != nullptr ? internalTimerService_->currentWatermark() : INT64_MIN;
        leftOperatorTime_ = watermark > 0 ? watermark : 0;
        rightOperatorTime_ = leftOperatorTime_;
    }

    int64_t CalculateExpirationTime(int64_t operatorTime, int64_t relativeSize) const
    {
        if (operatorTime < INT64_MAX) {
            return operatorTime - relativeSize - allowedLateness_ - 1;
        }
        return INT64_MAX;
    }

    void EmitMatches(std::vector<std::pair<RowData*, RowData*>>& matches, int64_t outputTimestamp)
    {
        if (matches.empty()) {
            return;
        }
        auto* batch = interval_join_detail::BuildJoinBatch(matches, leftTypes_, rightTypes_, outputTimestamp);
        if (batch != nullptr) {
            // Output contract: downstream chaining/record-writer outputs treat the argument as a
            // StreamRecord, so the batch must be wrapped here (same as WatermarkAssignerOperator).
            this->output->collect(new StreamRecord(batch));
        }
        matches.clear();
    }

    void processBatch(omnistream::VectorBatch* batch, bool isLeft)
    {
        auto batchGuard = std::unique_ptr<omnistream::VectorBatch>(batch);
        if (batchGuard == nullptr) {
            return;
        }
        // The watermark is constant within a batch, so refreshing the operator time once per
        // batch is equivalent to Flink's per-element updateOperatorTime() at the beginning of
        // every processElement.
        UpdateOperatorTime();
        auto* keySelector = isLeft ? keySelectorLeft_.get() : keySelectorRight_.get();
        int32_t rowCount = batchGuard->GetRowCount();
        for (int32_t rowIndex = 0; rowIndex < rowCount; ++rowIndex) {
            K key = keySelector->getKey(batchGuard.get(), rowIndex);
            this->setCurrentKey(key);
            int64_t triggerTimestamp = batchGuard->getTimestamp(rowIndex);
            std::shared_ptr<RowData> row(batchGuard->extractRowData(rowIndex));
            if (isLeft) {
                ProcessLeftRow(row, triggerTimestamp);
            } else {
                ProcessRightRow(row, triggerTimestamp);
            }
        }
    }

    void ProcessLeftRow(const std::shared_ptr<RowData>& leftRow, int64_t triggerTimestamp)
    {
        // Flink stores compact TIMESTAMP(p<=3) as epoch millis and getLong() on a null slot reads
        // zero, so treating a null time column as 0 preserves TimeIntervalJoin semantics.
        int64_t timeForLeftRow = leftRow->isNullAt(leftTimeIdx_) ? 0 : *leftRow->getLong(leftTimeIdx_);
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
        EmitMatches(matches, triggerTimestamp);
        // Evict expired entries only after emitting: matches/padding may reference rows owned
        // by these cache entries (same ordering as Flink's emit-then-remove).
        for (auto key : expiredKeys) {
            rightCache_->remove(key);
        }
    }

    void ProcessRightRow(const std::shared_ptr<RowData>& rightRow, int64_t triggerTimestamp)
    {
        // Flink stores compact TIMESTAMP(p<=3) as epoch millis and getLong() on a null slot reads
        // zero, so treating a null time column as 0 preserves TimeIntervalJoin semantics.
        int64_t timeForRightRow = rightRow->isNullAt(rightTimeIdx_) ? 0 : *rightRow->getLong(rightTimeIdx_);
        int64_t leftQualifiedLowerBound = timeForRightRow - leftRelativeSize_;
        int64_t leftQualifiedUpperBound = timeForRightRow + rightRelativeSize_;
        bool emitted = false;
        std::vector<std::pair<RowData*, RowData*>> matches;
        std::vector<std::pair<int64_t, std::shared_ptr<IntervalJoinCache>>> updates;
        std::vector<int64_t> expiredKeys;
        // See ProcessLeftRow: pin iterator-owned caches until after EmitMatches (RocksDB frees
        // deserialized values on iterator reset / page rollover).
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
        EmitMatches(matches, triggerTimestamp);
        // Evict expired entries only after emitting: matches/padding may reference rows owned
        // by these cache entries (same ordering as Flink's emit-then-remove).
        for (auto key : expiredKeys) {
            leftCache_->remove(key);
        }
    }

    void RegisterCleanUpTimer(int64_t rowTime, bool leftRow)
    {
        if (leftRow) {
            int64_t cleanUpTime =
                rowTime + leftRelativeSize_ + minCleanUpInterval_ + allowedLateness_ + 1;
            internalTimerService_->registerEventTimeTimer(VoidNamespace(), cleanUpTime);
            rightTimerState_->update(cleanUpTime);
        } else {
            int64_t cleanUpTime =
                rowTime + rightRelativeSize_ + minCleanUpInterval_ + allowedLateness_ + 1;
            internalTimerService_->registerEventTimeTimer(VoidNamespace(), cleanUpTime);
            leftTimerState_->update(cleanUpTime);
        }
    }

    void RemoveExpiredRows(
        MapState<int64_t, std::shared_ptr<IntervalJoinCache>>* cache,
        ValueState<int64_t>* timerState,
        bool removeLeft,
        int64_t outputTimestamp)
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
        EmitMatches(padding, outputTimestamp);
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

    std::vector<int32_t> leftTypes_;
    std::vector<int32_t> rightTypes_;
    std::vector<int32_t> leftJoinKey_;
    std::vector<int32_t> rightJoinKey_;
    std::string joinType_;
    bool leftOuter_ = false;
    bool rightOuter_ = false;
    int32_t leftTimeIdx_ = 0;
    int32_t rightTimeIdx_ = 0;
    int64_t leftLowerBound_ = 0;
    int64_t leftUpperBound_ = 0;
    int64_t leftRelativeSize_ = 0;
    int64_t rightRelativeSize_ = 0;
    int64_t minCleanUpInterval_ = 0;
    int64_t allowedLateness_ = 0;
    int64_t leftExpirationTime_ = 0;
    int64_t rightExpirationTime_ = 0;
    int64_t leftOperatorTime_ = 0;
    int64_t rightOperatorTime_ = 0;
    std::unique_ptr<RowTimeIntervalJoinFunction> joinFunction_;
    InternalTimerServiceImpl<K, VoidNamespace>* internalTimerService_ = nullptr;
    MapState<int64_t, std::shared_ptr<IntervalJoinCache>>* leftCache_ = nullptr;
    MapState<int64_t, std::shared_ptr<IntervalJoinCache>>* rightCache_ = nullptr;
    ValueState<int64_t>* leftTimerState_ = nullptr;
    ValueState<int64_t>* rightTimerState_ = nullptr;
    std::unique_ptr<KeySelector<K>> keySelectorLeft_;
    std::unique_ptr<KeySelector<K>> keySelectorRight_;
};

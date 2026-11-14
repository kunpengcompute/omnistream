/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
 * Licensed under the Mulan PSL v2.
 */
#include "table/runtime/operators/join/temporal/TemporalRowTimeJoinOperator.h"

#include <algorithm>
#include <cstring>
#include <iterator>
#include <limits>
#include <stdexcept>
#include <string_view>

#include "core/api/common/state/MapStateDescriptor.h"
#include "core/api/common/state/ValueStateDescriptor.h"
#include "core/typeutils/LongSerializer.h"
#include "table/data/util/RowDataUtil.h"
#include "table/data/vectorbatch/VectorBatch.h"
#include "OmniOperatorJIT/core/src/operator/execution_context.h"

template <typename KeyType>
TemporalRowTimeJoinOperator<KeyType>::TemporalRowTimeJoinOperator(const nlohmann::json& config, Output* output)
    : TableStreamOperator<KeyType>(output),
      leftTimeIndex_(config.at("leftTimeAttributeIndex").get<int>()),
      rightTimeIndex_(config.at("rightTimeAttributeIndex").get<int>()),
      leftKeyIndex_(config.at("leftJoinKey").get<std::vector<int32_t>>()),
      rightKeyIndex_(config.at("rightJoinKey").get<std::vector<int32_t>>()),
      leftOuter_(config.value("joinType", std::string("InnerJoin")) == "LeftOuterJoin"),
      minRetentionTime_(config.value("minRetentionTime", int64_t{0})),
      maxRetentionTime_(config.value("maxRetentionTime", int64_t{0})),
      stateCleaningEnabled_(minRetentionTime_ > 1)
{
    const auto joinType = config.value("joinType", std::string("InnerJoin"));
    if (joinType != "InnerJoin" && joinType != "LeftOuterJoin")
        throw std::invalid_argument("Temporal row-time join supports only inner and left outer joins");
    if (stateCleaningEnabled_ && maxRetentionTime_ < minRetentionTime_)
        throw std::invalid_argument("Temporal join maximum retention time is smaller than minimum");
    auto leftNames = config.at("leftInputTypes").get<std::vector<std::string>>();
    auto rightNames = config.at("rightInputTypes").get<std::vector<std::string>>();
    for (const auto& name : leftNames) {
        leftTypes_.push_back(LogicalType::flinkTypeToOmniTypeId(name));
    }
    for (const auto& name : rightNames) {
        rightTypes_.push_back(LogicalType::flinkTypeToOmniTypeId(name));
    }
    outputTypes_ = leftTypes_;
    outputTypes_.insert(outputTypes_.end(), rightTypes_.begin(), rightTypes_.end());
    filterNullKeys_ = config.value("filterNulls", std::vector<bool>(leftKeyIndex_.size(), true));
    if (filterNullKeys_.size() != leftKeyIndex_.size())
        throw std::invalid_argument("Temporal join null-key filter count does not match join keys");
    if (config.contains("nonEquiCondition") && !config["nonEquiCondition"].is_null()) {
        conditionDescription_ = config.at("nonEquiCondition");
        collectConditionFields(conditionDescription_);
    }
    for (auto type : outputTypes_) {
        switch (type) {
            case omniruntime::type::DataTypeId::OMNI_BOOLEAN:
            case omniruntime::type::DataTypeId::OMNI_INT:
            case omniruntime::type::DataTypeId::OMNI_LONG:
            case omniruntime::type::DataTypeId::OMNI_TIMESTAMP:
            case omniruntime::type::DataTypeId::OMNI_TIMESTAMP_WITHOUT_TIME_ZONE:
            case omniruntime::type::DataTypeId::OMNI_TIMESTAMP_WITH_LOCAL_TIME_ZONE:
            case omniruntime::type::DataTypeId::OMNI_CHAR:
            case omniruntime::type::DataTypeId::OMNI_VARCHAR: break;
            default: throw std::invalid_argument("Unsupported temporal join output type");
        }
    }
    if (leftKeyIndex_.empty() || leftKeyIndex_.size() != rightKeyIndex_.size() || leftTimeIndex_ < 0 ||
        leftTimeIndex_ >= static_cast<int>(leftTypes_.size()) || rightTimeIndex_ < 0 ||
        rightTimeIndex_ >= static_cast<int>(rightTypes_.size()))
        throw std::invalid_argument("Invalid temporal join key or time attribute index");
    std::vector<int> keyTypes;
    for (size_t i = 0; i < leftKeyIndex_.size(); ++i) {
        const int left = leftKeyIndex_[i], right = rightKeyIndex_[i];
        if (left < 0 || right < 0 || left >= static_cast<int>(leftTypes_.size()) ||
            right >= static_cast<int>(rightTypes_.size()) || leftTypes_[left] != rightTypes_[right])
            throw std::invalid_argument("Temporal join key types do not match");
        keyTypes.push_back(leftTypes_[left]);
    }
    leftSelector_ = std::make_unique<KeySelector<KeyType>>(keyTypes, leftKeyIndex_);
    rightSelector_ = std::make_unique<KeySelector<KeyType>>(keyTypes, rightKeyIndex_);
    leftSerializer_ = std::make_unique<RowDataSerializer>(new omnistream::RowType(true, leftNames));
    rightSerializer_ = std::make_unique<RowDataSerializer>(new omnistream::RowType(true, rightNames));
}

template <typename KeyType>
std::string TemporalRowTimeJoinOperator<KeyType>::getTypeName()
{
    return "TemporalRowTimeJoinOperator";
}

template <typename KeyType>
void TemporalRowTimeJoinOperator<KeyType>::initializeState(
    StreamTaskStateInitializerImpl* initializer, TypeSerializer* keySerializer)
{
    AbstractStreamOperator<KeyType>::SetOperatorID(TwoInputStreamOperator::GetOperatorID().toString());
    AbstractStreamOperator<KeyType>::initializeState(initializer, keySerializer);
}

template <typename KeyType>
void TemporalRowTimeJoinOperator<KeyType>::open()
{
    TableStreamOperator<KeyType>::open();
    JSONParser parser = JSONParser();
    if (!conditionDescription_.is_null()) {
        conditionExpr_.reset(parser.ParseJSON(conditionDescription_));
        conditionCodegen_ =
            std::make_unique<omniruntime::codegen::SimpleFilterCodeGen>("nonEquiCondition", *conditionExpr_, nullptr);
        const int64_t address = conditionCodegen_->GetFunction();
        std::memcpy(&generatedCondition_, &address, sizeof(generatedCondition_));
    }
    timers_ =
        AbstractStreamOperator<KeyType>::getInternalTimerService("temporal-rowtime-timers", new LongSerializer(), this);
    auto* context = this->getRuntimeContext();
    stateType_ = this->stateHandler->getKeyedStateBackend()->getStateType();
    leftState_ = context->template getMapState<int64_t, RowData*>(
        new MapStateDescriptor<int64_t, RowData*>("temporal-left", new LongSerializer(), leftSerializer_.release()));
    rightState_ = context->template getMapState<int64_t, RowData*>(
        new MapStateDescriptor<int64_t, RowData*>("temporal-right", new LongSerializer(), rightSerializer_.release()));
    nextLeftIndex_ = context->template getState<int64_t>(
        new ValueStateDescriptor<int64_t>("temporal-next-left-index", new LongSerializer()));
    registeredTimer_ = context->template getState<int64_t>(
        new ValueStateDescriptor<int64_t>("temporal-registered-timer", new LongSerializer()));
    hasRegisteredTimer_ = context->template getState<int64_t>(
        new ValueStateDescriptor<int64_t>("temporal-has-registered-timer", new LongSerializer()));
    if (stateCleaningEnabled_) {
        latestRegisteredCleanupTimer_ = context->template getState<int64_t>(
            new ValueStateDescriptor<int64_t>("temporal-cleanup-timestamp", new LongSerializer()));
        hasRegisteredCleanupTimer_ = context->template getState<int64_t>(
            new ValueStateDescriptor<int64_t>("temporal-has-cleanup-timer", new LongSerializer()));
    }
}

template <typename KeyType>
void TemporalRowTimeJoinOperator<KeyType>::close()
{
    generatedCondition_ = nullptr;
    conditionCodegen_.reset();
    conditionExpr_.reset();
    AbstractStreamOperator<KeyType>::close();
}

template <typename KeyType>
void TemporalRowTimeJoinOperator<KeyType>::processElement1(StreamRecord*)
{
}

template <typename KeyType>
void TemporalRowTimeJoinOperator<KeyType>::processElement2(StreamRecord*)
{
}

template <typename KeyType>
void TemporalRowTimeJoinOperator<KeyType>::processBatch1(StreamRecord* record)
{
    processBatch(record, true);
}

template <typename KeyType>
void TemporalRowTimeJoinOperator<KeyType>::processBatch2(StreamRecord* record)
{
    processBatch(record, false);
}

template <typename KeyType>
void TemporalRowTimeJoinOperator<KeyType>::ProcessWatermark1(Watermark* watermark)
{
    advanceWatermark(0, watermark);
}

template <typename KeyType>
void TemporalRowTimeJoinOperator<KeyType>::ProcessWatermark2(Watermark* watermark)
{
    advanceWatermark(1, watermark);
}

template <typename KeyType>
void TemporalRowTimeJoinOperator<KeyType>::onProcessingTime(TimerHeapInternalTimer<KeyType, int64_t>* timer)
{
    if (!stateCleaningEnabled_) return;
    this->setCurrentKey(timer->getKey());
    if (hasRegisteredCleanupTimer_->value() != 0 && latestRegisteredCleanupTimer_->value() == timer->getTimestamp()) {
        cleanupState(timer->getTimestamp());
        hasRegisteredCleanupTimer_->clear();
        latestRegisteredCleanupTimer_->clear();
    }
}

template <typename KeyType>
void TemporalRowTimeJoinOperator<KeyType>::onEventTime(TimerHeapInternalTimer<KeyType, int64_t>* timer)
{
    hasRegisteredTimer_->update(0);
    bool hasRightState = false;
    const int64_t nextLeftTime = emitResultAndCleanUpState(timers_->currentWatermark(), hasRightState);
    if (nextLeftTime != std::numeric_limits<int64_t>::max()) {
        registerTimer(nextLeftTime);
    }
    if (stateCleaningEnabled_) {
        if (nextLeftTime != std::numeric_limits<int64_t>::max() || hasRightState) {
            registerProcessingCleanupTimer();
        } else {
            cleanupLastTimer();
            nextLeftIndex_->clear();
        }
    }
}

template <typename KeyType>
std::shared_ptr<omnistream::TaskMetricGroup> TemporalRowTimeJoinOperator<KeyType>::GetMectrics()
{
    return this->metrics;
}

template <typename KeyType>
InternalTimerServiceImpl<KeyType, int64_t>* TemporalRowTimeJoinOperator<KeyType>::getInternalTimerService()
{
    return timers_;
}

template <typename KeyType>
bool TemporalRowTimeJoinOperator<KeyType>::hasRegisteredEventTimeTimerForTesting() const
{
    return hasRegisteredTimer_->value() != 0;
}

template <typename KeyType>
int64_t TemporalRowTimeJoinOperator<KeyType>::registeredEventTimeTimerForTesting() const
{
    return registeredTimer_->value();
}

template <typename KeyType>
bool TemporalRowTimeJoinOperator<KeyType>::hasRegisteredCleanupTimerForTesting() const
{
    return hasRegisteredCleanupTimer_ != nullptr && hasRegisteredCleanupTimer_->value() != 0;
}

template <typename KeyType>
int64_t TemporalRowTimeJoinOperator<KeyType>::registeredCleanupTimerForTesting() const
{
    return latestRegisteredCleanupTimer_ == nullptr ? 0 : latestRegisteredCleanupTimer_->value();
}

template <typename KeyType>
bool TemporalRowTimeJoinOperator<KeyType>::hasEventTimeTimerInQueueForTesting() const
{
    auto* keyGroupRange = this->stateHandler->getKeyedStateBackend()->getKeyGroupRange();
    for (int keyGroup = keyGroupRange->getStartKeyGroup(); keyGroup <= keyGroupRange->getEndKeyGroup(); ++keyGroup) {
        if (!timers_->snapshotTimersForKeyGroup(keyGroup).getEventTimeTimers().empty()) return true;
    }
    return false;
}

template <typename KeyType>
int64_t TemporalRowTimeJoinOperator<KeyType>::emitResultAndCleanUpState(int64_t watermark, bool& hasRightState)
{
    int64_t nextLeftTime = std::numeric_limits<int64_t>::max();
    std::vector<std::pair<int64_t, RowData*>> leftRows;
    if (stateType_ == omnistream::StateType::HEAP) {
        if (auto* entries = leftState_->entries()) {
            for (const auto& entry : *entries) {
                const int64_t leftTime = *entry.second->getLong(leftTimeIndex_);
                if (leftTime <= watermark) {
                    leftRows.emplace_back(entry.first, entry.second);
                } else {
                    nextLeftTime = std::min(nextLeftTime, leftTime);
                }
            }
        }
    } else {
        std::vector<int64_t> leftKeys;
        auto iterator = leftState_->iteratorV2();
        while (iterator->hasNext()) {
            auto key = iterator->next().getKey();
            if (key.has_value()) leftKeys.emplace_back(key.value());
        }
        iterator.reset();
        for (const int64_t key : leftKeys) {
            auto value = leftState_->get(key);
            if (!value.has_value()) continue;
            std::unique_ptr<RowData> left(value.value()->copy());
            const int64_t leftTime = *left->getLong(leftTimeIndex_);
            if (leftTime <= watermark) {
                leftRows.emplace_back(key, left.release());
            } else {
                nextLeftTime = std::min(nextLeftTime, leftTime);
            }
        }
    }
    std::sort(leftRows.begin(), leftRows.end(), [](const auto& a, const auto& b) { return a.first < b.first; });
    for (const auto& entry : leftRows) {
        leftState_->remove(entry.first);
    }
    std::vector<std::pair<int64_t, RowData*>> rightRows;
    if (stateType_ == omnistream::StateType::HEAP) {
        if (auto* entries = rightState_->entries()) {
            for (const auto& entry : *entries) {
                rightRows.emplace_back(entry.first, entry.second);
            }
        }
    } else {
        std::vector<int64_t> rightKeys;
        auto iterator = rightState_->iteratorV2();
        while (iterator->hasNext()) {
            auto key = iterator->next().getKey();
            if (key.has_value()) rightKeys.emplace_back(key.value());
        }
        iterator.reset();
        for (const int64_t key : rightKeys) {
            auto value = rightState_->get(key);
            if (!value.has_value()) continue;
            rightRows.emplace_back(key, value.value()->copy());
        }
    }
    std::sort(rightRows.begin(), rightRows.end(), [](const auto& a, const auto& b) { return a.first < b.first; });
    for (const auto& entry : leftRows) {
        RowData* left = entry.second;
        const int64_t leftTime = *left->getLong(leftTimeIndex_);
        RowData* best = latestRightRowToJoin(rightRows, leftTime);
        if (best != nullptr && RowDataUtil::isAccumulateMsg(best->getRowKind())) {
            if (joinCondition(left, best)) {
                collectJoinedRow(left, best);
            } else if (leftOuter_) {
                collectJoinedRow(left, nullptr);
            }
        } else if (leftOuter_) {
            collectJoinedRow(left, nullptr);
        }
        delete left;
    }
    leftState_->clearEntriesCache();
    cleanupExpiredVersionInState(watermark, rightRows);
    hasRightState = !rightRows.empty();
    if (stateType_ != omnistream::StateType::HEAP) {
        for (const auto& [rightTime, right] : rightRows) {
            delete right;
        }
    }
    rightState_->clearEntriesCache();
    return nextLeftTime;
}

template <typename KeyType>
RowData* TemporalRowTimeJoinOperator<KeyType>::latestRightRowToJoin(
    const std::vector<std::pair<int64_t, RowData*>>& rightRows, int64_t leftTime)
{
    const auto firstNewer = std::upper_bound(
        rightRows.begin(), rightRows.end(), leftTime, [](int64_t time, const auto& row) { return time < row.first; });
    return firstNewer == rightRows.begin() ? nullptr : std::prev(firstNewer)->second;
}

template <typename KeyType>
void TemporalRowTimeJoinOperator<KeyType>::cleanupExpiredVersionInState(
    int64_t watermark, const std::vector<std::pair<int64_t, RowData*>>& rightRows)
{
    int64_t floorTime = std::numeric_limits<int64_t>::min();
    bool hasFloor = false;
    for (const auto& [rightTime, right] : rightRows) {
        if (rightTime <= watermark) {
            floorTime = rightTime;
            hasFloor = true;
        } else
            break;
    }
    if (hasFloor) {
        for (const auto& [rightTime, right] : rightRows) {
            if (rightTime >= floorTime) break;
            rightState_->remove(rightTime);
            if (stateType_ == omnistream::StateType::HEAP) delete right;
        }
    }
}

template <typename KeyType>
void TemporalRowTimeJoinOperator<KeyType>::advanceWatermark(int input, Watermark* watermark)
{
    if (this->combinedWatermark->UpdateWatermark(input, watermark->getTimestamp())) {
        Watermark combined(this->combinedWatermark->GetCombinedWatermark());
        if (this->timeServiceManager != nullptr) this->timeServiceManager->advanceWatermark(&combined);
        this->output->emitWatermark(&combined);
    }
}

template <typename KeyType>
void TemporalRowTimeJoinOperator<KeyType>::registerSmallestTimer(int64_t timestamp)
{
    if (hasRegisteredTimer_->value() == 0) {
        registerTimer(timestamp);
    } else if (timestamp < registeredTimer_->value()) {
        timers_->deleteEventTimeTimer(TIMER_NAMESPACE, registeredTimer_->value());
        registerTimer(timestamp);
    }
}

template <typename KeyType>
void TemporalRowTimeJoinOperator<KeyType>::registerTimer(int64_t timestamp)
{
    registeredTimer_->update(timestamp);
    hasRegisteredTimer_->update(1);
    timers_->registerEventTimeTimer(TIMER_NAMESPACE, timestamp);
}

template <typename KeyType>
void TemporalRowTimeJoinOperator<KeyType>::collectConditionFields(const nlohmann::json& expression)
{
    if (!expression.is_object()) return;
    if (expression.value("exprType", std::string()) == "FIELD_REFERENCE") {
        const int field = expression.at("colVal").get<int>();
        if (field < 0 || field >= static_cast<int>(outputTypes_.size()))
            throw std::invalid_argument("Temporal join condition field index is out of range");
        conditionFields_.insert(field);
    }
    if (expression.contains("left")) collectConditionFields(expression.at("left"));
    if (expression.contains("right")) collectConditionFields(expression.at("right"));
}

template <typename KeyType>
bool TemporalRowTimeJoinOperator<KeyType>::joinCondition(RowData* left, RowData* right)
{
    for (size_t i = 0; i < filterNullKeys_.size(); ++i) {
        if (filterNullKeys_[i] && (left->isNullAt(leftKeyIndex_[i]) || right->isNullAt(rightKeyIndex_[i])))
            return false;
    }
    if (generatedCondition_ == nullptr) return true;

    std::vector<int64_t> values(outputTypes_.size(), 0);
    std::vector<uint8_t> nulls(outputTypes_.size(), 0);
    for (int field : conditionFields_) {
        RowData* row = field < static_cast<int>(leftTypes_.size()) ? left : right;
        const int column =
            field < static_cast<int>(leftTypes_.size()) ? field : field - static_cast<int>(leftTypes_.size());
        if (row->isNullAt(column)) {
            nulls[field] = 1;
            continue;
        }
        switch (outputTypes_[field]) {
            case omniruntime::type::DataTypeId::OMNI_INT:
            case omniruntime::type::DataTypeId::OMNI_BOOLEAN:
                values[field] = reinterpret_cast<int64_t>(row->getInt(column));
                break;
            case omniruntime::type::DataTypeId::OMNI_LONG:
            case omniruntime::type::DataTypeId::OMNI_TIMESTAMP:
            case omniruntime::type::DataTypeId::OMNI_TIMESTAMP_WITHOUT_TIME_ZONE:
            case omniruntime::type::DataTypeId::OMNI_TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                values[field] = reinterpret_cast<int64_t>(row->getLong(column));
                break;
            case omniruntime::type::DataTypeId::OMNI_CHAR:
            case omniruntime::type::DataTypeId::OMNI_VARCHAR:
                values[field] = reinterpret_cast<int64_t>(row->getString(column));
                break;
            default: throw std::invalid_argument("Unsupported temporal join condition field type");
        }
    }
    omniruntime::op::ExecutionContext context;
    bool result = false;
    return generatedCondition_(
        values.data(),
        reinterpret_cast<bool*>(nulls.data()),
        nullptr,
        &result,
        nullptr,
        reinterpret_cast<int64_t>(&context));
}

template <typename KeyType>
void TemporalRowTimeJoinOperator<KeyType>::registerProcessingCleanupTimer()
{
    if (!stateCleaningEnabled_) return;
    const int64_t now = timers_->currentProcessingTime();
    if (hasRegisteredCleanupTimer_->value() == 0 || now + minRetentionTime_ > latestRegisteredCleanupTimer_->value()) {
        cleanupLastTimer();
        const int64_t cleanupTime = now + maxRetentionTime_;
        timers_->registerProcessingTimeTimer(TIMER_NAMESPACE, cleanupTime);
        latestRegisteredCleanupTimer_->update(cleanupTime);
        hasRegisteredCleanupTimer_->update(1);
    }
}

template <typename KeyType>
void TemporalRowTimeJoinOperator<KeyType>::cleanupLastTimer()
{
    if (!stateCleaningEnabled_ || hasRegisteredCleanupTimer_->value() == 0) return;
    timers_->deleteProcessingTimeTimer(TIMER_NAMESPACE, latestRegisteredCleanupTimer_->value());
    hasRegisteredCleanupTimer_->clear();
    latestRegisteredCleanupTimer_->clear();
}

template <typename KeyType>
void TemporalRowTimeJoinOperator<KeyType>::cleanupState(int64_t)
{
    if (hasRegisteredTimer_->value() != 0) {
        timers_->deleteEventTimeTimer(TIMER_NAMESPACE, registeredTimer_->value());
    }
    if (stateType_ == omnistream::StateType::HEAP) {
        if (auto* leftEntries = leftState_->entries()) {
            for (const auto& entry : *leftEntries) {
                delete entry.second;
            }
        }
        if (auto* rightEntries = rightState_->entries()) {
            for (const auto& entry : *rightEntries) {
                delete entry.second;
            }
        }
    }
    leftState_->clear();
    rightState_->clear();
    leftState_->clearEntriesCache();
    rightState_->clearEntriesCache();
    nextLeftIndex_->clear();
    registeredTimer_->clear();
    hasRegisteredTimer_->clear();
}

template <typename KeyType>
void TemporalRowTimeJoinOperator<KeyType>::processBatch(StreamRecord* element, bool leftSide)
{
    std::unique_ptr<StreamRecord> record(element);
    std::unique_ptr<omnistream::VectorBatch> batch(reinterpret_cast<omnistream::VectorBatch*>(record->getValue()));
    const int timeIndex = leftSide ? leftTimeIndex_ : rightTimeIndex_;
    auto* selector = leftSide ? leftSelector_.get() : rightSelector_.get();
    for (int i = 0; i < batch->GetRowCount(); ++i) {
        auto row = std::unique_ptr<RowData>(batch->extractRowData(i));
        if (row->isNullAt(timeIndex)) throw std::invalid_argument("Temporal row-time attribute must not be NULL");
        const int64_t timestamp = *row->getLong(timeIndex);
        this->setCurrentKey(selector->getKey(batch.get(), i));
        if (leftSide) {
            const int64_t sequence = nextLeftIndex_->value();
            nextLeftIndex_->update(sequence + 1);
            leftState_->put(sequence, row.get());
            if (stateType_ == omnistream::StateType::HEAP) row.release();
            registerSmallestTimer(timestamp);
        } else {
            RowData* old = nullptr;
            if (stateType_ == omnistream::StateType::HEAP) {
                auto previous = rightState_->get(timestamp);
                if (previous.has_value()) old = previous.value();
            }
            rightState_->put(timestamp, row.get());
            if (stateType_ == omnistream::StateType::HEAP) row.release();
            delete old;
            registerSmallestTimer(timestamp);
        }
        registerProcessingCleanupTimer();
    }
}

template <typename KeyType>
void TemporalRowTimeJoinOperator<KeyType>::collectJoinedRow(RowData* left, RowData* right)
{
    auto* batch = omnistream::VectorBatch::CreateVectorBatch(1, outputTypes_);
    batch->setRowKind(0, left->getRowKind());
    for (size_t i = 0; i < outputTypes_.size(); ++i) {
        RowData* row = i < leftTypes_.size() ? left : right;
        const int column = i < leftTypes_.size() ? static_cast<int>(i) : static_cast<int>(i - leftTypes_.size());
        if (row == nullptr || row->isNullAt(column)) {
            batch->Get(i)->SetNull(0);
            continue;
        }
        switch (outputTypes_[i]) {
            case omniruntime::type::DataTypeId::OMNI_INT:
                static_cast<omniruntime::vec::Vector<int32_t>*>(batch->Get(i))->SetValue(0, *row->getInt(column));
                break;
            case omniruntime::type::DataTypeId::OMNI_BOOLEAN:
                static_cast<omniruntime::vec::Vector<bool>*>(batch->Get(i))->SetValue(0, *row->getInt(column) != 0);
                break;
            case omniruntime::type::DataTypeId::OMNI_LONG:
            case omniruntime::type::DataTypeId::OMNI_TIMESTAMP:
            case omniruntime::type::DataTypeId::OMNI_TIMESTAMP_WITHOUT_TIME_ZONE:
            case omniruntime::type::DataTypeId::OMNI_TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                static_cast<omniruntime::vec::Vector<int64_t>*>(batch->Get(i))->SetValue(0, *row->getLong(column));
                break;
            case omniruntime::type::DataTypeId::OMNI_CHAR:
            case omniruntime::type::DataTypeId::OMNI_VARCHAR: {
                using Strings = omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>;
                std::string_view strView = row->getStringView(column);
                static_cast<Strings*>(batch->Get(i))->SetValue(0, strView);
                break;
            }
            default: delete batch; throw std::invalid_argument("Unsupported temporal join output type");
        }
    }
    this->output->collect(new StreamRecord(batch));
}

template class TemporalRowTimeJoinOperator<int32_t>;
template class TemporalRowTimeJoinOperator<int64_t>;
template class TemporalRowTimeJoinOperator<std::shared_ptr<RowData>>;

/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
 * Licensed under the Mulan PSL v2.
 */
#include "table/runtime/operators/join/temporal/TemporalProcessTimeJoinOperator.h"

#include <cstring>
#include <limits>
#include <stdexcept>
#include <string_view>

#include "core/api/common/state/ValueStateDescriptor.h"
#include "core/typeutils/LongSerializer.h"
#include "runtime/state/rocksdb/RocksdbValueState.h"
#include "table/data/util/RowDataUtil.h"
#include "table/data/vectorbatch/VectorBatch.h"
#include "OmniOperatorJIT/core/src/operator/execution_context.h"

template <typename KeyType>
TemporalProcessTimeJoinOperator<KeyType>::TemporalProcessTimeJoinOperator(const nlohmann::json& config, Output* output)
    : TableStreamOperator<KeyType>(output),
      leftKeyIndex_(config.at("leftJoinKey").get<std::vector<int32_t>>()),
      rightKeyIndex_(config.at("rightJoinKey").get<std::vector<int32_t>>()),
      leftOuter_(config.value("joinType", std::string("InnerJoin")) == "LeftOuterJoin"),
      minRetentionTime_(config.value("minRetentionTime", int64_t{0})),
      maxRetentionTime_(config.value("maxRetentionTime", int64_t{0})),
      stateCleaningEnabled_(minRetentionTime_ > 1)
{
    const auto joinType = config.value("joinType", std::string("InnerJoin"));
    if (joinType != "InnerJoin" && joinType != "LeftOuterJoin") {
        throw std::invalid_argument("Temporal process-time join supports only inner and left outer joins");
    }
    if (stateCleaningEnabled_ && maxRetentionTime_ < minRetentionTime_) {
        throw std::invalid_argument("Temporal join maximum retention time is smaller than minimum");
    }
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
    if (filterNullKeys_.size() != leftKeyIndex_.size()) {
        throw std::invalid_argument("Temporal join null-key filter count does not match join keys");
    }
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
    if (leftKeyIndex_.empty() || leftKeyIndex_.size() != rightKeyIndex_.size()) {
        throw std::invalid_argument("Invalid temporal join key indices");
    }
    std::vector<int> keyTypes;
    for (size_t i = 0; i < leftKeyIndex_.size(); ++i) {
        const int left = leftKeyIndex_[i], right = rightKeyIndex_[i];
        if (left < 0 || right < 0 || left >= static_cast<int>(leftTypes_.size()) ||
            right >= static_cast<int>(rightTypes_.size()) || leftTypes_[left] != rightTypes_[right]) {
            throw std::invalid_argument("Temporal join key types do not match");
        }
        keyTypes.push_back(leftTypes_[left]);
    }
    leftSelector_ = std::make_unique<KeySelector<KeyType>>(keyTypes, leftKeyIndex_);
    rightSelector_ = std::make_unique<KeySelector<KeyType>>(keyTypes, rightKeyIndex_);
    rightSerializer_ = std::make_unique<RowDataSerializer>(new omnistream::RowType(true, rightNames));
}

template <typename KeyType>
std::string TemporalProcessTimeJoinOperator<KeyType>::getTypeName()
{
    return "TemporalProcessTimeJoinOperator";
}

template <typename KeyType>
void TemporalProcessTimeJoinOperator<KeyType>::initializeState(
    StreamTaskStateInitializerImpl* initializer, TypeSerializer* keySerializer)
{
    AbstractStreamOperator<KeyType>::SetOperatorID(TwoInputStreamOperator::GetOperatorID().toString());
    AbstractStreamOperator<KeyType>::initializeState(initializer, keySerializer);
}

template <typename KeyType>
void TemporalProcessTimeJoinOperator<KeyType>::open()
{
    TableStreamOperator<KeyType>::open();
    if (!conditionDescription_.is_null()) {
        JSONParser parser;
        conditionExpr_.reset(parser.ParseJSON(conditionDescription_));
        conditionCodegen_ =
            std::make_unique<omniruntime::codegen::SimpleFilterCodeGen>("nonEquiCondition", *conditionExpr_, nullptr);
        const int64_t address = conditionCodegen_->GetFunction();
        std::memcpy(&generatedCondition_, &address, sizeof(generatedCondition_));
    }
    timers_ = AbstractStreamOperator<KeyType>::getInternalTimerService(
        "temporal-proctime-timers", new LongSerializer(), this);
    auto* context = this->getRuntimeContext();
    stateType_ = this->stateHandler->getKeyedStateBackend()->getStateType();
    rightState_ =
        context->template getState<RowData*>(new ValueStateDescriptor<RowData*>("right", rightSerializer_.release()));
    if (stateCleaningEnabled_) {
        latestRegisteredCleanupTimer_ = context->template getState<int64_t>(
            new ValueStateDescriptor<int64_t>("cleanup-timestamp", new LongSerializer()));
        hasRegisteredCleanupTimer_ = context->template getState<int64_t>(
            new ValueStateDescriptor<int64_t>("has-cleanup-timer", new LongSerializer()));
    }
    // The right input does not determine the output watermark for a processing-time join.
    this->combinedWatermark->UpdateWatermark(1, std::numeric_limits<int64_t>::max());
}

template <typename KeyType>
void TemporalProcessTimeJoinOperator<KeyType>::close()
{
    generatedCondition_ = nullptr;
    conditionCodegen_.reset();
    conditionExpr_.reset();
    AbstractStreamOperator<KeyType>::close();
}

template <typename KeyType>
void TemporalProcessTimeJoinOperator<KeyType>::processElement1(StreamRecord*)
{
}

template <typename KeyType>
void TemporalProcessTimeJoinOperator<KeyType>::processElement2(StreamRecord*)
{
}

template <typename KeyType>
void TemporalProcessTimeJoinOperator<KeyType>::processBatch1(StreamRecord* record)
{
    processBatch(record, true);
}

template <typename KeyType>
void TemporalProcessTimeJoinOperator<KeyType>::processBatch2(StreamRecord* record)
{
    processBatch(record, false);
}

template <typename KeyType>
void TemporalProcessTimeJoinOperator<KeyType>::ProcessWatermark1(Watermark* watermark)
{
    if (this->combinedWatermark->UpdateWatermark(0, watermark->getTimestamp())) {
        Watermark combined(this->combinedWatermark->GetCombinedWatermark());
        if (this->timeServiceManager != nullptr) {
            this->timeServiceManager->advanceWatermark(&combined);
        }
        this->output->emitWatermark(&combined);
    }
}

template <typename KeyType>
void TemporalProcessTimeJoinOperator<KeyType>::ProcessWatermark2(Watermark*)
{
}

template <typename KeyType>
void TemporalProcessTimeJoinOperator<KeyType>::onProcessingTime(TimerHeapInternalTimer<KeyType, int64_t>* timer)
{
    if (!stateCleaningEnabled_) {
        return;
    }
    this->setCurrentKey(timer->getKey());
    if (hasRegisteredCleanupTimer_->value() != 0 && latestRegisteredCleanupTimer_->value() == timer->getTimestamp()) {
        cleanupState(timer->getTimestamp());
        hasRegisteredCleanupTimer_->clear();
        latestRegisteredCleanupTimer_->clear();
    }
}

template <typename KeyType>
void TemporalProcessTimeJoinOperator<KeyType>::onEventTime(TimerHeapInternalTimer<KeyType, int64_t>*)
{
}

template <typename KeyType>
std::shared_ptr<omnistream::TaskMetricGroup> TemporalProcessTimeJoinOperator<KeyType>::GetMectrics()
{
    return this->metrics;
}

template <typename KeyType>
void TemporalProcessTimeJoinOperator<KeyType>::processBatch(StreamRecord* element, bool leftSide)
{
    std::unique_ptr<StreamRecord> record(element);
    std::unique_ptr<omnistream::VectorBatch> batch(reinterpret_cast<omnistream::VectorBatch*>(record->getValue()));
    auto* selector = leftSide ? leftSelector_.get() : rightSelector_.get();
    for (int i = 0; i < batch->GetRowCount(); ++i) {
        auto row = std::unique_ptr<RowData>(batch->extractRowData(i));
        this->setCurrentKey(selector->getKey(batch.get(), i));
        if (leftSide) {
            bool cacheHit = false;
            if (stateType_ == omnistream::StateType::ROCKSDB) {
                auto* rocksState = dynamic_cast<RocksdbValueState<KeyType, VoidNamespace, RowData*>*>(rightState_);
                if (rocksState != nullptr && rocksState->stateCache->getSizeLimit() != 0) {
                    cacheHit = rocksState->stateCache->contains(this->getCurrentKey(), rocksState->getNamespace());
                }
            }
            RowData* right = rightState_->value();
            std::unique_ptr<RowData> ownedRight;
            if (right != nullptr && stateType_ != omnistream::StateType::HEAP) {
                ownedRight.reset(cacheHit ? right->copy() : right);
                right = ownedRight.get();
            }
            if (right == nullptr) {
                if (leftOuter_) {
                    collectJoinedRow(row.get(), nullptr);
                }
            } else {
                if (joinCondition(row.get(), right)) {
                    collectJoinedRow(row.get(), right);
                } else if (leftOuter_) {
                    collectJoinedRow(row.get(), nullptr);
                }
                registerProcessingCleanupTimer();
            }
        } else if (RowDataUtil::isAccumulateMsg(row->getRowKind())) {
            RowData* old = stateType_ == omnistream::StateType::HEAP ? rightState_->value() : nullptr;
            rightState_->update(row.get());
            if (stateType_ == omnistream::StateType::HEAP) {
                row.release();
                delete old;
            }
            registerProcessingCleanupTimer();
        } else {
            cleanupState(0);
            cleanupLastTimer();
        }
    }
}

template <typename KeyType>
void TemporalProcessTimeJoinOperator<KeyType>::registerProcessingCleanupTimer()
{
    if (!stateCleaningEnabled_) {
        return;
    }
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
void TemporalProcessTimeJoinOperator<KeyType>::cleanupLastTimer()
{
    if (!stateCleaningEnabled_ || hasRegisteredCleanupTimer_->value() == 0) {
        return;
    }
    timers_->deleteProcessingTimeTimer(TIMER_NAMESPACE, latestRegisteredCleanupTimer_->value());
    hasRegisteredCleanupTimer_->clear();
    latestRegisteredCleanupTimer_->clear();
}

template <typename KeyType>
void TemporalProcessTimeJoinOperator<KeyType>::cleanupState(int64_t)
{
    rightState_->clear();
}

template <typename KeyType>
void TemporalProcessTimeJoinOperator<KeyType>::collectConditionFields(const nlohmann::json& expression)
{
    if (!expression.is_object()) {
        return;
    }
    if (expression.value("exprType", std::string()) == "FIELD_REFERENCE") {
        const int field = expression.at("colVal").get<int>();
        if (field < 0 || field >= static_cast<int>(outputTypes_.size())) {
            throw std::invalid_argument("Temporal join condition field index is out of range");
        }
        conditionFields_.insert(field);
    }
    if (expression.contains("left")) {
        collectConditionFields(expression.at("left"));
    }
    if (expression.contains("right")) {
        collectConditionFields(expression.at("right"));
    }
}

template <typename KeyType>
bool TemporalProcessTimeJoinOperator<KeyType>::joinCondition(RowData* left, RowData* right)
{
    for (size_t i = 0; i < filterNullKeys_.size(); ++i) {
        if (filterNullKeys_[i] && (left->isNullAt(leftKeyIndex_[i]) || right->isNullAt(rightKeyIndex_[i]))) {
            return false;
        }
    }
    if (generatedCondition_ == nullptr) {
        return true;
    }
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
void TemporalProcessTimeJoinOperator<KeyType>::collectJoinedRow(RowData* left, RowData* right)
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

template class TemporalProcessTimeJoinOperator<int32_t>;
template class TemporalProcessTimeJoinOperator<int64_t>;
template class TemporalProcessTimeJoinOperator<std::shared_ptr<RowData>>;

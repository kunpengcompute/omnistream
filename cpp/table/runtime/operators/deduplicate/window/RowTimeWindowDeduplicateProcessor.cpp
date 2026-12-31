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
// Description: Final first/last row per key and window, backed by keyed value state.

#include "RowTimeWindowDeduplicateProcessor.h"

#include <algorithm>
#include <regex>
#include <stdexcept>
#include "runtime/state/HeapKeyedStateBackend.h"
#include "runtime/state/RocksdbKeyedStateBackend.h"
#include "table/runtime/operators/InternalTimerServiceImpl.h"
#include "table/utils/TimeWindowUtil.h"
#include "table/data/writer/BinaryRowWriter.h"
#include "table/data/rowdata_marshaller.h"
#include "OmniOperatorJIT/core/src/vector/vector_helper.h"
#include "streaming/runtime/streamrecord/StreamRecord.h"

namespace {

// VectorBatch stores CHAR as string bytes, DATE as epoch days and TIME as milliseconds.
// Keep logical IDs for schema checks, especially the BIGINT-only grouping constraint.
int payloadVectorType(int logicalType)
{
    switch (logicalType) {
        case OMNI_CHAR:
            return OMNI_VARCHAR;
        case OMNI_DATE32:
            return OMNI_INT;
        case OMNI_TIME_WITHOUT_TIME_ZONE:
            return OMNI_LONG;
        default:
            return logicalType;
    }
}

int readFieldIndex(const nlohmann::json& value, size_t arity)
{
    if ((!value.is_number_integer() && !value.is_number_unsigned()) ||
        (value.is_number_unsigned() && value.get<uint64_t>() > static_cast<uint64_t>(INT32_MAX))) {
        throw std::invalid_argument("WindowDeduplicate field index must be an integer");
    }
    const int64_t index = value.get<int64_t>();
    if (index < 0 || static_cast<uint64_t>(index) >= arity) {
        throw std::invalid_argument("WindowDeduplicate field index is outside the input row");
    }
    return static_cast<int>(index);
}

} // namespace

RowTimeWindowDeduplicateProcessor::RowTimeWindowDeduplicateProcessor(
    const nlohmann::json& config, Output* output) : output(output)
{
    const auto inputs = config.at("inputTypes").get<std::vector<std::string>>();
    if (inputs.empty() || config.at("outputTypes").get<std::vector<std::string>>() != inputs ||
        config.at("nativeOperatorKind") != "WINDOW_DEDUPLICATE" || !config.at("isRowtime").get<bool>()) {
        throw std::invalid_argument("WindowDeduplicate requires matching row types and event time");
    }
    this->rowtimeIndex = readFieldIndex(config.at("rowtimeIndex"), inputs.size());
    this->windowEndIndex = readFieldIndex(config.at("windowEndIndex"), inputs.size());
    this->keepLastRow = config.at("keepLastRow").get<bool>();
    this->shiftTimeZone = config.at("shiftTimeZone").get<std::string>();
    if (this->rowtimeIndex < 0 || this->windowEndIndex < 0 ||
        this->rowtimeIndex >= static_cast<int>(inputs.size()) ||
        this->windowEndIndex >= static_cast<int>(inputs.size()) || this->output == nullptr) {
        throw std::invalid_argument("WindowDeduplicate has invalid field indices or output");
    }
    if (this->shiftTimeZone != "UTC" && this->shiftTimeZone != "Z") {
        throw std::invalid_argument("WindowDeduplicate currently requires unshifted TIMESTAMP(3)");
    }
    for (const auto& type : inputs) {
        std::string normalized = type;
        const std::string suffix = " NOT NULL";
        if (normalized.size() >= suffix.size() && normalized.compare(normalized.size() - suffix.size(),
                                                                   suffix.size(), suffix) == 0) {
            normalized.resize(normalized.size() - suffix.size());
        }
        if (normalized != "BIGINT" && normalized != "INTEGER" && normalized != "VARCHAR" &&
            normalized != "STRING" && normalized != "CHAR" && normalized != "BOOLEAN" && normalized != "DATE" &&
            normalized != "TIME_WITHOUT_TIME_ZONE(0)" && normalized != "TIME(0)" &&
            normalized != "TIMESTAMP_WITHOUT_TIME_ZONE(3)" &&
            !std::regex_match(normalized, std::regex("(?:VAR)?CHAR\\([1-9][0-9]*\\)"))) {
            throw std::invalid_argument("WindowDeduplicate unsupported logical type: " + type);
        }
        const int id = LogicalType::flinkTypeToOmniTypeId(type);
        const int physical = payloadVectorType(id);
        if (physical != OMNI_LONG && physical != OMNI_INT && physical != OMNI_VARCHAR && physical != OMNI_BOOLEAN &&
            physical != OMNI_TIMESTAMP && physical != OMNI_TIMESTAMP_WITHOUT_TIME_ZONE) {
            throw std::invalid_argument("WindowDeduplicate unsupported field type: " + type);
        }
        this->typeIds.push_back(id == OMNI_TIMESTAMP_WITHOUT_TIME_ZONE ? OMNI_TIMESTAMP : id);
    }
    if (this->typeIds[this->rowtimeIndex] != OMNI_TIMESTAMP ||
        this->typeIds[this->windowEndIndex] != OMNI_TIMESTAMP) {
        throw std::invalid_argument("WindowDeduplicate requires timestamp order and window end fields");
    }
    const auto kind = config.at("windowKind").get<std::string>();
    if (kind != "TUMBLE" && kind != "HOP" && kind != "CUMULATE") {
        throw std::invalid_argument("WindowDeduplicate unsupported window kind");
    }
    if (!config.at("grouping").is_array()) {
        throw std::invalid_argument("WindowDeduplicate grouping must be an array");
    }
    for (const auto& field : config.at("grouping")) {
        const int key = readFieldIndex(field, inputs.size());
        if (this->typeIds.at(key) != OMNI_LONG) {
            throw std::invalid_argument("WindowDeduplicate requires BIGINT grouping fields");
        }
        this->keyFields.push_back(key);
    }
    this->rowSerializer = std::make_unique<BinaryRowDataSerializer>(inputs.size(), inputs);
    this->namespaceSerializer = std::make_unique<LongSerializer>();
}

std::unique_ptr<BinaryRowData> RowTimeWindowDeduplicateProcessor::copyRow(
    omnistream::VectorBatch* batch, int row) const
{
    auto result = std::make_unique<BinaryRowData>(this->typeIds.size());
    BinaryRowWriter writer(result.get());
    writer.reset();
    writer.writeRowKind(RowKind::INSERT);
    for (size_t col = 0; col < this->typeIds.size(); ++col) {
        auto* vector = batch->Get(col);
        const auto encoding = vector->GetEncoding();
        if (encoding != omniruntime::vec::OMNI_FLAT && encoding != omniruntime::vec::OMNI_DICTIONARY &&
            encoding != omniruntime::vec::OMNI_ENCODING_CONST) {
            throw std::invalid_argument("WindowDeduplicate unsupported vector encoding");
        }
        const int nullIndex = encoding == omniruntime::vec::OMNI_ENCODING_CONST ? 0 : row;
        if (vector->IsNull(nullIndex)) {
            writer.setNullAt(col);
            continue;
        }
        switch (payloadVectorType(this->typeIds[col])) {
            case OMNI_BOOLEAN:
                result->setBool(col, omniruntime::vec::VectorHelper::GetFlatValue<OMNI_BOOLEAN>(vector, row));
                break;
            case OMNI_INT:
                writer.writeInt(col, omniruntime::vec::VectorHelper::GetFlatValue<OMNI_INT>(vector, row));
                break;
            case OMNI_LONG:
            case OMNI_TIMESTAMP:
                writer.writeLong(col, omniruntime::vec::VectorHelper::GetFlatValue<OMNI_LONG>(vector, row));
                break;
            case OMNI_VARCHAR:
                writer.writeString(col, omniruntime::vec::VectorHelper::GetFlatValue<OMNI_VARCHAR>(vector, row));
                break;
            default:
                throw std::logic_error("WindowDeduplicate unsupported vector type");
        }
    }
    writer.complete();
    return result;
}

void RowTimeWindowDeduplicateProcessor::open(
    AbstractKeyedStateBackend<KeyType>* backend, const nlohmann::json&,
    StreamingRuntimeContext<KeyType>*, InternalTimerServiceImpl<KeyType, int64_t>* timerService)
{
    if (backend == nullptr || timerService == nullptr || this->state != nullptr) {
        throw std::invalid_argument("WindowDeduplicate requires initialized state and timer service");
    }
    this->heapState = dynamic_cast<HeapKeyedStateBackend<KeyType>*>(backend) != nullptr;
    if (!this->heapState && dynamic_cast<RocksdbKeyedStateBackend<KeyType>*>(backend) == nullptr) {
        throw std::invalid_argument("WindowDeduplicate supports heap and RocksDB state backends");
    }
    this->backend = backend;
    this->timerService = timerService;
    auto descriptor = std::make_unique<ValueStateDescriptor<RowData*>>("window_deduplicate", this->rowSerializer.get());
    StateDescriptor* registeredDescriptor = descriptor.get();
    if (this->heapState) {
        auto* registration = static_cast<HeapKeyedStateBackend<KeyType>*>(backend)->getRegisteredState(
            "window_deduplicate");
        if (registration != nullptr) {
            registeredDescriptor = std::get<1>(*registration);
            if (std::get<2>(*registration) != BackendDataType::BIGINT_BK ||
                registeredDescriptor->getType() != StateDescriptor::Type::VALUE ||
                registeredDescriptor->getStateSerializer()->toJson() != this->rowSerializer->toJson()) {
                throw std::invalid_argument("WindowDeduplicate restored state schema is incompatible");
            }
        }
    }
    using State = InternalValueState<KeyType, int64_t, RowData*>;
    State* valueState = backend->getOrCreateKeyedState<int64_t, State, RowData*>(
        this->namespaceSerializer.get(), registeredDescriptor);
    if (registeredDescriptor == descriptor.get()) {
        descriptor.release(); // The backend retains a newly registered descriptor.
    }
    this->state = valueState;
    if (!this->heapState) {
        this->rocksState = dynamic_cast<RocksdbValueState<KeyType, int64_t, RowData*>*>(valueState);
        if (this->rocksState == nullptr) {
            throw std::logic_error("WindowDeduplicate requires a RocksDB value state");
        }
    }
    INFO_RELEASE("WindowDeduplicate native processor opened");
}

void RowTimeWindowDeduplicateProcessor::initializeWatermark(int64_t watermark)
{
    this->currentProgress = watermark;
}

bool RowTimeWindowDeduplicateProcessor::processBatch(omnistream::VectorBatch* batch)
{
    if (this->state == nullptr || batch == nullptr || batch->GetVectorCount() != this->typeIds.size()) {
        throw std::invalid_argument("WindowDeduplicate received an invalid batch or uninitialized state");
    }
    bool dropped = false;
    for (size_t col = 0; col < this->typeIds.size(); ++col) {
        const auto actual = batch->Get(col)->GetTypeId();
        const int expected = this->typeIds[col];
        const bool timestamp = expected == OMNI_TIMESTAMP &&
                               (actual == OMNI_LONG || actual == OMNI_TIMESTAMP ||
                                actual == OMNI_TIMESTAMP_WITHOUT_TIME_ZONE);
        if (actual != expected && actual != payloadVectorType(expected) && !timestamp) {
            throw std::invalid_argument("WindowDeduplicate vector type does not match its input schema");
        }
    }
    for (int i = 0; i < batch->GetRowCount(); ++i) {
        if (batch->getRowKind(i) != RowKind::INSERT) {
            throw std::invalid_argument("WindowDeduplicate requires INSERT input");
        }
        auto row = this->copyRow(batch, i);
        if (row->isNullAt(this->windowEndIndex) || row->isNullAt(this->rowtimeIndex)) {
            throw std::invalid_argument("WindowDeduplicate requires non-null event time and window end");
        }
        const int64_t end = *row->getLong(this->windowEndIndex);
        if (end == std::numeric_limits<int64_t>::min()) {
            throw std::invalid_argument("WindowDeduplicate window end underflows timer timestamp");
        }
        if (TimeWindowUtil::isWindowFired(end, this->currentProgress, this->shiftTimeZone)) {
            dropped = true;
            continue;
        }
        auto key = std::shared_ptr<BinaryRowData>(BinaryRowData::createBinaryRowDataWithMem(this->keyFields.size()));
        for (size_t col = 0; col < this->keyFields.size(); ++col) {
            int field = this->keyFields[col];
            if (row->isNullAt(field)) {
                key->setNullAt(col);
            } else {
                key->setLong(col, *row->getLong(field));
            }
        }
        this->backend->setCurrentKey(key);
        this->state->setCurrentNamespace(end);
        // Bypass Falcon so candidate ownership does not depend on cache hit or adaptive cache sizing.
        RowData* previous = this->rocksState != nullptr ? this->rocksState->getValue() : this->state->value();
        std::unique_ptr<RowData> readGuard(this->rocksState != nullptr ? previous : nullptr);
        const int64_t time = *row->getLong(this->rowtimeIndex);
        const bool replace = previous == nullptr || (this->keepLastRow ? time >= *previous->getLong(this->rowtimeIndex)
                                                                     : time < *previous->getLong(this->rowtimeIndex));
        if (replace) {
            if (this->rocksState != nullptr) {
                this->rocksState->writeValue(row.get());
            } else {
                this->state->update(row.get());
            }
            if (this->heapState) {
                row.release();
                delete previous; // Heap replacement retains the new row but does not delete the old value.
            }
        }
        this->timerService->registerEventTimeTimer(
            end, TimeWindowUtil::toEpochMillsForTimer(end - 1, this->shiftTimeZone));
    }
    return dropped;
}

void RowTimeWindowDeduplicateProcessor::advanceProgress(long progress)
{
    this->currentProgress = std::max(this->currentProgress, static_cast<int64_t>(progress));
}

void RowTimeWindowDeduplicateProcessor::prepareCheckpoint()
{
    // Every candidate is already in keyed state before processBatch returns.
}

void RowTimeWindowDeduplicateProcessor::fireWindow(int64_t windowEnd)
{
    this->state->setCurrentNamespace(windowEnd);
    RowData* row = this->rocksState != nullptr ? this->rocksState->getValue() : this->state->value();
    std::unique_ptr<RowData> readGuard(this->rocksState != nullptr ? row : nullptr);
    if (row == nullptr) {
        return;
    }
    std::vector<omniruntime::type::DataTypeId> outputTypes;
    for (int type : this->typeIds) {
        outputTypes.push_back(static_cast<omniruntime::type::DataTypeId>(type));
    }
    auto batch = std::unique_ptr<omnistream::VectorBatch>(omnistream::VectorBatch::CreateVectorBatch(1, outputTypes));
    for (size_t col = 0; col < this->typeIds.size(); ++col) {
        int id = payloadVectorType(this->typeIds[col]);
        rowDeserializerCenter.at(id)(batch->Get(col), 0, static_cast<BinaryRowData*>(row), col);
    }
    batch->setRowKind(0, RowKind::INSERT);
    auto record = std::make_unique<StreamRecord>(batch.get());
    batch.release();
    this->output->collect(record.release());
}

void RowTimeWindowDeduplicateProcessor::clearWindow(int64_t windowEnd)
{
    this->state->setCurrentNamespace(windowEnd);
    if (this->rocksState != nullptr) {
        this->rocksState->deleteValue();
    } else {
        this->state->clear();
    }
}

void RowTimeWindowDeduplicateProcessor::close() {}

TypeSerializer* RowTimeWindowDeduplicateProcessor::createWindowSerializer()
{
    return LongSerializer::INSTANCE;
}

Output* RowTimeWindowDeduplicateProcessor::getOutput()
{
    return this->output;
}

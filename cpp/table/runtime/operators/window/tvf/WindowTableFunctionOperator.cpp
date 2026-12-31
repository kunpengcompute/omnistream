/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT.
 * See the Mulan PSL v2 for more details.
 */

#include "WindowTableFunctionOperator.h"

#include <utility>

#include "table/runtime/operators/window/assigners/CumulativeWindowAssigner.h"
#include "table/runtime/operators/window/assigners/SlidingWindowAssigner.h"
#include "table/runtime/operators/window/assigners/TumblingWindowAssigner.h"
#include "table/types/logical/LogicalType.h"
#include "table/types/logical/LogicTypeUtils.h"
#include "core/include/common.h"
#include "streaming/runtime/tasks/ProcessingTimeService.h"

using json = nlohmann::json;
using omniruntime::type::DataTypeId;

namespace {
// 是否为 int64 承载的时间类型（TIME/TIMESTAMP 族，不含 OMNI_LONG）。
bool IsInt64TimeType(DataTypeId typeId)
{
    return typeId == omniruntime::type::OMNI_TIME_WITHOUT_TIME_ZONE ||
           typeId == omniruntime::type::OMNI_TIMESTAMP ||
           typeId == omniruntime::type::OMNI_TIMESTAMP_WITHOUT_TIME_ZONE ||
           typeId == omniruntime::type::OMNI_TIMESTAMP_WITH_LOCAL_TIME_ZONE;
}

// 编码无关地读取 int64 承载的时间列，返回 {value, isNull}。
// 采用与 Flink 一致的语义：经由统一的行访问抽象按 schema 读取，与底层存储编码无关；
// 这里兼容 FLAT / DICTIONARY / CONST 三种编码。OmniOperatorJIT 的 CopyPositionsVector 对
// DICT/CONST 的 TIME/TIMESTAMP 变体缺少分支，故由本算子自行处理这些列，避免依赖共享库修复。
std::pair<int64_t, bool> ReadInt64TimeCell(omniruntime::vec::BaseVector* vec, int32_t row)
{
    // 先校验实际类型为 int64 承载（OMNI_LONG 或 TIME/TIMESTAMP 族），避免上游类型与声明不一致时
    // 对非 int64 向量做 reinterpret_cast 导致越界/崩溃。
    const DataTypeId typeId = vec->GetTypeId();
    if (typeId != omniruntime::type::OMNI_LONG && !IsInt64TimeType(typeId)) {
        THROW_LOGIC_EXCEPTION(
            "WindowTableFunction: time column must be int64-backed, but got " << typeId);
    }
    switch (vec->GetEncoding()) {
        case omniruntime::vec::OMNI_FLAT: {
            auto* flat = reinterpret_cast<omniruntime::vec::Vector<int64_t>*>(vec);
            if (flat->IsNull(row)) {
                return {0, true};
            }
            return {flat->GetValue(row), false};
        }
        case omniruntime::vec::OMNI_DICTIONARY: {
            auto* dict =
                reinterpret_cast<omniruntime::vec::Vector<omniruntime::vec::DictionaryContainer<int64_t>>*>(vec);
            // 字典编码空行的 values 索引可能为 -1，先 GetValue 会越界，必须先判 IsNull。
            if (dict->IsNull(row)) {
                return {0, true};
            }
            return {dict->GetValue(row), false};
        }
        case omniruntime::vec::OMNI_ENCODING_CONST: {
            auto* constVec = reinterpret_cast<omniruntime::vec::ConstVector<int64_t>*>(vec);
            // CONST 向量是单个标量重复；null 状态取索引 0。
            const bool isNull = constVec->IsNull(0);
            return {isNull ? 0 : constVec->GetConstValue(), isNull};
        }
        default:
            THROW_LOGIC_EXCEPTION("WindowTableFunction: unsupported time column encoding "
                << static_cast<int>(vec->GetEncoding()));
    }
}
} // namespace

WindowTableFunctionOperator::WindowTableFunctionOperator(const nlohmann::json& config, Output* output)
    : AbstractStreamOperator(output),
      description_(config)
{
    inputTypeStrs_ = config["inputTypes"].get<std::vector<std::string>>();
    outputTypeStrs_ = config["outputTypes"].get<std::vector<std::string>>();
    if (outputTypeStrs_.size() != inputTypeStrs_.size() + 3) {
        THROW_LOGIC_EXCEPTION(
            "WindowTableFunction outputTypes must be inputTypes plus 3 window columns, but got inputTypes size "
                << inputTypeStrs_.size() << " and outputTypes size " << outputTypeStrs_.size());
    }
    for (const auto& typeStr : inputTypeStrs_) {
        inputTypeIds_.push_back(LogicalType::flinkTypeToOmniTypeId(typeStr));
    }
    for (const auto& typeStr : outputTypeStrs_) {
        outputTypeIds_.push_back(LogicalType::flinkTypeToOmniTypeId(typeStr));
    }

    isEventTime_ = config.value("timeType", std::string("event")) == "event";
    rowtimeIndex_ = config.contains("timeAttributeIndex") ? config["timeAttributeIndex"].get<int64_t>() : -1;
    shiftTimeZone_ = config.value("shiftTimeZone", std::string("UTC"));

    if (isEventTime_ && rowtimeIndex_ < 0) {
        THROW_LOGIC_EXCEPTION("Event time WindowTableFunction requires timeAttributeIndex >= 0");
    }
    if (rowtimeIndex_ >= static_cast<int64_t>(inputTypeStrs_.size())) {
        THROW_LOGIC_EXCEPTION(
            "timeAttributeIndex is out of range of inputTypes, timeAttributeIndex=" << rowtimeIndex_);
    }

    // —— 数据类型契约校验（对齐 Flink WindowTableFunction 的输出 schema）——
    // Flink: 原列原样透传；window_start/window_end 恒为 TIMESTAMP(3)，
    //        window_time = 时间属性类型（proc 为 TIMESTAMP_LTZ(3)），读取精度恒为 3。
    // 这里以声明字符串/声明 DataTypeId 为唯一权威，不依赖 LogicalType::flinkTypeToOmniTypeId
    // 对 TIMESTAMP_WITHOUT_TIME_ZONE 的覆盖式双重映射（根因在共享层，不在本算子修复范围）。
    const size_t inputColCount = inputTypeStrs_.size();
    for (size_t i = 0; i < inputColCount; ++i) {
        if (outputTypeIds_[i] != inputTypeIds_[i]) {
            THROW_LOGIC_EXCEPTION(
                "WindowTableFunction pass-through column " << i
                    << " type mismatch between inputTypes and outputTypes");
        }
    }

    auto isTimestampWithoutTimeZone = [](DataTypeId id) {
        return id == omniruntime::type::OMNI_TIMESTAMP ||
               id == omniruntime::type::OMNI_TIMESTAMP_WITHOUT_TIME_ZONE;
    };
    auto requirePrecision3 = [](const std::string& typeStr, const std::string& role) {
        // 复用 LogicTypeUtils 解析精度：TIMESTAMP 缺省精度按 3，兼容不带 "(3)" 的写法，
        // 避免误拦；显式声明为其它精度（如 (6)/(9)）仍拒绝。
        const std::string stripped = LogicTypeUtils::stripFlinkTypeExtras(typeStr);
        const int precision = LogicTypeUtils::optionsFromFlinkType(stripped).value("precision", 3);
        if (precision != 3) {
            THROW_LOGIC_EXCEPTION("WindowTableFunction " << role
                << " must be TIMESTAMP(3)/TIMESTAMP_LTZ(3), but got " << typeStr);
        }
    };

    const std::string& windowStartType = outputTypeStrs_[inputColCount];
    const std::string& windowEndType = outputTypeStrs_[inputColCount + 1];
    const std::string& windowTimeType = outputTypeStrs_[inputColCount + 2];

    if (!isTimestampWithoutTimeZone(outputTypeIds_[inputColCount]) ||
        !isTimestampWithoutTimeZone(outputTypeIds_[inputColCount + 1])) {
        THROW_LOGIC_EXCEPTION(
            "WindowTableFunction window_start/window_end must be TIMESTAMP(3), but got "
                << windowStartType << " / " << windowEndType);
    }
    requirePrecision3(windowStartType, "window_start");
    requirePrecision3(windowEndType, "window_end");

    if (!IsInt64TimeType(outputTypeIds_[inputColCount + 2])) {
        THROW_LOGIC_EXCEPTION(
            "WindowTableFunction window_time must be TIMESTAMP(3)/TIMESTAMP_LTZ(3), but got " << windowTimeType);
    }
    requirePrecision3(windowTimeType, "window_time");

    if (isEventTime_) {
        // window_time 必须与事件时间属性类型一致（Flink: window_time = rowtime 类型）。
        if (outputTypeIds_[inputColCount + 2] != inputTypeIds_[rowtimeIndex_]) {
            THROW_LOGIC_EXCEPTION(
                "WindowTableFunction window_time type must match event-time attribute type");
        }
    } else if (config.contains("timeAttributeType")) {
        const DataTypeId attrId =
            LogicalType::flinkTypeToOmniTypeId(config.at("timeAttributeType").get<std::string>());
        if (outputTypeIds_[inputColCount + 2] != attrId) {
            THROW_LOGIC_EXCEPTION(
                "WindowTableFunction window_time type must match processing-time attribute type");
        }
    } else if (outputTypeIds_[inputColCount + 2] != omniruntime::type::OMNI_TIMESTAMP_WITH_LOCAL_TIME_ZONE) {
        THROW_LOGIC_EXCEPTION(
            "WindowTableFunction processing-time window_time must be TIMESTAMP_LTZ(3)");
    }

    // windowType 由 Java 规划侧权威下发（对应 Flink createWindowAssigner 的分派决策），
    // 此处仅按权威字段实例化对应 assigner，不再解析 window 计划字符串。
    // 放到最后分配：确保上面的校验一旦抛异常，windowAssigner_ 尚未分配，
    // 避免构造失败路径下（析构函数不会执行）windowAssigner_ 内存泄漏。
    const std::string windowType = config.at("windowType").get<std::string>();
    const int64_t offset = config.contains("windowOffset") ? config["windowOffset"].get<int64_t>() : 0;
    if (windowType == "TUMBLE") {
        windowAssigner_ = new TumblingWindowAssigner(config.at("windowSize").get<int64_t>(), offset, isEventTime_);
    } else if (windowType == "HOP") {
        windowAssigner_ = new SlidingWindowAssigner(config.at("windowSize").get<int64_t>(),
            config.at("windowSlide").get<int64_t>(), offset, isEventTime_);
    } else if (windowType == "CUMULATE") {
        windowAssigner_ = new CumulativeWindowAssigner(config.at("maxSize").get<int64_t>(),
            config.at("step").get<int64_t>(), offset, isEventTime_);
    } else {
        THROW_LOGIC_EXCEPTION("Unsupported window type: " + windowType);
    }
}

WindowTableFunctionOperator::~WindowTableFunctionOperator()
{
    delete windowAssigner_;
    delete collector_;
}

void WindowTableFunctionOperator::open()
{
    AbstractStreamOperator<long>::open();
    collector_ = new TimestampedCollector(output);
    collector_->eraseTimestamp();
}

const char* WindowTableFunctionOperator::getName()
{
    return "WindowTableFunctionOperator";
}

std::string WindowTableFunctionOperator::getTypeName()
{
    return "WindowTableFunctionOperator";
}

void WindowTableFunctionOperator::close()
{
    if (collector_ != nullptr) {
        collector_->close();
    }
    AbstractStreamOperator<long>::close();
}

void WindowTableFunctionOperator::processBatch(StreamRecord* input)
{
    auto record = std::unique_ptr<StreamRecord>(input);
    auto batch = std::unique_ptr<omnistream::VectorBatch>(
        reinterpret_cast<omnistream::VectorBatch*>(record->getValue()));
    if (batch == nullptr || batch->GetRowCount() <= 0) {
        return;
    }
    processBatchInternal(batch.get());
}

void WindowTableFunctionOperator::processBatchInternal(omnistream::VectorBatch* batch)
{
    if (batch == nullptr) {
        return;
    }
    const int32_t rowCount = batch->GetRowCount();
    if (rowCount <= 0) {
        return;
    }
    std::vector<std::vector<TimeWindow>> windowsByRow(rowCount);
    for (int32_t i = 0; i < rowCount; ++i) {
        int64_t timestamp;
        if (isEventTime_) {
            auto* timeVector = batch->GetVectors()[rowtimeIndex_];
            // 时间列类型守卫：只接受 int64 承载类型；具体编码（FLAT/DICT/CONST）由
            // ReadInt64TimeCell 统一处理，避免对错误类型做 reinterpret_cast。
            // 注意：上游 Java→Native 边界（OmniAbstractStreamTaskNetworkInput 的 setLong）
            // 可能把 TIMESTAMP 降级为 OMNI_LONG（根因不在本算子修复范围），故此处接受
            // OMNI_LONG，并在 buildOutputBatch 中按声明类型重标，保持与 Flink 声明一致。
            const DataTypeId timeTypeId = timeVector->GetTypeId();
            if (timeTypeId != omniruntime::type::OMNI_LONG && !IsInt64TimeType(timeTypeId)) {
                THROW_LOGIC_EXCEPTION(
                    "WindowTableFunction event-time column must be int64-backed time type, but got "
                        << timeTypeId);
            }
            auto cell = ReadInt64TimeCell(timeVector, i);
            if (cell.second) {
                ++numNullRowTimeRecordsDropped_;
                continue;
            }
            timestamp = TimeWindowUtil::toUtcTimestampMills(cell.first, shiftTimeZone_);
        } else {
            ProcessingTimeService* processingTimeService = getProcessingTimeService();
            if (processingTimeService == nullptr) {
                THROW_LOGIC_EXCEPTION("Processing time WindowTableFunction requires ProcessingTimeService");
            }
            timestamp = TimeWindowUtil::toUtcTimestampMills(
                processingTimeService->getCurrentProcessingTime(), shiftTimeZone_);
        }
        windowsByRow[i] = windowAssigner_->assignWindows(nullptr, timestamp);
    }

    omnistream::VectorBatch* outputBatch = buildOutputBatch(batch, windowsByRow);
    if (outputBatch != nullptr) {
        collector_->collect(outputBatch);
    }
}

omnistream::VectorBatch* WindowTableFunctionOperator::buildOutputBatch(
    omnistream::VectorBatch* inputBatch, const std::vector<std::vector<TimeWindow>>& windowsByRow)
{
    const int32_t inputRowCount = inputBatch->GetRowCount();
    int32_t totalRows = 0;
    for (const auto& windows : windowsByRow) {
        totalRows += static_cast<int32_t>(windows.size());
    }
    if (totalRows <= 0) {
        return nullptr;
    }

    std::vector<int32_t> positions;
    positions.reserve(totalRows);
    for (int32_t i = 0; i < inputRowCount; ++i) {
        for (size_t j = 0; j < windowsByRow[i].size(); ++j) {
            positions.push_back(i);
        }
    }

    // 用 unique_ptr 贯穿构建过程做异常安全：任何中途抛异常（ReadInt64TimeCell / CopyPositionsVector /
    // toEpochMills 等）都会自动回收已分配对象；Append 成功后再 release 移交所有权给 VectorBatch。
    auto outputBatch = std::make_unique<omnistream::VectorBatch>(totalRows);
    const int32_t inputColCount = inputBatch->GetVectorCount();
    for (int32_t col = 0; col < inputColCount; ++col) {
        auto* inputVec = inputBatch->Get(col);
        std::unique_ptr<omniruntime::vec::BaseVector> outVec;
        // 时间列以“声明类型”为权威重建：FLAT/DICT/CONST 全覆盖，且可兜底上游把
        // TIMESTAMP 降级成 OMNI_LONG 的情况，保证输出 DataTypeId 与 Flink 声明一致。
        if (col < static_cast<int32_t>(inputTypeIds_.size()) && IsInt64TimeType(inputTypeIds_[col])) {
            auto rebuilt = std::make_unique<omniruntime::vec::Vector<int64_t>>(totalRows, inputTypeIds_[col]);
            for (int32_t k = 0; k < totalRows; ++k) {
                auto cell = ReadInt64TimeCell(inputVec, positions[k]);
                if (cell.second) {
                    rebuilt->SetNull(k);
                } else {
                    rebuilt->SetValue(k, cell.first);
                }
            }
            outVec = std::move(rebuilt);
        } else {
            // 非时间列（LONG/DECIMAL/字符串/ARRAY/MAP/ROW 等）沿用通用复制，保留源类型。
            // 说明：OmniOperatorJIT 的 CopyPositionsVector 对 DICT/CONST 的 TIME/TIMESTAMP
            // 变体缺分支；这些列已在上面走“编码无关读取器”，不依赖共享库修复。
            outVec = std::unique_ptr<omniruntime::vec::BaseVector>(
                omniruntime::vec::VectorHelper::CopyPositionsVector(
                    inputVec, positions.data(), 0, totalRows));
        }
        outputBatch->Append(outVec.release());
    }

    auto windowStartVec = std::make_unique<omniruntime::vec::Vector<int64_t>>(totalRows, outputTypeIds_[inputColCount]);
    auto windowEndVec =
        std::make_unique<omniruntime::vec::Vector<int64_t>>(totalRows, outputTypeIds_[inputColCount + 1]);
    auto windowTimeVec =
        std::make_unique<omniruntime::vec::Vector<int64_t>>(totalRows, outputTypeIds_[inputColCount + 2]);

    int32_t outRow = 0;
    for (int32_t i = 0; i < inputRowCount; ++i) {
        for (const auto& window : windowsByRow[i]) {
            windowStartVec->SetValue(outRow, window.getStart());
            windowEndVec->SetValue(outRow, window.getEnd());
            windowTimeVec->SetValue(outRow, TimeWindowUtil::toEpochMills(window.maxTimestamp(), shiftTimeZone_));
            outputBatch->setRowKind(outRow, inputBatch->getRowKind(i));
            ++outRow;
        }
    }
    outputBatch->Append(windowStartVec.release());
    outputBatch->Append(windowEndVec.release());
    outputBatch->Append(windowTimeVec.release());
    return outputBatch.release();
}

void WindowTableFunctionOperator::ProcessWatermark(Watermark* mark)
{
    output->emitWatermark(mark);
}

void WindowTableFunctionOperator::processWatermarkStatus(WatermarkStatus* watermarkStatus)
{
    output->emitWatermarkStatus(watermarkStatus);
}

void WindowTableFunctionOperator::initializeState(
    StreamTaskStateInitializerImpl* initializer, TypeSerializer* keySerializer)
{
    // 无状态红线：本算子与 Flink 的 WindowTableFunctionOperator 一样没有任何 operator/keyed/timer
    // state，savepoint 中只作为“空状态节点”存在并标记 OmniIsCompatible。禁止在此算子新增 managed
    // state，否则会引入 Flink 不存在的状态、破坏 checkpoint/savepoint 兼容。
    AbstractStreamOperator<long>::SetOperatorID(OneInputStreamOperator::GetOperatorID().toString());
    AbstractStreamOperator<long>::initializeState(initializer, keySerializer);
}

void WindowTableFunctionOperator::notifyCheckpointComplete(long checkpointId)
{
    AbstractStreamOperator<long>::notifyCheckpointComplete(checkpointId);
}

void WindowTableFunctionOperator::notifyCheckpointAborted(long checkpointId)
{
    AbstractStreamOperator<long>::notifyCheckpointAborted(checkpointId);
}

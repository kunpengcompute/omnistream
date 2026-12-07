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

#include "table/runtime/operators/join/interval/RowTimeIntervalJoinOperator.h"

#include <algorithm>
#include <cstdint>
#include <exception>
#include <string>
#include <vector>

#include "OmniOperatorJIT/core/src/vector/vector.h"
#include "OmniOperatorJIT/core/src/type/data_type.h"
#include "core/include/common.h"
#include "table/runtime/operators/join/interval/IntervalJoinCacheSerializer.h"

namespace {

std::string StripFlinkTypeExtras(std::string type)
{
    static const std::string nullSuffix = " NOT NULL";
    if (type.size() >= nullSuffix.size() &&
        type.compare(type.size() - nullSuffix.size(), nullSuffix.size(), nullSuffix) == 0) {
        type.resize(type.size() - nullSuffix.size());
    }
    return type;
}

bool TryGetTimestampPrecision(const std::string& rawType, int32_t* precision)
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

bool IsTimestampTypeId(int32_t typeId)
{
    return typeId == static_cast<int32_t>(omniruntime::type::DataTypeId::OMNI_TIMESTAMP) ||
           typeId ==
               static_cast<int32_t>(omniruntime::type::DataTypeId::OMNI_TIMESTAMP_WITHOUT_TIME_ZONE) ||
           typeId == static_cast<int32_t>(
                         omniruntime::type::DataTypeId::OMNI_TIMESTAMP_WITH_LOCAL_TIME_ZONE);
}

void ValidateTimeColumn(const std::string& rawType, int32_t typeId, const char* side)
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

} // namespace

template <typename K>
RowTimeIntervalJoinOperator<K>::RowTimeIntervalJoinOperator(const nlohmann::json& config, Output* output)
    : IntervalJoinOperatorBase<K>(config, output)
{
    // State logical types are derived separately so CHAR keeps its declared length and NOT NULL
    // is preserved for the serializer snapshot (the ordinary input type strings omit them).
    this->leftStateTypes_ = config.contains("leftStateTypes")
                                ? config["leftStateTypes"].get<std::vector<std::string>>()
                                : config["leftInputTypes"].get<std::vector<std::string>>();
    this->rightStateTypes_ = config.contains("rightStateTypes")
                                 ? config["rightStateTypes"].get<std::vector<std::string>>()
                                 : config["rightInputTypes"].get<std::vector<std::string>>();
    if (this->leftStateTypes_.size() != this->leftTypes_.size()
        || this->rightStateTypes_.size() != this->rightTypes_.size()) {
        THROW_LOGIC_EXCEPTION(
            "RowTimeIntervalJoin state type count does not match the input type count");
    }
    this->leftTimeIdx_ = config["leftTimeIndex"].get<int32_t>();
    this->rightTimeIdx_ = config["rightTimeIndex"].get<int32_t>();
    if (this->leftTimeIdx_ < 0 || this->leftTimeIdx_ >= static_cast<int32_t>(this->leftTypes_.size())
        || this->rightTimeIdx_ < 0 || this->rightTimeIdx_ >= static_cast<int32_t>(this->rightTypes_.size())) {
        THROW_LOGIC_EXCEPTION("RowTimeIntervalJoin time index is out of range");
    }
    ValidateTimeColumn(
        config["leftInputTypes"].at(static_cast<size_t>(this->leftTimeIdx_)).get<std::string>(),
        this->leftTypes_[this->leftTimeIdx_],
        "left");
    ValidateTimeColumn(
        config["rightInputTypes"].at(static_cast<size_t>(this->rightTimeIdx_)).get<std::string>(),
        this->rightTypes_[this->rightTimeIdx_],
        "right");
}

template <typename K>
RowTimeIntervalJoinOperator<K>::~RowTimeIntervalJoinOperator() = default;

template <typename K>
bool RowTimeIntervalJoinOperator<K>::UsesEventTime() const
{
    return true;
}

template <typename K>
void RowTimeIntervalJoinOperator<K>::UpdateOperatorTime()
{
    int64_t watermark =
        this->internalTimerService_ != nullptr ? this->internalTimerService_->currentWatermark() : INT64_MIN;
    this->leftOperatorTime_ = watermark > 0 ? watermark : 0;
    this->rightOperatorTime_ = this->leftOperatorTime_;
}

template <typename K>
int64_t RowTimeIntervalJoinOperator<K>::GetTimeForLeftRow(RowData* row) const
{
    // Flink stores compact TIMESTAMP(p<=3) as epoch millis and getLong() on a null slot reads
    // zero, so treating a null time column as 0 preserves TimeIntervalJoin semantics.
    return row->isNullAt(this->leftTimeIdx_) ? 0 : *row->getLong(this->leftTimeIdx_);
}

template <typename K>
int64_t RowTimeIntervalJoinOperator<K>::GetTimeForRightRow(RowData* row) const
{
    return row->isNullAt(this->rightTimeIdx_) ? 0 : *row->getLong(this->rightTimeIdx_);
}

template <typename K>
void RowTimeIntervalJoinOperator<K>::RegisterTimer(int64_t cleanupTime)
{
    this->internalTimerService_->registerEventTimeTimer(VoidNamespace(), cleanupTime);
}

template <typename K>
TypeSerializer* RowTimeIntervalJoinOperator<K>::CreateLeftCacheSerializer()
{
    return new IntervalJoinCacheSerializer(
        static_cast<int32_t>(this->leftTypes_.size()), this->leftStateTypes_);
}

template <typename K>
TypeSerializer* RowTimeIntervalJoinOperator<K>::CreateRightCacheSerializer()
{
    return new IntervalJoinCacheSerializer(
        static_cast<int32_t>(this->rightTypes_.size()), this->rightStateTypes_);
}

template <typename K>
int64_t RowTimeIntervalJoinOperator<K>::getMaxOutputDelay() const
{
    return std::max(this->leftRelativeSize_, this->rightRelativeSize_) + this->allowedLateness_;
}

template <typename K>
std::string RowTimeIntervalJoinOperator<K>::getTypeName()
{
    return "RowTimeIntervalJoinOperator";
}

template class RowTimeIntervalJoinOperator<std::shared_ptr<RowData>>;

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

#include "table/runtime/operators/join/interval/ProcTimeIntervalJoinOperator.h"

#include <cstdint>
#include <string>
#include <vector>

#include "core/include/common.h"
#include "table/runtime/operators/join/interval/ProcTimeIntervalJoinCacheSerializer.h"

template <typename K>
ProcTimeIntervalJoinOperator<K>::ProcTimeIntervalJoinOperator(
    const nlohmann::json& config, Output* output)
    : IntervalJoinOperatorBase<K>(config, output)
{
    // State logical types are derived separately so CHAR keeps its declared length for the
    // serializer snapshot (the ordinary input type strings omit it).
    this->leftStateTypes_ = config.contains("leftStateTypes")
                                ? config["leftStateTypes"].get<std::vector<std::string>>()
                                : config["leftInputTypes"].get<std::vector<std::string>>();
    this->rightStateTypes_ = config.contains("rightStateTypes")
                                 ? config["rightStateTypes"].get<std::vector<std::string>>()
                                 : config["rightInputTypes"].get<std::vector<std::string>>();
    if (this->leftStateTypes_.size() != this->leftTypes_.size()
        || this->rightStateTypes_.size() != this->rightTypes_.size()) {
        THROW_LOGIC_EXCEPTION(
            "ProcTimeIntervalJoin state type count does not match the input type count");
    }
}

template <typename K>
ProcTimeIntervalJoinOperator<K>::~ProcTimeIntervalJoinOperator() = default;

template <typename K>
bool ProcTimeIntervalJoinOperator<K>::UsesEventTime() const
{
    return false;
}

template <typename K>
void ProcTimeIntervalJoinOperator<K>::UpdateOperatorTime()
{
    this->leftOperatorTime_ = this->internalTimerService_->currentProcessingTime();
    this->rightOperatorTime_ = this->leftOperatorTime_;
}

template <typename K>
int64_t ProcTimeIntervalJoinOperator<K>::GetTimeForLeftRow(RowData*) const
{
    return this->leftOperatorTime_;
}

template <typename K>
int64_t ProcTimeIntervalJoinOperator<K>::GetTimeForRightRow(RowData*) const
{
    return this->rightOperatorTime_;
}

template <typename K>
void ProcTimeIntervalJoinOperator<K>::RegisterTimer(int64_t cleanupTime)
{
    this->internalTimerService_->registerProcessingTimeTimer(VoidNamespace(), cleanupTime);
}

template <typename K>
TypeSerializer* ProcTimeIntervalJoinOperator<K>::CreateLeftCacheSerializer()
{
    return new ProcTimeIntervalJoinCacheSerializer(
        static_cast<int32_t>(this->leftTypes_.size()), this->leftStateTypes_);
}

template <typename K>
TypeSerializer* ProcTimeIntervalJoinOperator<K>::CreateRightCacheSerializer()
{
    return new ProcTimeIntervalJoinCacheSerializer(
        static_cast<int32_t>(this->rightTypes_.size()), this->rightStateTypes_);
}

template <typename K>
int64_t ProcTimeIntervalJoinOperator<K>::getMaxOutputDelay() const
{
    // Processing-time interval join must not hold back watermarks.
    return 0;
}

template <typename K>
std::string ProcTimeIntervalJoinOperator<K>::getTypeName()
{
    return "ProcTimeIntervalJoinOperator";
}

template class ProcTimeIntervalJoinOperator<std::shared_ptr<RowData>>;

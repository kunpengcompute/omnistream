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

#include "table/runtime/operators/join/interval/ProcTimeIntervalJoinCacheSerializer.h"

#include <nlohmann/json.hpp>

#include "core/include/common.h"
#include "core/memory/DataInputDeserializer.h"
#include "core/typeutils/SerializerJsonInfo.h"
#include "table/data/RowData.h"
#include "table/typeutils/RowDataSerializer.h"
#include "table/types/logical/RowType.h"

ProcTimeIntervalJoinCacheSerializer::ProcTimeIntervalJoinCacheSerializer(
    int numFields, const std::vector<std::string>& stateTypes)
{
    if (static_cast<int>(stateTypes.size()) != numFields) {
        THROW_LOGIC_EXCEPTION(
            "ProcTimeIntervalJoinCacheSerializer requires " + std::to_string(numFields) +
            " state types, but got " + std::to_string(stateTypes.size()));
    }
    auto* rowType = new omnistream::RowType(true, stateTypes);
    rowSerializer = new RowDataSerializer(rowType);
    // RowDataSerializer copies the row type, so the temporary can be released here.
    delete rowType;
    // deserialize() allocates a fresh heap object on every call.
    setSelfBufferReusable(false);
}

ProcTimeIntervalJoinCacheSerializer::~ProcTimeIntervalJoinCacheSerializer()
{
    delete rowSerializer;
    rowSerializer = nullptr;
}

void ProcTimeIntervalJoinCacheSerializer::serialize(void* record, DataOutputSerializer& target)
{
    auto* cache = reinterpret_cast<IntervalJoinCache*>(record);
    if (cache == nullptr) {
        target.writeInt(0);
        return;
    }
    target.writeInt(static_cast<uint32_t>(cache->size()));
    for (auto& entry : *cache) {
        rowSerializer->serialize(entry.first.get(), target);
        target.writeBoolean(entry.second);
    }
}

void* ProcTimeIntervalJoinCacheSerializer::deserialize(DataInputView& source)
{
    int size = source.readInt();
    auto cache = std::make_shared<IntervalJoinCache>();
    if (size > 0) {
        cache->reserve(static_cast<size_t>(size));
        for (int i = 0; i < size; ++i) {
            auto* reused = reinterpret_cast<RowData*>(rowSerializer->deserialize(source));
            bool joined = source.readBoolean();
            if (reused == nullptr) {
                cache->emplace_back(std::shared_ptr<RowData>(), joined);
                continue;
            }
            cache->emplace_back(std::shared_ptr<RowData>(reused->copy()), joined);
            if (!rowSerializer->isReusable()) {
                delete reused;
            }
        }
    }
    return new std::shared_ptr<IntervalJoinCache>(std::move(cache));
}

const char* ProcTimeIntervalJoinCacheSerializer::getName() const
{
    return "ProcTimeIntervalJoinCacheSerializer";
}

std::string ProcTimeIntervalJoinCacheSerializer::toJson()
{
    // Flink's value type is List<Tuple2<RowData, Boolean>>. Emit the same nested shape so the
    // Java side can rebuild ListSerializer<Tuple2Serializer<RowDataSerializer, BooleanSerializer>>.
    nlohmann::json booleanJson;
    booleanJson[SerializerJsonInfo::TYPE_KEY] = static_cast<int>(SerializerType::BOOLEAN);

    nlohmann::json tupleJson;
    tupleJson[SerializerJsonInfo::TYPE_KEY] = static_cast<int>(SerializerType::TUPLE);
    tupleJson[SerializerJsonInfo::ELEMENT_TYPE_KEY] =
        "org.apache.flink.api.java.tuple.Tuple2";
    nlohmann::json fieldSerializers = nlohmann::json::array();
    fieldSerializers.push_back(rowSerializer->toJson());
    fieldSerializers.push_back(booleanJson.dump());
    tupleJson["fieldSerializers"] = fieldSerializers;

    nlohmann::json listJson;
    listJson[SerializerJsonInfo::TYPE_KEY] = static_cast<int>(SerializerType::LIST);
    listJson[SerializerJsonInfo::VALUE_SERIALIZER_KEY] = tupleJson.dump();
    return listJson.dump();
}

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

#include "table/runtime/operators/join/interval/IntervalJoinCacheSerializer.h"

#include "core/memory/DataInputDeserializer.h"
#include "table/data/RowData.h"
#include "table/typeutils/BinaryRowDataSerializer.h"

IntervalJoinCacheSerializer::IntervalJoinCacheSerializer(int numFields)
    : rowSerializer(new BinaryRowDataSerializer(numFields))
{
    // deserialize() allocates a fresh heap object on every call, so the state backend must
    // release the returned temporary instead of treating it as a reusable buffer.
    setSelfBufferReusable(false);
}

IntervalJoinCacheSerializer::~IntervalJoinCacheSerializer()
{
    delete rowSerializer;
    rowSerializer = nullptr;
}

void IntervalJoinCacheSerializer::serialize(void* record, DataOutputSerializer& target)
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

void* IntervalJoinCacheSerializer::deserialize(DataInputView& source)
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

const char* IntervalJoinCacheSerializer::getName() const
{
    return "IntervalJoinCacheSerializer";
}

std::string IntervalJoinCacheSerializer::toJson()
{
    SerializerJsonInfo typeJson = {SerializerType::LIST, "", nullptr, rowSerializer};
    return typeJson.toJson();
}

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

#ifndef OMNISTREAM_INTERVALJOINCACHESERIALIZER_H
#define OMNISTREAM_INTERVALJOINCACHESERIALIZER_H

#include "core/typeutils/TypeSerializerSingleton.h"
#include "table/runtime/operators/join/interval/IntervalJoinCache.h"

class BinaryRowDataSerializer;

class IntervalJoinCacheSerializer : public TypeSerializerSingleton {
public:
    explicit IntervalJoinCacheSerializer(int numFields);
    ~IntervalJoinCacheSerializer() override;

    IntervalJoinCacheSerializer(const IntervalJoinCacheSerializer&) = delete;
    IntervalJoinCacheSerializer& operator=(const IntervalJoinCacheSerializer&) = delete;

    void serialize(void* record, DataOutputSerializer& target) override;

    void* deserialize(DataInputView& source) override;

    [[nodiscard]] const char* getName() const override;

    BackendDataType getBackendId() const override
    {
        return BackendDataType::INTERVAL_JOIN_CACHE_BK;
    }

    std::string toJson() override;

private:
    BinaryRowDataSerializer* rowSerializer = nullptr;
};

#endif // OMNISTREAM_INTERVALJOINCACHESERIALIZER_H

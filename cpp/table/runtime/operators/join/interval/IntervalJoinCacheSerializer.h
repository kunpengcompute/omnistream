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

#include <string>
#include <vector>

#include "core/typeutils/TypeSerializerSingleton.h"
#include "table/runtime/operators/join/interval/IntervalJoinCache.h"

class RowDataSerializer;

/**
 * State value serializer shared by the row-time and processing-time interval joins.
 *
 * <p>Flink's {@code TimeIntervalJoin.open()} declares both caches as
 * {@code MapState<Long, List<Tuple2<RowData, Boolean>>>}, independently of the time domain.
 * This serializer mirrors that exact definition:
 *
 * <pre>
 * value bytes   : int32 size + (RowData bytes + 1 byte joined flag)...
 * serialized json: {type: LIST, valueSerializer: {type: TUPLE, element_type: Tuple2,
 *                    fieldSerializers: [RowDataSerializer.toJson(), {type: BOOLEAN}]}}
 * </pre>
 *
 * <p>{@link RowDataSerializer} (ROW metadata with the logical type) is used instead of
 * {@code BinaryRowDataSerializer} (BINARY_ROW) because Flink's interval join state is typed as
 * {@code InternalTypeInfo<RowData>}. The logical types come from {@code leftStateTypes} /
 * {@code rightStateTypes}, preserving CHAR length and NOT NULL so the serializer snapshot stays
 * compatible with Flink's {@code RowDataSerializer}.
 */
class IntervalJoinCacheSerializer : public TypeSerializerSingleton {
public:
    IntervalJoinCacheSerializer(int numFields, const std::vector<std::string>& stateTypes);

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
    RowDataSerializer* rowSerializer = nullptr;
};

#endif // OMNISTREAM_INTERVALJOINCACHESERIALIZER_H

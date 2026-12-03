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

#ifndef OMNISTREAM_PROCTIMEINTERVALJOINCACHESERIALIZER_H
#define OMNISTREAM_PROCTIMEINTERVALJOINCACHESERIALIZER_H

#include <string>
#include <vector>

#include "core/typeutils/TypeSerializerSingleton.h"
#include "table/runtime/operators/join/interval/IntervalJoinCache.h"

class RowDataSerializer;

/**
 * State value serializer for processing-time interval-join caches.
 *
 * <p>The runtime value is Omni's {@link IntervalJoinCache} (list of (RowData, joined-flag) pairs),
 * but the wire format and the serializer metadata are aligned with Flink's
 * {@code ListSerializer<Tuple2Serializer<RowDataSerializer, BooleanSerializer>>}. This makes the
 * native state directly convertible to a Flink savepoint without a dedicated adaptor:
 *
 * <pre>
 * value bytes   : int32 size + (RowData bytes + 1 byte joined flag)...
 * serialized json: {type: LIST, valueSerializer: {type: TUPLE, element_type: Tuple2,
 *                    fieldSerializers: [RowDataSerializer.toJson(), {type: BOOLEAN}]}}
 * </pre>
 *
 * <p>The serializer intentionally uses {@link RowDataSerializer} (ROW metadata with logical
 * type) instead of {@code BinaryRowDataSerializer} (BINARY_ROW), because Flink's interval join
 * state is typed as {@code InternalTypeInfo<RowData>}.
 */
class ProcTimeIntervalJoinCacheSerializer : public TypeSerializerSingleton {
public:
    ProcTimeIntervalJoinCacheSerializer(int numFields, const std::vector<std::string>& stateTypes);

    ~ProcTimeIntervalJoinCacheSerializer() override;

    ProcTimeIntervalJoinCacheSerializer(const ProcTimeIntervalJoinCacheSerializer&) = delete;
    ProcTimeIntervalJoinCacheSerializer& operator=(const ProcTimeIntervalJoinCacheSerializer&) = delete;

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

#endif // OMNISTREAM_PROCTIMEINTERVALJOINCACHESERIALIZER_H

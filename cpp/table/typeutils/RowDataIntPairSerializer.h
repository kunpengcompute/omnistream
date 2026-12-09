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

#ifndef OMNISTREAM_ROWDATAINTPAIRSERIALIZER_H
#define OMNISTREAM_ROWDATAINTPAIRSERIALIZER_H

#include <string>
#include <utility>
#include <vector>

#include "core/memory/DataOutputSerializer.h"
#include "core/typeutils/LongSerializer.h"
#include "core/typeutils/SerializerJsonInfo.h"
#include "core/typeutils/TypeSerializerSingleton.h"
#include "table/data/binary/BinaryRowData.h"
#include "table/typeutils/BinaryRowDataSerializer.h"
#include "table/typeutils/RowDataSerializer.h"
#include "table/types/logical/RowType.h"

// Single source of truth for UpdatableTopNFunction's MapState name. It is shared by
// the operator (state registration) and the restore bridge (OmniTaskBridgeImpl2),
// which must use the exact same name to rebuild the ROW_INT_PAIR_BK serializer.
inline constexpr const char* UPDATABLE_TOPN_STATE_NAME = "data-state-with-update";

// Value of UpdatableTopNFunction's "data-state-with-update" MapState
// (Flink: MapState<rowKey RowData, Tuple2<RowData, Integer>> where the
// Tuple2 f0 is the record and f1 is the inner rank within the same sort key).
//
// Wire format is byte-identical to Flink's TupleSerializer<Tuple2<RowData,Integer>>
// (TupleSerializer does not write an arity prefix):
//   [int32 rowSize]
//   [row bytes, preserving the RowKind byte]
//   [int32 innerRank]
//
// The row bytes are serialized with an inner BinaryRowDataSerializer whose arity
// is the full input row arity. `row` in RowDataIntPair is owned by the pair and
// must be deleted together with it.
struct RowDataIntPair {
    RowData* row; // owned deep copy of the record
    int innerRank;
};

class RowDataIntPairSerializer : public TypeSerializerSingleton {
public:
    // Metadata-less constructor: only valid for (de)serialization (e.g. the restore
    // path, which reconstructs the serializer from a known arity). It carries no
    // field type information, so toJson() must not be used on such an instance.
    explicit RowDataIntPairSerializer(int numFields)
        : rowSerializer_(numFields), numFields_(numFields)
    {
    }

    // The field type names are the full input row logical types. They are only
    // used to expose Flink-compatible metadata (toJson), so that the persisted
    // value serializer is byte/metadata-identical to Flink's
    // TupleSerializer<Tuple2<RowData, Integer>>.
    RowDataIntPairSerializer(int numFields, std::vector<std::string> fieldTypeNames)
        : rowSerializer_(numFields), numFields_(numFields)
    {
        omnistream::RowType rowType(false, fieldTypeNames);
        metaRowSerializer_ = new RowDataSerializer(&rowType);
    }

    // Takes ownership of metaRowSerializer. Used by the restore bridge to rebuild the
    // serializer together with the full row logical type recovered from the checkpoint
    // metadata, so toJson() is valid even before the operator re-registers the state.
    RowDataIntPairSerializer(int numFields, RowDataSerializer* metaRowSerializer)
        : rowSerializer_(numFields), numFields_(numFields), metaRowSerializer_(metaRowSerializer)
    {
    }

    ~RowDataIntPairSerializer() override
    {
        delete metaRowSerializer_;
        metaRowSerializer_ = nullptr;
    }

    // Returns a newly allocated RowDataIntPair* the caller owns.
    void* deserialize(DataInputView& source) override
    {
        const int length = source.readInt();
        if (length <= 0) {
            ERROR_RELEASE("RowDataIntPairSerializer::deserialize invalid length: " << length);
            THROW_LOGIC_EXCEPTION("RowDataIntPairSerializer::deserialize invalid length " + std::to_string(length));
        }
        if (length > MAX_ROW_BYTES) {
            ERROR_RELEASE("RowDataIntPairSerializer::deserialize length " << length << " exceeds max " << MAX_ROW_BYTES);
            THROW_LOGIC_EXCEPTION(
                "RowDataIntPairSerializer::deserialize length " + std::to_string(length) + " exceeds max " +
                std::to_string(MAX_ROW_BYTES));
        }
        auto* bytes = new uint8_t[length];
        source.readFully(bytes, length, 0, length);
        auto* row = new BinaryRowData(numFields_);
        row->own(bytes, 0, length, length);
        const int innerRank = source.readInt();
        return new RowDataIntPair{row, innerRank};
    }

    // record is a RowDataIntPair*.
    void serialize(void* record, DataOutputSerializer& target) override
    {
        auto* pair = static_cast<RowDataIntPair*>(record);
        rowSerializer_.serialize(pair->row, target);
        target.writeInt(static_cast<uint32_t>(pair->innerRank));
    }

    [[nodiscard]] const char* getName() const override
    {
        return "RowDataIntPairSerializer";
    }

    BackendDataType getBackendId() const override
    {
        return BackendDataType::ROW_INT_PAIR_BK;
    }

    // Emits the metadata of Flink's TupleTypeInfo<Tuple2<RowData, Integer>> so a
    // checkpoint/savepoint written by this operator carries the standard Flink
    // TupleSerializer schema (field0 = RowDataSerializer(inputRowType),
    // field1 = IntSerializer). The physical value bytes already match Flink's
    // TupleSerializer. A state-name anchored bridge in the restore path maps this
    // back to ROW_INT_PAIR_BK (see OmniTaskBridgeImpl2::convertResult).
    std::string toJson() override
    {
        // Fail fast instead of silently emitting an incomplete Tuple2 schema. Only the
        // two-argument constructor (which carries the input row field types) can produce
        // metadata equivalent to Flink's TupleSerializer<Tuple2<RowData, Integer>>.
        if (metaRowSerializer_ == nullptr) {
            THROW_LOGIC_EXCEPTION(
                "RowDataIntPairSerializer::toJson requires the field types; construct with "
                "(numFields, fieldTypeNames). The metadata-less constructor is only valid for "
                "deserialization.");
        }
        nlohmann::json jsonObj;
        jsonObj["type"] = static_cast<int>(SerializerType::TUPLE);
        jsonObj["element_type"] = std::string("org.apache.flink.api.java.tuple.Tuple2");
        nlohmann::json fieldArr = nlohmann::json::array();
        fieldArr.push_back(metaRowSerializer_->toJson());
        IntSerializer intSerializer;
        fieldArr.push_back(intSerializer.toJson());
        jsonObj["fieldSerializers"] = fieldArr;
        return jsonObj.dump();
    }

private:
    // Safety upper bound for a single serialized row. Flink itself has no such
    // limit; keep it large enough for any realistic row while still rejecting
    // corrupt/malicious lengths.
    static constexpr int MAX_ROW_BYTES = 64 * 1024 * 1024;

    BinaryRowDataSerializer rowSerializer_;
    int numFields_;
    RowDataSerializer* metaRowSerializer_ = nullptr;
};

#endif // OMNISTREAM_ROWDATAINTPAIRSERIALIZER_H

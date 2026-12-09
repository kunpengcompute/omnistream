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

#ifndef OMNISTREAM_UPDATABLETOPNSTATESCHEMA_H
#define OMNISTREAM_UPDATABLETOPNSTATESCHEMA_H

#include <exception>
#include <string>

#include <nlohmann/json.hpp>

#include "core/typeutils/SerializerJsonInfo.h"

// Schema validation for UpdatableTopNFunction's "data-state-with-update" MapState.
//
// The restore bridge only special-cases this state by name; that is not enough to
// safely rewrite the serializer. A legitimate state that merely shares the name (or a
// different Tuple2 variant) must fall back to the generic restore path instead of being
// mis-killed or, worse, silently decoded with the wrong field layout (e.g. reading a
// 4-byte Int where the persisted rank is an 8-byte Long).
//
// The expected structure is Flink's:
//   MapState<RowData, Tuple2<RowData, Integer>>
// whose metadata serializer is:
//   MapSerializer{ keySerializer = RowDataSerializer,
//                  valueSerializer = TupleSerializer{ field0 = RowDataSerializer,
//                                                     field1 = IntSerializer } }
//
// Both JSON dialects are accepted: the Java->C++ restore path nests objects, while the
// C++ writer dialect may embed a nested serializer as a JSON string.
namespace updatable_topn_state {

inline bool AsSerializerObject(const nlohmann::json& in, nlohmann::json& out)
{
    if (in.is_object()) {
        out = in;
        return true;
    }
    if (in.is_string()) {
        try {
            out = nlohmann::json::parse(in.get<std::string>());
        } catch (const std::exception&) {
            return false;
        }
        return out.is_object();
    }
    return false;
}

inline bool HasRowLogicalType(const nlohmann::json& obj)
{
    return obj.is_object() && obj.contains("logicalType") && obj.at("logicalType").is_object() &&
           obj.at("logicalType").contains("fields") && obj.at("logicalType").at("fields").is_array();
}

inline bool IsRowDataSerializer(const nlohmann::json& in)
{
    nlohmann::json obj;
    return AsSerializerObject(in, obj) && HasRowLogicalType(obj);
}

inline std::string SimpleSerializerName(const nlohmann::json& obj)
{
    if (!obj.is_object() || !obj.contains("serializerName") || !obj.at("serializerName").is_string()) {
        return "";
    }
    const std::string name = obj.at("serializerName").get<std::string>();
    const auto dot = name.rfind('.');
    return dot == std::string::npos ? name : name.substr(dot + 1);
}

// Exactly IntSerializer (not LongSerializer / BigIntSerializer).
inline bool IsIntSerializer(const nlohmann::json& in)
{
    nlohmann::json obj;
    if (!AsSerializerObject(in, obj)) {
        return false;
    }
    if (obj.contains("type") && obj.at("type").is_number_integer()) {
        return obj.at("type").get<int>() == static_cast<int>(SerializerType::INT);
    }
    return SimpleSerializerName(obj) == "IntSerializer";
}

// Full schema check for MapState<RowData, Tuple2<RowData, Integer>>. Never throws;
// returns false for anything that cannot be handled safely.
inline bool Matches(const nlohmann::json& stateSerializerJson)
{
    nlohmann::json state;
    if (!AsSerializerObject(stateSerializerJson, state)) {
        return false;
    }
    if (!state.contains("keySerializer") || !state.contains("valueSerializer")) {
        return false;
    }
    if (!IsRowDataSerializer(state.at("keySerializer"))) {
        return false;
    }

    nlohmann::json value;
    if (!AsSerializerObject(state.at("valueSerializer"), value)) {
        return false;
    }
    if (!value.contains("fieldSerializers") || !value.at("fieldSerializers").is_array()) {
        return false;
    }
    const auto& fieldSerializers = value.at("fieldSerializers");
    if (fieldSerializers.size() != 2) {
        return false;
    }
    return IsRowDataSerializer(fieldSerializers.at(0)) && IsIntSerializer(fieldSerializers.at(1));
}

} // namespace updatable_topn_state

#endif // OMNISTREAM_UPDATABLETOPNSTATESCHEMA_H

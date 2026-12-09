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

#include <gtest/gtest.h>

#include <nlohmann/json.hpp>

#include "jni/bridge/UpdatableTopNStateSchema.h"

namespace {

constexpr const char* kRowDataSerializer = "org.apache.flink.table.runtime.typeutils.RowDataSerializer";
constexpr const char* kIntSerializer = "org.apache.flink.api.common.typeutils.base.IntSerializer";
constexpr const char* kTupleSerializer = "org.apache.flink.api.java.typeutils.runtime.TupleSerializer";
constexpr const char* kMapSerializer = "org.apache.flink.api.common.typeutils.base.MapSerializer";

nlohmann::json RowDataSerializerJson(const std::string& fieldSuffix)
{
    nlohmann::json field;
    field["name"] = "f" + fieldSuffix;
    field["fieldType"] = {{"type", "BIGINT"}};
    field["description"] = "";

    nlohmann::json logicalType;
    logicalType["type"] = "ROW";
    logicalType["fields"] = nlohmann::json::array({field});

    nlohmann::json row;
    row["serializerName"] = kRowDataSerializer;
    row["logicalType"] = logicalType;
    return row;
}

nlohmann::json IntSerializerJson()
{
    return nlohmann::json{{"serializerName", kIntSerializer}};
}

nlohmann::json NamedSerializerJson(const std::string& simpleName)
{
    return nlohmann::json{{"serializerName",
                           std::string("org.apache.flink.api.common.typeutils.base.") + simpleName}};
}

nlohmann::json TupleSerializerJson(const nlohmann::json& field0, const nlohmann::json& field1)
{
    nlohmann::json tuple;
    tuple["serializerName"] = kTupleSerializer;
    tuple["fieldSerializers"] = nlohmann::json::array({field0, field1});
    return tuple;
}

nlohmann::json MapSerializerJson(const nlohmann::json& key, const nlohmann::json& value)
{
    nlohmann::json state;
    state["serializerName"] = kMapSerializer;
    state["keySerializer"] = key;
    state["valueSerializer"] = value;
    return state;
}

// Map<RowData, Tuple2<RowData, Integer>>: the real UpdatableTopN state.
nlohmann::json ValidUpdatableTopNState()
{
    return MapSerializerJson(
        RowDataSerializerJson("key"), TupleSerializerJson(RowDataSerializerJson("row"), IntSerializerJson()));
}

} // namespace

TEST(UpdatableTopNStateSchemaTest, AcceptsRealUpdatableTopN)
{
    EXPECT_TRUE(updatable_topn_state::Matches(ValidUpdatableTopNState()));
}

// A legitimate same-named MapState<Int, Int> must not be treated as UpdatableTopN.
TEST(UpdatableTopNStateSchemaTest, RejectsSameNamedIntInt)
{
    EXPECT_FALSE(updatable_topn_state::Matches(MapSerializerJson(IntSerializerJson(), IntSerializerJson())));
}

// Map<RowData, Tuple2<RowData, Long>> must be rejected (would read 4 bytes for an 8-byte rank).
TEST(UpdatableTopNStateSchemaTest, RejectsTuple2WithLongRank)
{
    const auto state = MapSerializerJson(
        RowDataSerializerJson("key"),
        TupleSerializerJson(RowDataSerializerJson("row"), NamedSerializerJson("LongSerializer")));
    EXPECT_FALSE(updatable_topn_state::Matches(state));
}

// Similar-looking but wrong type must not slip through suffix matching.
TEST(UpdatableTopNStateSchemaTest, RejectsTuple2WithBigIntRank)
{
    const auto state = MapSerializerJson(
        RowDataSerializerJson("key"),
        TupleSerializerJson(RowDataSerializerJson("row"), NamedSerializerJson("BigIntSerializer")));
    EXPECT_FALSE(updatable_topn_state::Matches(state));
}

TEST(UpdatableTopNStateSchemaTest, RejectsNonRowKey)
{
    const auto state = MapSerializerJson(
        IntSerializerJson(), TupleSerializerJson(RowDataSerializerJson("row"), IntSerializerJson()));
    EXPECT_FALSE(updatable_topn_state::Matches(state));
}

TEST(UpdatableTopNStateSchemaTest, RejectsNonRowTupleFieldZero)
{
    const auto state =
        MapSerializerJson(RowDataSerializerJson("key"), TupleSerializerJson(IntSerializerJson(), IntSerializerJson()));
    EXPECT_FALSE(updatable_topn_state::Matches(state));
}

TEST(UpdatableTopNStateSchemaTest, RejectsWrongArity)
{
    nlohmann::json tuple;
    tuple["serializerName"] = kTupleSerializer;
    tuple["fieldSerializers"] = nlohmann::json::array({RowDataSerializerJson("row")});
    EXPECT_FALSE(updatable_topn_state::Matches(MapSerializerJson(RowDataSerializerJson("key"), tuple)));

    tuple["fieldSerializers"] =
        nlohmann::json::array({RowDataSerializerJson("row"), IntSerializerJson(), IntSerializerJson()});
    EXPECT_FALSE(updatable_topn_state::Matches(MapSerializerJson(RowDataSerializerJson("key"), tuple)));
}

TEST(UpdatableTopNStateSchemaTest, RejectsNonMapOuter)
{
    EXPECT_FALSE(updatable_topn_state::Matches(TupleSerializerJson(RowDataSerializerJson("row"), IntSerializerJson())));
    EXPECT_FALSE(updatable_topn_state::Matches(nlohmann::json("not-a-serializer")));
}

// C++ writer dialect: numeric SerializerType codes.
TEST(UpdatableTopNStateSchemaTest, AcceptsNumericTypeDialect)
{
    nlohmann::json intByType = {{"type", static_cast<int>(SerializerType::INT)}};
    EXPECT_TRUE(updatable_topn_state::Matches(
        MapSerializerJson(RowDataSerializerJson("key"), TupleSerializerJson(RowDataSerializerJson("row"), intByType))));

    nlohmann::json longByType = {{"type", static_cast<int>(SerializerType::LONG)}};
    EXPECT_FALSE(updatable_topn_state::Matches(
        MapSerializerJson(RowDataSerializerJson("key"), TupleSerializerJson(RowDataSerializerJson("row"), longByType))));
}

// C++ writer dialect may embed each nested serializer as a JSON string.
TEST(UpdatableTopNStateSchemaTest, AcceptsStringEmbeddedFieldSerializers)
{
    const nlohmann::json rowAsString = RowDataSerializerJson("row").dump();
    const nlohmann::json intAsString = IntSerializerJson().dump();
    EXPECT_TRUE(updatable_topn_state::Matches(
        MapSerializerJson(RowDataSerializerJson("key"), TupleSerializerJson(rowAsString, intAsString))));
}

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

#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include "connector/kafka/sink/DynamicKafkaRecordSerializationSchema.h"
#include "connector/kafka/source/reader/deserializer/DynamicKafkaDeserializationSchema.h"
#include "test/core/operators/OutputTest.h"

namespace {
using nlohmann::json;
using omnistream::VectorBatch;
using namespace omniruntime::type;

constexpr int64_t USER_ID = 9007199254740993LL;
const json DESCRIPTION = {
    {"physicalTypes", {"VARCHAR(9)", "BIGINT", "TIMESTAMP(3)", "DOUBLE"}},
    {"outputTypes", {"VARCHAR(9)", "BIGINT", "TIMESTAMP(3)", "DOUBLE"}},
    {"outputNames", {"region", "user_id", "updated_at", "weight"}},
    {"keyProjection", {1}},
    {"keyFieldNames", {"pk_user_id"}},
    {"valueProjection", {3, 0, 2}},
    {"valueFieldNames", {"weight", "region", "updated_at"}},
};

class KafkaMessage : public RdKafka::Message {
public:
    MOCK_METHOD(const std::string*, key, (), (const, override));
    MOCK_METHOD(void*, payload, (), (const, override));
    MOCK_METHOD(size_t, len, (), (const, override));
    MOCK_METHOD(RdKafka::MessageTimestamp, timestamp, (), (const, override));

    std::string errstr() const override
    {
        return {};
    }
    RdKafka::ErrorCode err() const override
    {
        return RdKafka::ERR_NO_ERROR;
    }
    RdKafka::Topic* topic() const override
    {
        return nullptr;
    }
    std::string topic_name() const override
    {
        return {};
    }
    void DeleteMessage(uint64_t*, uint64_t*, uint64_t*) override
    {
    }
    int32_t partition() const override
    {
        return 0;
    }
    const void* key_pointer() const override
    {
        return nullptr;
    }
    size_t key_len() const override
    {
        return 0;
    }
    int64_t offset() const override
    {
        return 0;
    }
    void* msg_opaque() const override
    {
        return nullptr;
    }
    int64_t latency() const override
    {
        return 0;
    }
    rd_kafka_message_s* c_ptr() override
    {
        return nullptr;
    }
    Status status() const override
    {
        return MSG_STATUS_PERSISTED;
    }
    RdKafka::Headers* headers() override
    {
        return nullptr;
    }
    RdKafka::Headers* headers(RdKafka::ErrorCode*) override
    {
        return nullptr;
    }
    int32_t broker_id() const override
    {
        return 0;
    }
    int32_t leader_epoch() const override
    {
        return 0;
    }
    RdKafka::Error* offset_store() override
    {
        return nullptr;
    }
};

TEST(UpsertKafkaSchemaTest, IgnoreValueErrorsPreservesKeysRowsAndTombstones)
{
    using testing::Return;
    auto plan = DESCRIPTION;
    plan["ignoreParseErrors"] = true;
    DynamicKafkaDeserializationSchema schema(plan);
    std::string key = R"({"pk_user_id":7})";
    std::string malformed = R"({"weight":)";
    std::string invalidField = R"({"weight":"bad","region":"west"})";
    std::string valid = R"({"weight":2.5,"region":"east"})";
    std::string jsonNull = "null";
    testing::NiceMock<KafkaMessage> good, broken, partial, literalNull, deleted;
    auto configure = [&](KafkaMessage& msg, std::string* payload, int64_t ts) {
        ON_CALL(msg, key()).WillByDefault(Return(&key));
        ON_CALL(msg, payload()).WillByDefault(Return(payload ? payload->data() : nullptr));
        ON_CALL(msg, len()).WillByDefault(Return(payload ? payload->size() : 0));
        ON_CALL(msg, timestamp())
            .WillByDefault(Return(RdKafka::MessageTimestamp{RdKafka::MessageTimestamp::MSG_TIMESTAMP_CREATE_TIME, ts}));
    };
    configure(good, &valid, 100);
    configure(broken, &malformed, 200);
    configure(partial, &invalidField, 300);
    configure(literalNull, &jsonNull, 400);
    configure(deleted, nullptr, 500);
    TestCollector collector{};
    schema.deserialize(std::vector<RdKafka::Message*>{&broken, &literalNull}, &collector);
    ASSERT_EQ(collector.collectedData, nullptr);
    schema.deserialize(std::vector<RdKafka::Message*>{&good, &broken, &partial, &literalNull, &deleted}, &collector);
    std::unique_ptr<VectorBatch> batch(collector.collectedData);
    ASSERT_NE(batch, nullptr);
    ASSERT_EQ(batch->GetRowCount(), 3);
    for (int i = 0; i < 3; ++i) {
        EXPECT_EQ(batch->GetValueAt<int64_t>(1, i), 7);
        EXPECT_EQ(batch->getTimestamp(i), 100 + 200 * i);
        EXPECT_EQ(batch->getRowKind(i), i == 2 ? RowKind::DELETE : RowKind::INSERT);
    }
    EXPECT_DOUBLE_EQ(batch->GetValueAt<double>(3, 0), 2.5);
    EXPECT_TRUE(batch->Get(3)->IsNull(1));
    EXPECT_FALSE(batch->Get(0)->IsNull(1));
    EXPECT_TRUE(batch->Get(0)->IsNull(2));
    TestCollector strictOutput{};
    DynamicKafkaDeserializationSchema strict(DESCRIPTION);
    EXPECT_THROW(strict.deserialize(&broken, &strictOutput), nlohmann::json::exception);
    EXPECT_THROW(strict.deserialize(&partial, &strictOutput), nlohmann::json::exception);
    key = R"({"pk_user_id":"bad"})";
    EXPECT_THROW(schema.deserialize(&good, &strictOutput), nlohmann::json::exception);
    EXPECT_THROW(schema.deserialize(&broken, &strictOutput), nlohmann::json::exception);
}

TEST(UpsertKafkaSchemaTest, ChangeLogNormalize003MatchesFlinkJsonRows)
{
    using testing::Return;
    const json plan = {
        {"outputNames", {"c_int_a", "c_bigint_a", "c_bigint_b", "c_int_b"}},
        {"outputTypes", {"INTEGER NOT NULL", "BIGINT", "BIGINT", "INTEGER"}},
        {"keyProjection", {0}},
        {"keyFieldNames", {"c_int_a"}},
        {"valueProjection", {1, 2, 3}},
        {"valueFieldNames", {"c_bigint_a", "c_bigint_b", "c_int_b"}},
        {"ignoreParseErrors", true},
    };
    DynamicKafkaDeserializationSchema schema(plan);
    std::string key = R"({"c_int_a":7})";
    std::string values[] = {
        R"({"c_bigint_a":120,"c_int_b":11})", R"({"c_bigint_a":)", R"({"c_bigint_a":"bad","c_int_b":22})", "null"};
    testing::NiceMock<KafkaMessage> messages[5];
    std::vector<RdKafka::Message*> records;
    for (size_t i = 0; i < 5; ++i) {
        ON_CALL(messages[i], key()).WillByDefault(Return(&key));
        if (i < 4) {
            ON_CALL(messages[i], payload()).WillByDefault(Return(values[i].data()));
            ON_CALL(messages[i], len()).WillByDefault(Return(values[i].size()));
        }
        records.push_back(&messages[i]);
    }
    TestCollector collector{};
    schema.deserialize(records, &collector);
    std::unique_ptr<VectorBatch> batch(collector.collectedData);
    ASSERT_NE(batch, nullptr);
    ASSERT_EQ(batch->GetRowCount(), 3);
    for (int row = 0; row < 3; ++row) {
        EXPECT_EQ(batch->getRowKind(row), row == 2 ? RowKind::DELETE : RowKind::INSERT);
        EXPECT_EQ(batch->GetValueAt<int32_t>(0, row), 7);
        EXPECT_EQ(batch->Get(1)->IsNull(row), row != 0);
        EXPECT_TRUE(batch->Get(2)->IsNull(row));
        EXPECT_EQ(batch->Get(3)->IsNull(row), row == 2);
    }
    EXPECT_EQ(batch->GetValueAt<int64_t>(1, 0), 120);
    EXPECT_EQ(batch->GetValueAt<int32_t>(3, 0), 11);
    EXPECT_EQ(batch->GetValueAt<int32_t>(3, 1), 22);
}

TEST(UpsertKafkaSchemaTest, IgnoreValueErrorsOnlyAppliesToValueWithOverlappingKey)
{
    using testing::Return;
    auto plan = DESCRIPTION;
    plan["ignoreParseErrors"] = true;
    plan["valueProjection"] = {1, 0};
    plan["valueFieldNames"] = {"id", "region"};
    DynamicKafkaDeserializationSchema schema(plan);
    std::string key = R"({"pk_user_id":7})";
    std::string value = R"({"id":"bad","region":"west"})";
    testing::NiceMock<KafkaMessage> msg;
    ON_CALL(msg, key()).WillByDefault(Return(&key));
    ON_CALL(msg, payload()).WillByDefault(Return(value.data()));
    ON_CALL(msg, len()).WillByDefault(Return(value.size()));
    TestCollector collector{};
    schema.deserialize(&msg, &collector);
    std::unique_ptr<VectorBatch> batch(collector.collectedData);
    ASSERT_NE(batch, nullptr);
    EXPECT_TRUE(batch->Get(1)->IsNull(0));
    EXPECT_FALSE(batch->Get(0)->IsNull(0));
    key = R"({"pk_user_id":"bad"})";
    EXPECT_THROW(schema.deserialize(&msg, &collector), nlohmann::json::exception);
}

TEST(UpsertKafkaSchemaTest, SerializesProjectedKeyValueAndTombstones)
{
    DynamicKafkaRecordSerializationSchema schema(DESCRIPTION);
    std::unique_ptr<VectorBatch> batch(
        VectorBatch::CreateVectorBatch(1, {OMNI_VARCHAR, OMNI_LONG, OMNI_TIMESTAMP_WITHOUT_TIME_ZONE, OMNI_DOUBLE}));
    batch->Get(0)->SetNull(0);
    batch->SetValueAt<int64_t>(1, 0, USER_ID);
    batch->SetValueAt<int64_t>(2, 0, -877);
    batch->SetValueAt<double>(3, 0, 1e7);

    const json expectedKey = {{"pk_user_id", USER_ID}};
    const json expectedValue = {{"weight", 1e7}, {"region", nullptr}, {"updated_at", "1969-12-31 23:59:59.123"}};
    for (auto kind : {RowKind::INSERT, RowKind::UPDATE_AFTER}) {
        batch->setRowKind(0, kind);
        auto record = schema.serializeUpsert(batch.get(), 0);
        EXPECT_EQ(json::parse(record.key), expectedKey);
        ASSERT_TRUE(record.value.has_value());
        EXPECT_EQ(json::parse(*record.value), expectedValue);
    }
    for (auto kind : {RowKind::UPDATE_BEFORE, RowKind::DELETE}) {
        batch->setRowKind(0, kind);
        auto record = schema.serializeUpsert(batch.get(), 0);
        EXPECT_EQ(json::parse(record.key), expectedKey);
        EXPECT_FALSE(record.value.has_value());
    }
}

TEST(UpsertKafkaSchemaTest, DecodesMixedBatchWithTombstoneAndSkipsMissingKeys)
{
    using testing::Return;

    DynamicKafkaDeserializationSchema schema(DESCRIPTION);
    std::string key = R"({"pk_user_id":9007199254740993})";
    // The trailing bytes are outside the Kafka payload.
    std::string value = R"({"weight":1.0E7,"region":null,"updated_at":"1969-12-31 23:59:59.123"}trailing)";
    testing::NiceMock<KafkaMessage> insert;
    ON_CALL(insert, key()).WillByDefault(Return(&key));
    ON_CALL(insert, payload()).WillByDefault(Return(value.data()));
    ON_CALL(insert, len()).WillByDefault(Return(value.find("trailing")));
    ON_CALL(insert, timestamp())
        .WillByDefault(Return(RdKafka::MessageTimestamp{RdKafka::MessageTimestamp::MSG_TIMESTAMP_CREATE_TIME, 100}));

    testing::NiceMock<KafkaMessage> tombstone;
    ON_CALL(tombstone, key()).WillByDefault(Return(&key));
    ON_CALL(tombstone, timestamp())
        .WillByDefault(Return(RdKafka::MessageTimestamp{RdKafka::MessageTimestamp::MSG_TIMESTAMP_CREATE_TIME, 200}));

    testing::NiceMock<KafkaMessage> unkeyed;
    TestCollector collector{};
    schema.deserialize(&unkeyed, &collector);
    ASSERT_EQ(collector.collectedData, nullptr);
    schema.deserialize(std::vector<RdKafka::Message*>{&insert, &unkeyed, &tombstone}, &collector);
    std::unique_ptr<VectorBatch> batch(collector.collectedData);
    ASSERT_NE(batch, nullptr);
    ASSERT_EQ(batch->GetRowCount(), 2);
    EXPECT_EQ(batch->GetValueAt<int64_t>(1, 0), USER_ID);
    EXPECT_EQ(batch->GetValueAt<int64_t>(1, 1), USER_ID);
    EXPECT_TRUE(batch->Get(0)->IsNull(0));
    EXPECT_EQ(batch->GetValueAt<int64_t>(2, 0), -877);
    EXPECT_DOUBLE_EQ(batch->GetValueAt<double>(3, 0), 1e7);
    EXPECT_EQ(batch->getRowKind(0), RowKind::INSERT);
    EXPECT_EQ(batch->getTimestamp(0), 100);
    EXPECT_EQ(batch->getRowKind(1), RowKind::DELETE);
    EXPECT_EQ(batch->getTimestamp(1), 200);
    EXPECT_TRUE(batch->Get(0)->IsNull(1));
    EXPECT_TRUE(batch->Get(2)->IsNull(1));
    EXPECT_TRUE(batch->Get(3)->IsNull(1));
}
} // namespace

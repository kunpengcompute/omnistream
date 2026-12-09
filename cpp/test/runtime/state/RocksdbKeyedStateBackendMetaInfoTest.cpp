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

#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "core/typeutils/SerializerJsonInfo.h"
#include "runtime/state/RegisteredKeyValueStateBackendMetaInfo.h"
#include "runtime/state/RocksDbKvStateInfo.h"
#include "runtime/state/RocksdbKeyedStateBackend.h"
#include "runtime/state/VoidNamespaceSerializer.h"
#include "runtime/state/metainfo/StateMetaInfoSnapshot.h"
#include "table/typeutils/RowDataIntPairSerializer.h"

namespace {

constexpr const char* kStateName = "data-state-with-update";

// Minimal MAP descriptor: registerKvStateInfoEntry only reads the descriptor type.
class FakeMapStateDescriptor : public StateDescriptor {
public:
    FakeMapStateDescriptor() : StateDescriptor(kStateName, static_cast<TypeSerializer*>(nullptr))
    {
    }
    Type getType() override
    {
        return Type::MAP;
    }
    BackendDataType getKeyDataId() override
    {
        return BackendDataType::ROW_BK;
    }
    BackendDataType getValueDataId() override
    {
        return BackendDataType::ROW_INT_PAIR_BK;
    }
    BackendDataType getBackendId() override
    {
        return BackendDataType::ROW_INT_PAIR_BK;
    }
};

// Simulates the entry produced by RocksDB restore: the value serializer is rebuilt from
// checkpoint metadata without field-type information (metaRowSerializer_ == nullptr).
std::shared_ptr<RocksDbKvStateInfo> makeRestoredEntry(const std::string& stateName, TypeSerializer* valueSerializer)
{
    std::unordered_map<std::string, TypeSerializer*> serializers;
    serializers.emplace(StateMetaInfoSnapshot::NAMESPACE_SERIALIZER_KEY, VoidNamespaceSerializer::INSTANCE);
    serializers.emplace(StateMetaInfoSnapshot::VALUE_SERIALIZER_KEY, valueSerializer);
    StateMetaInfoSnapshot snapshot(
        stateName,
        StateMetaInfoSnapshot::BackendStateType::KEY_VALUE,
        std::unordered_map<std::string, std::string>{},
        std::unordered_map<std::string, std::shared_ptr<TypeSerializerSnapshot>>{},
        serializers);
    auto metaInfo = std::make_shared<RegisteredKeyValueStateBackendMetaInfo>(snapshot);
    return std::make_shared<RocksDbKvStateInfo>(nullptr, metaInfo);
}

std::string valueSerializerJson(const std::shared_ptr<RocksDbKvStateInfo>& entry)
{
    auto snapshot = entry->metaInfo_->snapshot();
    nlohmann::json all = nlohmann::json::parse(snapshot->getSerializerJson());
    return all.at(SerializerJsonInfo::STATE_SERIALIZER_KEY).get<std::string>();
}

void expectFlinkTupleMetadata(const std::string& serializedValueSerializer)
{
    nlohmann::json value = nlohmann::json::parse(serializedValueSerializer);
    ASSERT_TRUE(value.contains("type"));
    EXPECT_EQ(value.at("type").get<int>(), static_cast<int>(SerializerType::TUPLE));
    ASSERT_TRUE(value.contains("fieldSerializers"));
    ASSERT_EQ(value.at("fieldSerializers").size(), 2U);

    auto rowField = nlohmann::json::parse(value.at("fieldSerializers").at(0).get<std::string>());
    EXPECT_EQ(rowField.at("type").get<int>(), static_cast<int>(SerializerType::ROW));
    auto rankField = nlohmann::json::parse(value.at("fieldSerializers").at(1).get<std::string>());
    EXPECT_EQ(rankField.at("type").get<int>(), static_cast<int>(SerializerType::INT));
}

} // namespace

// Regression: restoring RocksDB wrote a metadata-less value serializer into
// kvStateInformation_. Re-registering the state on open() must replace that meta info
// with the current (type-carrying) serializer, otherwise the next checkpoint/savepoint
// throws when it materializes the serializer JSON.
TEST(RocksdbKeyedStateBackendMetaInfoTest, RestoredMetadataLessValueSerializerIsRefreshedOnRegister)
{
    std::unordered_map<std::string, std::shared_ptr<RocksDbKvStateInfo>> kvStateInformation;
    auto* restoredValueSerializer = new RowDataIntPairSerializer(3);
    kvStateInformation.emplace(kStateName, makeRestoredEntry(kStateName, restoredValueSerializer));

    // Before open(): materializing metadata fails, which is the reported P0.
    EXPECT_THROW(kvStateInformation[kStateName]->metaInfo_->snapshot()->getSerializerJson(), std::exception);

    FakeMapStateDescriptor descriptor;
    auto* typedValueSerializer =
        new RowDataIntPairSerializer(3, std::vector<std::string>{"VARCHAR(2147483647)", "BIGINT", "INT"});
    RocksdbKeyedStateBackend<int64_t>::registerKvStateInfoEntry(
        &kvStateInformation, &descriptor, kStateName, VoidNamespaceSerializer::INSTANCE, typedValueSerializer);

    // After open(): a subsequent snapshot can materialize Flink-compatible metadata.
    auto refreshed = kvStateInformation[kStateName];
    ASSERT_NE(refreshed, nullptr);
    expectFlinkTupleMetadata(valueSerializerJson(refreshed));

    kvStateInformation.clear();
    delete restoredValueSerializer;
    delete typedValueSerializer;
}

// The "stateName + vb" side table follows the same refresh path.
TEST(RocksdbKeyedStateBackendMetaInfoTest, RestoredVbEntryIsRefreshedOnRegister)
{
    std::unordered_map<std::string, std::shared_ptr<RocksDbKvStateInfo>> kvStateInformation;
    const std::string vbName = std::string(kStateName) + "vb";
    auto* restoredValueSerializer = new RowDataIntPairSerializer(3);
    kvStateInformation.emplace(vbName, makeRestoredEntry(vbName, restoredValueSerializer));

    EXPECT_THROW(kvStateInformation[vbName]->metaInfo_->snapshot()->getSerializerJson(), std::exception);

    FakeMapStateDescriptor descriptor;
    auto* typedValueSerializer =
        new RowDataIntPairSerializer(3, std::vector<std::string>{"VARCHAR(2147483647)", "BIGINT", "INT"});
    RocksdbKeyedStateBackend<int64_t>::registerKvStateInfoEntry(
        &kvStateInformation, &descriptor, vbName, VoidNamespaceSerializer::INSTANCE, typedValueSerializer);

    auto refreshed = kvStateInformation[vbName];
    ASSERT_NE(refreshed, nullptr);
    expectFlinkTupleMetadata(valueSerializerJson(refreshed));

    kvStateInformation.clear();
    delete restoredValueSerializer;
    delete typedValueSerializer;
}

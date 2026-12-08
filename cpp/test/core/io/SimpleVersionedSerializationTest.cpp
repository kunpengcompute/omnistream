/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * omnistream is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan
 * PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *         http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY
 * KIND, EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 */

#include <gtest/gtest.h>
#include <limits>
#include <memory>
#include "core/io/SimpleVersionedSerialization.h"

namespace {
struct TrackedSerializedValue {
    static inline int live = 0;
    int value;

    explicit TrackedSerializedValue(int value) : value(value)
    {
        ++live;
    }

    TrackedSerializedValue(const TrackedSerializedValue& other) : value(other.value)
    {
        ++live;
    }

    TrackedSerializedValue(TrackedSerializedValue&& other) noexcept : value(other.value)
    {
        ++live;
    }

    TrackedSerializedValue& operator=(const TrackedSerializedValue&) = default;
    TrackedSerializedValue& operator=(TrackedSerializedValue&&) noexcept = default;

    ~TrackedSerializedValue()
    {
        --live;
    }
};

class TrackedValueSerializer : public SimpleVersionedSerializer<TrackedSerializedValue> {
public:
    int calls = 0;
    int failOnCall = 0;
    bool returnNull = false;

    int getVersion() const override
    {
        return 1;
    }

    std::vector<uint8_t> serialize(const TrackedSerializedValue& value) override
    {
        return value.value == 0 ? std::vector<uint8_t>() : std::vector<uint8_t>{static_cast<uint8_t>(value.value)};
    }

    TrackedSerializedValue* deserialize(int version, std::vector<uint8_t>& bytes) override
    {
        ++calls;
        if (calls == failOnCall) {
            throw std::runtime_error("Injected deserialize failure");
        }
        if (returnNull) {
            return nullptr;
        }
        if (version != getVersion()) {
            throw std::runtime_error("Unsupported test serializer version");
        }
        return new TrackedSerializedValue(bytes.empty() ? 0 : bytes[0]);
    }
};

std::vector<uint8_t> EncodeInts(std::initializer_list<int> values)
{
    DataOutputSerializer out;
    for (int value : values) {
        out.writeInt(static_cast<uint32_t>(value));
    }
    return std::vector<uint8_t>(out.getData(), out.getData() + out.length());
}
} // namespace

TEST(SimpleVersionedSerializationTest, ObjectRoundTripsIncludingEmptyPayload)
{
    TrackedValueSerializer serializer;
    const int baseline = TrackedSerializedValue::live;
    for (int value : {0, 42}) {
        TrackedSerializedValue original(value);
        auto bytes = SimpleVersionedSerialization::writeVersionAndSerialize(serializer, original);
        std::unique_ptr<TrackedSerializedValue> fromVector(
            SimpleVersionedSerialization::readVersionAndDeSerialize(serializer, bytes));
        ASSERT_NE(fromVector, nullptr);
        EXPECT_EQ(fromVector->value, value);
        DataInputDeserializer input(bytes.data(), static_cast<int>(bytes.size()));
        std::unique_ptr<TrackedSerializedValue> fromInput(
            SimpleVersionedSerialization::readVersionAndDeSerialize(serializer, input));
        ASSERT_NE(fromInput, nullptr);
        EXPECT_EQ(fromInput->value, value);
        EXPECT_EQ(input.remaining(), 0);
    }
    EXPECT_EQ(TrackedSerializedValue::live, baseline);
}

TEST(SimpleVersionedSerializationTest, RejectsInvalidObjectLengthsBeforeCallingSerializer)
{
    TrackedValueSerializer serializer;
    for (int size : {-1, 1, std::numeric_limits<int>::max()}) {
        auto bytes = EncodeInts({1, size});
        EXPECT_THROW(SimpleVersionedSerialization::readVersionAndDeSerialize(serializer, bytes), std::runtime_error);
        DataInputDeserializer input(bytes.data(), static_cast<int>(bytes.size()));
        EXPECT_THROW(SimpleVersionedSerialization::readVersionAndDeSerialize(serializer, input), std::runtime_error);
    }
    auto trailing = EncodeInts({1, 0});
    trailing.push_back(42);
    EXPECT_THROW(SimpleVersionedSerialization::readVersionAndDeSerialize(serializer, trailing), std::runtime_error);
    auto shortHeader = std::vector<uint8_t>{0, 0, 0, 1};
    EXPECT_THROW(SimpleVersionedSerialization::readVersionAndDeSerialize(serializer, shortHeader), std::runtime_error);
    EXPECT_EQ(serializer.calls, 0);
}

TEST(SimpleVersionedSerializationTest, StreamObjectPreservesFollowingFields)
{
    TrackedValueSerializer serializer;
    auto bytes = EncodeInts({1, 0, 123});
    DataInputDeserializer input(bytes.data(), static_cast<int>(bytes.size()));
    std::unique_ptr<TrackedSerializedValue> value(
        SimpleVersionedSerialization::readVersionAndDeSerialize(serializer, input));
    ASSERT_NE(value, nullptr);
    EXPECT_EQ(value->value, 0);
    EXPECT_EQ(input.readInt(), 123);
}

TEST(SimpleVersionedSerializationTest, RejectsInvalidListCountsAndElementLengths)
{
    TrackedValueSerializer serializer;
    for (int count : {-1, 1, std::numeric_limits<int>::max()}) {
        auto bytes = EncodeInts({1, count});
        DataInputDeserializer input(bytes.data(), static_cast<int>(bytes.size()));
        EXPECT_THROW(
            SimpleVersionedSerialization::readVersionAndDeserializeList(serializer, input), std::runtime_error);
    }
    for (int size : {-1, 1, std::numeric_limits<int>::max()}) {
        auto bytes = EncodeInts({1, 1, size});
        DataInputDeserializer input(bytes.data(), static_cast<int>(bytes.size()));
        EXPECT_THROW(
            SimpleVersionedSerialization::readVersionAndDeserializeList(serializer, input), std::runtime_error);
    }
    EXPECT_EQ(serializer.calls, 0);
}

TEST(SimpleVersionedSerializationTest, ListsRoundTripAndReleaseTemporaryElements)
{
    const int baseline = TrackedSerializedValue::live;
    {
        TrackedValueSerializer serializer;
        std::vector<TrackedSerializedValue> original;
        original.emplace_back(0);
        original.emplace_back(42);
        DataOutputSerializer out;
        SimpleVersionedSerialization::writeVersionAndSerializeList(serializer, original, out);
        DataInputDeserializer input(out.getData(), out.length());
        std::unique_ptr<std::vector<TrackedSerializedValue>> result(
            SimpleVersionedSerialization::readVersionAndDeserializeList(serializer, input));
        ASSERT_EQ(result->size(), 2u);
        EXPECT_EQ((*result)[0].value, 0);
        EXPECT_EQ((*result)[1].value, 42);
        EXPECT_EQ(TrackedSerializedValue::live, baseline + 4);
        EXPECT_EQ(input.remaining(), 0);
        auto empty = EncodeInts({1, 0});
        DataInputDeserializer emptyInput(empty.data(), static_cast<int>(empty.size()));
        std::unique_ptr<std::vector<TrackedSerializedValue>> emptyResult(
            SimpleVersionedSerialization::readVersionAndDeserializeList(serializer, emptyInput));
        EXPECT_TRUE(emptyResult->empty());
    }
    EXPECT_EQ(TrackedSerializedValue::live, baseline);
}

TEST(SimpleVersionedSerializationTest, ListsCleanUpOnNullElementOrLaterFailure)
{
    const int baseline = TrackedSerializedValue::live;
    auto bytes = EncodeInts({1, 2, 0, 0});
    TrackedValueSerializer serializer;
    serializer.failOnCall = 2;
    DataInputDeserializer input(bytes.data(), static_cast<int>(bytes.size()));
    EXPECT_THROW(SimpleVersionedSerialization::readVersionAndDeserializeList(serializer, input), std::runtime_error);
    EXPECT_EQ(TrackedSerializedValue::live, baseline);
    serializer.returnNull = true;
    input.setPosition(0);
    EXPECT_THROW(SimpleVersionedSerialization::readVersionAndDeserializeList(serializer, input), std::runtime_error);
    EXPECT_EQ(TrackedSerializedValue::live, baseline);
}

TEST(SimpleVersionedSerializationTest, LengthChecksUsePhysicalBoundsWhenRemainingIsNotReported)
{
    class InputWithoutRemaining : public DataInputDeserializer {
    public:
        using DataInputDeserializer::DataInputDeserializer;

        int remaining() const override
        {
            return DataInputView::remaining();
        }
    };
    TrackedValueSerializer serializer;
    auto bytes = EncodeInts({1, 0});
    InputWithoutRemaining objectInput(bytes.data(), static_cast<int>(bytes.size()));
    std::unique_ptr<TrackedSerializedValue> value(
        SimpleVersionedSerialization::readVersionAndDeSerialize(serializer, objectInput));
    ASSERT_NE(value, nullptr);
    EXPECT_EQ(value->value, 0);
    bytes = EncodeInts({1, 1, 0});
    InputWithoutRemaining listInput(bytes.data(), static_cast<int>(bytes.size()));
    std::unique_ptr<std::vector<TrackedSerializedValue>> list(
        SimpleVersionedSerialization::readVersionAndDeserializeList(serializer, listInput));
    ASSERT_EQ(list->size(), 1u);
    EXPECT_EQ((*list)[0].value, 0);
    bytes = EncodeInts({1, std::numeric_limits<int>::max()});
    InputWithoutRemaining invalidInput(bytes.data(), static_cast<int>(bytes.size()));
    EXPECT_THROW(SimpleVersionedSerialization::readVersionAndDeSerialize(serializer, invalidInput), std::runtime_error);
}

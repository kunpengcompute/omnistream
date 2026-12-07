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
#include "core/memory/DataInputDeserializer.h"
#include <cstdint>
#include <cstring>
#include <limits>

using namespace std;

TEST(DataInputDeserializerTest, SetBuffer_InvalidBounds_StartNegative)
{
    DataInputDeserializer deserializer;
    uint8_t buffer[10];
    EXPECT_THROW(deserializer.setBuffer(buffer, 10, -1, 10), std::logic_error);
}

TEST(DataInputDeserializerTest, SetBuffer_InvalidBounds_LenNegative)
{
    DataInputDeserializer deserializer;
    uint8_t buffer[10];
    EXPECT_THROW(deserializer.setBuffer(buffer, 10, 0, -1), std::logic_error);
}

TEST(DataInputDeserializerTest, SetBuffer_InvalidBounds_OutOfRange)
{
    DataInputDeserializer deserializer;
    uint8_t buffer[10];
    EXPECT_THROW(deserializer.setBuffer(buffer, 10, 5, 6), std::logic_error);
}

TEST(DataInputDeserializerTest, SetBuffer_ValidBounds)
{
    DataInputDeserializer deserializer;
    uint8_t buffer[10];
    EXPECT_NO_THROW(deserializer.setBuffer(buffer, 10, 0, 5));
}

TEST(DataInputDeserializerTest, ReadByte_Valid)
{
    DataInputDeserializer deserializer;
    uint8_t buffer[1] = {0xA5};
    deserializer.setBuffer(buffer, 1, 0, 1);
    EXPECT_EQ(deserializer.readByte(), 0xA5);
}

TEST(DataInputDeserializerTest, ReadLong_OutOfBounds)
{
    DataInputDeserializer deserializer;
    uint8_t buffer[7];
    deserializer.setBuffer(buffer, 7, 0, 7);
    EXPECT_THROW(deserializer.readLong(), std::logic_error);
}

TEST(DataInputDeserializerTest, ReadLong_Valid)
{
    DataInputDeserializer deserializer;
    int64_t val = 123l;
    uint8_t* buffer = reinterpret_cast<uint8_t*>(&val);
    deserializer.setBuffer(buffer, 8, 0, 8);
    EXPECT_EQ(deserializer.readLong(), __builtin_bswap64(val));
}

TEST(DataInputDeserializerTest, ReadInt_OutOfBounds)
{
    DataInputDeserializer deserializer;
    uint8_t buffer[3];
    deserializer.setBuffer(buffer, 3, 0, 3);
    EXPECT_THROW(deserializer.readInt(), std::logic_error);
}

TEST(DataInputDeserializerTest, ReadInt_Valid)
{
    DataInputDeserializer deserializer;
    uint8_t buffer[4] = {0x12, 0x34, 0x56, 0x78};
    deserializer.setBuffer(buffer, 4, 0, 4);
    int expected = 0x12345678;
    EXPECT_EQ(deserializer.readInt(), expected);
}

TEST(DataInputDeserializerTest, ReadFully_OutOfBounds_StartNegative)
{
    DataInputDeserializer deserializer;
    uint8_t buffer[10];
    deserializer.setBuffer(buffer, 10, 0, 5);
    uint8_t b[6];
    EXPECT_THROW(deserializer.readFully(b, 5, -1, 6), std::logic_error);
}

TEST(DataInputDeserializerTest, ReadFully_OutOfBounds_LenNegative)
{
    DataInputDeserializer deserializer;
    uint8_t buffer[10];
    deserializer.setBuffer(buffer, 10, 0, 5);
    uint8_t b[5];
    EXPECT_THROW(deserializer.readFully(b, 5, 0, -5), std::logic_error);
}

TEST(DataInputDeserializerTest, ReadFully_OutOfBounds_ArrayIndexOutOfBounds)
{
    DataInputDeserializer deserializer;
    uint8_t buffer[10];
    deserializer.setBuffer(buffer, 10, 0, 5);
    uint8_t b[5];
    EXPECT_THROW(deserializer.readFully(b, 5, 6, 1), std::logic_error);
}

TEST(DataInputDeserializerTest, ReadFully_OutOfBounds_EOFException)
{
    DataInputDeserializer deserializer;
    uint8_t buffer[10];
    deserializer.setBuffer(buffer, 10, 0, 5);
    uint8_t b[5];
    EXPECT_THROW(deserializer.readFully(b, 5, 0, 6), std::logic_error);
}

TEST(DataInputDeserializerTest, ReadFully_Valid)
{
    DataInputDeserializer deserializer;
    uint8_t buffer[10] = {0x01, 0x02, 0x03, 0x04, 0x05};
    deserializer.setBuffer(buffer, 10, 0, 5);
    uint8_t b[5];
    deserializer.readFully(b, 5, 0, 5);
    EXPECT_EQ(memcmp(b, buffer, 5), 0);
}

TEST(DataInputDeserializerTest, ReadUnsignedByte_OutOfBounds)
{
    DataInputDeserializer deserializer;
    uint8_t buffer[0];
    deserializer.setBuffer(buffer, 0, 0, 0);
    EXPECT_THROW(deserializer.readUnsignedByte(), std::logic_error);
}

TEST(DataInputDeserializerTest, ReadUnsignedByte_Valid)
{
    DataInputDeserializer deserializer;
    uint8_t buffer[1] = {0xFF};
    deserializer.setBuffer(buffer, 1, 0, 1);
    EXPECT_EQ(deserializer.readUnsignedByte(), 0xFF);
}

TEST(DataInputDeserializerTest, RejectsReadAtEndWithoutAdvancing)
{
    uint8_t source[] = {42};
    DataInputDeserializer input(source, 1);
    EXPECT_EQ(input.readByte(), 42);
    EXPECT_THROW(input.readByte(), std::logic_error);
    EXPECT_EQ(input.getPosition(), 1u);
    DataInputDeserializer empty;
    EXPECT_THROW(empty.readByte(), std::logic_error);
}

TEST(DataInputDeserializerTest, RejectsInvalidStateBeforeNarrowingOrAdding)
{
    uint8_t source[] = {1, 2, 3, 4};
    EXPECT_THROW(DataInputDeserializer(source, -1), std::logic_error);
    EXPECT_THROW(DataInputDeserializer(source, 4, -1), std::logic_error);
    EXPECT_THROW(DataInputDeserializer(source, 4, 5), std::logic_error);
    EXPECT_THROW(DataInputDeserializer(nullptr, 1), std::logic_error);
    DataInputDeserializer input(source, 4);
    EXPECT_THROW(
        input.setBuffer(source, 4, std::numeric_limits<int>::max(), std::numeric_limits<int>::max()), std::logic_error);
    EXPECT_THROW(input.setPosition(std::numeric_limits<size_t>::max()), std::logic_error);
    EXPECT_EQ(input.getPosition(), 0u);
    EXPECT_EQ(input.readInt(), 0x01020304);
    EXPECT_NO_THROW(input.setPosition(4));
    EXPECT_THROW(input.readUnsignedShort(), std::logic_error);
}

TEST(DataInputDeserializerTest, ReadFullyChecksDestinationAndPreservesState)
{
    uint8_t source[] = {1, 2, 3, 4};
    uint8_t destination[] = {9, 9, 9, 9};
    DataInputDeserializer input(source, 4);
    EXPECT_THROW(input.readFully(destination, 4, -1, 1), std::logic_error);
    EXPECT_THROW(input.readFully(destination, 4, 3, 2), std::logic_error);
    EXPECT_THROW(input.readFully(destination, -1, 0, 1), std::logic_error);
    EXPECT_THROW(input.readFully(nullptr, 1, 0, 1), std::logic_error);
    EXPECT_EQ(input.getPosition(), 0u);
    EXPECT_EQ(destination[3], 9);
    input.readFully(destination, 4, 1, 3);
    EXPECT_EQ(destination[0], 9);
    EXPECT_EQ(destination[1], 1);
    EXPECT_EQ(destination[3], 3);
    EXPECT_THROW(input.readFully(destination, 4, 0, 2), std::logic_error);
    EXPECT_EQ(input.getPosition(), 3u);
    DataInputDeserializer empty;
    EXPECT_NO_THROW(empty.readFully(nullptr, 0, 0, 0));
}

TEST(DataInputDeserializerTest, UTFReturnsDecodedLengthWithoutTrailingZeros)
{
    uint8_t source[] = {0, 3, 'A', 0xC2, 0xA2};
    DataInputDeserializer input(source, sizeof(source));
    EXPECT_EQ(input.readUTF(), std::string("A\xA2", 2));
    uint8_t empty[] = {0, 0};
    input.setBuffer(empty, sizeof(empty), 0, sizeof(empty));
    EXPECT_EQ(input.readUTF(), "");
}

TEST(DataInputDeserializerTest, MalformedUTFReportsLargeByteOffsetSafely)
{
    std::vector<uint8_t> source(67, 'A');
    source[0] = 0;
    source[1] = 65;
    source.back() = 0x80;
    DataInputDeserializer input(source.data(), static_cast<int>(source.size()));
    try {
        input.readUTF();
        FAIL() << "Expected malformed UTF rejection";
    } catch (const std::logic_error& error) {
        EXPECT_NE(std::string(error.what()).find("64"), std::string::npos);
    }
}

TEST(DataInputDeserializerTest, PrimitiveReadsUsePhysicalBoundsWhenRemainingIsNotReported)
{
    class InputWithoutRemaining : public DataInputDeserializer {
    public:
        using DataInputDeserializer::DataInputDeserializer;

        int remaining() const override
        {
            return DataInputView::remaining();
        }
    };
    uint8_t source[] = {0, 0, 0, 1, 0, 2, 0, 0, 0, 0, 0, 0, 0, 3, 4};
    InputWithoutRemaining input(source, sizeof(source));
    EXPECT_EQ(input.remaining(), -1);
    EXPECT_EQ(input.readInt(), 1);
    EXPECT_EQ(input.readUnsignedShort(), 2);
    EXPECT_EQ(input.readLong(), 3);
    uint8_t last = 0;
    input.readFully(&last, 1, 0, 1);
    EXPECT_EQ(last, 4);
    EXPECT_EQ(input.Available(), 0);
    EXPECT_THROW(input.readInt(), std::logic_error);
    EXPECT_THROW(input.readUnsignedShort(), std::logic_error);
    EXPECT_THROW(input.readFully(&last, 1, 0, 1), std::logic_error);
}

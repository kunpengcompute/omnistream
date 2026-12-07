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

#include <array>
#include <cstdint>
#include <limits>

#include <gtest/gtest.h>

#include "core/memory/DataOutputSerializer.h"
#include "runtime/io/network/api/writer/RecordWriter.h"
#include "streaming/runtime/streamrecord/StreamElementSerializer.h"
#include "streaming/api/watermark/Watermark.h"

namespace {
class SingleByteRecord : public IOReadableWritable {
public:
    void write(DataOutputSerializer& out) override
    {
        out.writeByte(0xAB);
    }
    void read(DataInputView&) override
    {
    }
};
} // namespace

TEST(DataOutputSerializerTest, WritesBigEndianPrimitivesAtUnalignedOffsets)
{
    std::array<uint8_t, 23> buffer{};
    OutputBufferStatus outputStatus;
    outputStatus.outputBuffer_ = reinterpret_cast<uintptr_t>(buffer.data());
    outputStatus.capacity_ = static_cast<int32_t>(buffer.size());
    outputStatus.ownership = 0;
    DataOutputSerializer output;
    output.setBackendBuffer(&outputStatus);

    output.writeByte(0xAA);
    output.writeShort(0x0102);
    output.writeInt(0x03040506);
    output.writeLong(0x0708090A0B0C0D0E);
    output.writeRecordTimestamp(0x0F10111213141516);

    const std::array<uint8_t, 23> expected = {0xAA, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B,
                                              0x0C, 0x0D, 0x0E, 0x0F, 0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16};
    EXPECT_EQ(buffer, expected);
}

TEST(DataOutputSerializerTest, WritesFrameLengthAtUnalignedOffset)
{
    std::array<uint8_t, 5> buffer{};
    OutputBufferStatus outputStatus;
    outputStatus.outputBuffer_ = reinterpret_cast<uintptr_t>(buffer.data());
    outputStatus.capacity_ = static_cast<int32_t>(buffer.size());
    outputStatus.ownership = 0;
    DataOutputSerializer output;
    output.setBackendBuffer(&outputStatus);

    output.writeByte(0xFF);
    output.writeIntUnsafe(0x01020304, 1);

    const std::array<uint8_t, 5> expected = {0xFF, 0x01, 0x02, 0x03, 0x04};
    EXPECT_EQ(buffer, expected);
}

TEST(DataOutputSerializerTest, PreservesPreallocatedStorageAndGrowsWithContents)
{
    DataOutputSerializer output(8);
    uint8_t* original = output.getData();
    output.writeInt(0x01020304);
    EXPECT_EQ(output.getData(), original);
    output.writeInt(0x05060708);
    EXPECT_EQ(output.getData(), original);
    output.writeByte(9);
    const std::array<uint8_t, 9> expected = {1, 2, 3, 4, 5, 6, 7, 8, 9};
    EXPECT_EQ(output.length(), 9);
    EXPECT_EQ(memcmp(output.getData(), expected.data(), expected.size()), 0);
}

TEST(DataOutputSerializerTest, ValidatesSourceBeforeWriting)
{
    uint8_t source[] = {1, 2, 3, 4};
    DataOutputSerializer output(8);
    EXPECT_THROW(output.write(source, 4, -1, 1), std::out_of_range);
    EXPECT_THROW(output.write(source, 4, 3, 2), std::out_of_range);
    EXPECT_THROW(output.write(source, -1, 0, 1), std::out_of_range);
    EXPECT_THROW(output.write(source, 4, 0, -1), std::out_of_range);
    EXPECT_THROW(output.write(nullptr, 1, 0, 1), std::out_of_range);
    EXPECT_EQ(output.length(), 0);
    EXPECT_NO_THROW(output.write(nullptr, 0, 0, 0));
    output.write(source, 4, 1, 2);
    EXPECT_EQ(output.length(), 2);
    EXPECT_EQ(output.getData()[0], 2);
    EXPECT_EQ(output.getData()[1], 3);
}

TEST(DataOutputSerializerTest, RejectsInvalidCapacityAndOverflowWithoutAllocation)
{
    EXPECT_THROW(DataOutputSerializer(-1), std::invalid_argument);
    DataOutputSerializer output(8);
    uint8_t* original = output.getData();
    output.writeByte(42);
    EXPECT_THROW(output.expandDataBuffer(-1), std::length_error);
    EXPECT_THROW(output.expandDataBuffer(std::numeric_limits<int>::max()), std::length_error);
    EXPECT_EQ(output.getData(), original);
    EXPECT_EQ(output.length(), 1);
    EXPECT_EQ(output.getData()[0], 42);
    EXPECT_THROW(output.setPosition(-1), std::out_of_range);
    EXPECT_THROW(output.setPosition(9), std::out_of_range);
    output.setPositionUnsafe(std::numeric_limits<int>::max());
    EXPECT_THROW(output.writeByte(1), std::length_error);
    output.setPosition(1);
    output.writeByte(43);
    EXPECT_EQ(output.getData()[1], 43);
}

TEST(DataOutputSerializerTest, UTFRejectsExcessiveEncodedSizeAndAcceptsEmpty)
{
    DataOutputSerializer output;
    EXPECT_THROW(output.writeUTF(std::string(65536, 'a')), std::length_error);
    EXPECT_THROW(output.writeUTF(std::string(32768, '\0')), std::runtime_error);
    EXPECT_EQ(output.length(), 0);
    output.writeUTF("");
    EXPECT_EQ(output.length(), 2);
    EXPECT_EQ(output.getData()[0], 0);
    EXPECT_EQ(output.getData()[1], 0);
}

TEST(DataOutputSerializerTest, LocalChannelCanReserveHeaderWithEmptyBackendStatus)
{
    OutputBufferStatus status;
    DataOutputSerializer output;
    output.setBackendBuffer(&status);
    output.expandDataBuffer(4);
    output.setPosition(4);

    omnistream::datastream::StreamElementSerializer serializer(nullptr);
    Watermark watermark(123);
    serializer.serialize(&watermark, output);
    output.writeIntUnsafe(output.length() - 4, 0);

    EXPECT_EQ(output.length(), 13);
    EXPECT_EQ(status.outputBuffer_, reinterpret_cast<uintptr_t>(output.getData()));
    EXPECT_GE(status.capacity_, output.length());
    EXPECT_EQ(output.getData()[3], 9);
}

TEST(DataOutputSerializerTest, RecordWriterReservesHeaderAtBufferBoundary)
{
    SingleByteRecord record;
    for (int remaining = 0; remaining < 4; ++remaining) {
        DataOutputSerializer output(16);
        for (int i = 0; i < 16 - remaining; ++i) {
            output.writeByte(0);
        }
        const int start = output.length();
        ASSERT_NO_THROW(omnistream::datastream::RecordWriter::serializeRecord(output, &record, 7));
        EXPECT_EQ(output.length(), start + 9);
        EXPECT_EQ(output.getData()[start + 3], 1);
        EXPECT_EQ(output.getData()[start + 4], 0xAB);
        EXPECT_EQ(output.getData()[start + 8], 7);
    }
}

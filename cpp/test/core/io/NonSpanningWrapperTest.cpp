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
#include "runtime/io/network/api/serialization/NonSpanningWrapper.h"
#include "runtime/io/network/api/serialization/SpillingAdaptiveSpanningRecordDeserializer.h"
#include "runtime/plugable/SerializationDelegate.h"
#include "core/utils/utils.h"
#include <cstdint>
#include <cstring>
#include <vector>
#include <limits>

using namespace std;

class MockIOReadableWritable : public IOReadableWritable {
public:
    void write(DataOutputSerializer& out) override
    {
        // Mock implementation
    }

    void read(DataInputView& in) override
    {
        // Mock implementation
    }
};

TEST(NonSpanningWrapperTest, Constructor)
{
    omnistream::datastream::NonSpanningWrapper wrapper;
    EXPECT_EQ(wrapper.remaining(), 0);
    EXPECT_FALSE(wrapper.hasRemaining());
}

TEST(NonSpanningWrapperTest, InitializeFromMemoryBuffer)
{
    omnistream::datastream::NonSpanningWrapper wrapper;
    uint8_t buffer[10] = {0};
    wrapper.initializeFromMemoryBuffer(buffer, 10);
    EXPECT_EQ(wrapper.remaining(), 10);
    EXPECT_TRUE(wrapper.hasRemaining());
    EXPECT_EQ(wrapper.remaining(), 10);
}

TEST(NonSpanningWrapperTest, ReadByte_OutOfBounds)
{
    omnistream::datastream::NonSpanningWrapper wrapper;
    uint8_t buffer[0];
    wrapper.initializeFromMemoryBuffer(buffer, 0);
    EXPECT_THROW(wrapper.readByte(), std::logic_error);
}

TEST(NonSpanningWrapperTest, ReadByte_Valid)
{
    omnistream::datastream::NonSpanningWrapper wrapper;
    uint8_t buffer[1] = {0xA5};
    wrapper.initializeFromMemoryBuffer(buffer, 1);
    EXPECT_EQ(wrapper.readByte(), 0xA5);
}

TEST(NonSpanningWrapperTest, ReadInt_OutOfBounds)
{
    omnistream::datastream::NonSpanningWrapper wrapper;
    uint8_t buffer[3];
    wrapper.initializeFromMemoryBuffer(buffer, 3);
    EXPECT_THROW(wrapper.readInt(), std::logic_error);
}

TEST(NonSpanningWrapperTest, ReadInt_Valid)
{
    omnistream::datastream::NonSpanningWrapper wrapper;
    uint8_t buffer[4] = {0x12, 0x34, 0x56, 0x78};
    int expected = 0x12345678;
    wrapper.initializeFromMemoryBuffer(buffer, 4);
    EXPECT_EQ(wrapper.readInt(), expected);
}

TEST(NonSpanningWrapperTest, HasCompleteLength)
{
    omnistream::datastream::NonSpanningWrapper wrapper;
    uint8_t buffer[10];
    wrapper.initializeFromMemoryBuffer(buffer, 10);
    EXPECT_TRUE(wrapper.hasCompleteLength());
}

TEST(NonSpanningWrapperTest, CanReadRecord)
{
    omnistream::datastream::NonSpanningWrapper wrapper;
    uint8_t buffer[10];
    wrapper.initializeFromMemoryBuffer(buffer, 10);
    EXPECT_TRUE(wrapper.canReadRecord(5));
    EXPECT_TRUE(wrapper.canReadRecord(10));
    EXPECT_FALSE(wrapper.canReadRecord(11));
    EXPECT_FALSE(wrapper.canReadRecord(-1));
}

TEST(NonSpanningWrapperTest, TransferTo_Valid)
{
    omnistream::datastream::NonSpanningWrapper wrapper;
    uint8_t buffer[10] = {0};
    wrapper.initializeFromMemoryBuffer(buffer, 10);
    ByteBuffer dst(10);
    EXPECT_NO_THROW(wrapper.transferTo(dst));
    EXPECT_EQ(wrapper.remaining(), 0);
}

TEST(NonSpanningWrapperTest, TransferTo_BufferOverflow)
{
    omnistream::datastream::NonSpanningWrapper wrapper;
    uint8_t buffer[10] = {0};
    wrapper.initializeFromMemoryBuffer(buffer, 10);
    ByteBuffer dst(5);
    EXPECT_THROW(wrapper.transferTo(dst), std::logic_error);
}

TEST(NonSpanningWrapperTest, Clear)
{
    omnistream::datastream::NonSpanningWrapper wrapper;
    uint8_t buffer[10] = {0};
    wrapper.initializeFromMemoryBuffer(buffer, 10);
    wrapper.clear();
    EXPECT_EQ(wrapper.remaining(), 0);
    EXPECT_FALSE(wrapper.hasRemaining());
}

TEST(NonSpanningWrapperTest, CopyContentTo_Valid)
{
    omnistream::datastream::NonSpanningWrapper wrapper;
    uint8_t buffer[10] = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
    wrapper.initializeFromMemoryBuffer(buffer, 10);
    uint8_t dst[10] = {0};
    EXPECT_EQ(wrapper.copyContentTo(dst), 10);
    EXPECT_EQ(memcmp(dst, buffer, 10), 0);
}

TEST(NonSpanningWrapperTest, ReadUnsignedByte_Valid)
{
    omnistream::datastream::NonSpanningWrapper wrapper;
    uint8_t buffer[1] = {0xFF};
    wrapper.initializeFromMemoryBuffer(buffer, 1);
    EXPECT_EQ(wrapper.readUnsignedByte(), 0xFF);
}

TEST(NonSpanningWrapperTest, ReadLong_OutOfBounds)
{
    omnistream::datastream::NonSpanningWrapper wrapper;
    uint8_t buffer[7];
    wrapper.initializeFromMemoryBuffer(buffer, 7);
    EXPECT_THROW(wrapper.readLong(), std::logic_error);
}

TEST(NonSpanningWrapperTest, ReadLong_Valid)
{
    omnistream::datastream::NonSpanningWrapper wrapper;
    int64_t val = 123l;
    uint8_t* data = reinterpret_cast<uint8_t*>(&val);
    wrapper.initializeFromMemoryBuffer(data, 8);
    EXPECT_EQ(wrapper.readLong(), __builtin_bswap64(val));
}

TEST(NonSpanningWrapperTest, ReadFully_Valid)
{
    omnistream::datastream::NonSpanningWrapper wrapper;
    uint8_t buffer[10] = {0x01, 0x02, 0x03, 0x04, 0x05};
    wrapper.initializeFromMemoryBuffer(buffer, 10);
    uint8_t b[5];
    wrapper.readFully(b, 5, 0, 5);
    EXPECT_EQ(memcmp(b, buffer, 5), 0);
}

namespace {
class FixedBytesRecord : public IOReadableWritable {
public:
    explicit FixedBytesRecord(size_t expectedSize) : expectedSize_(expectedSize)
    {
    }

    void write(DataOutputSerializer&) override
    {
    }

    void read(DataInputView& in) override
    {
        bytes_.resize(expectedSize_);
        if (expectedSize_ > 0) {
            in.readFully(bytes_.data(), static_cast<int>(expectedSize_), 0, static_cast<int>(expectedSize_));
        }
    }

    const std::vector<uint8_t>& bytes() const
    {
        return bytes_;
    }

private:
    size_t expectedSize_;
    std::vector<uint8_t> bytes_;
};
} // namespace

TEST(NonSpanningWrapperTest, SpillingDeserializer_FullVsFragmentedAndMultiResize)
{
    constexpr int payloadSize = 3000;
    std::vector<uint8_t> framed(4 + payloadSize);
    framed[0] = 0x00;
    framed[1] = 0x00;
    framed[2] = static_cast<uint8_t>((payloadSize >> 8) & 0xFF);
    framed[3] = static_cast<uint8_t>(payloadSize & 0xFF);
    for (int i = 0; i < payloadSize; ++i) {
        framed[4 + i] = static_cast<uint8_t>((i * 31 + 7) & 0xFF);
    }

    omnistream::datastream::SpillingAdaptiveSpanningRecordDeserializer fullDeserializer;
    FixedBytesRecord fullRecord(payloadSize);
    fullDeserializer.setNextBuffer(framed.data(), static_cast<int>(framed.size()));
    auto& fullRes = fullDeserializer.getNextRecord(fullRecord);
    ASSERT_TRUE(fullRes.isFullRecord());

    omnistream::datastream::SpillingAdaptiveSpanningRecordDeserializer fragDeserializer;
    FixedBytesRecord fragRecord(payloadSize);
    const int chunks[] = {2, 2, 600, 1500, 900};
    int offset = 0;
    for (size_t i = 0; i < sizeof(chunks) / sizeof(chunks[0]); ++i) {
        fragDeserializer.setNextBuffer(framed.data() + offset, chunks[i]);
        offset += chunks[i];
        auto& res = fragDeserializer.getNextRecord(fragRecord);
        if (i + 1 < sizeof(chunks) / sizeof(chunks[0])) {
            EXPECT_FALSE(res.isFullRecord());
        } else {
            ASSERT_TRUE(res.isFullRecord());
        }
    }

    EXPECT_EQ(fullRecord.bytes(), fragRecord.bytes());
    EXPECT_EQ(memcmp(fragRecord.bytes().data(), framed.data() + 4, payloadSize), 0);
}

TEST(NonSpanningWrapperTest, SpillingDeserializer_RejectsNegativeRecordLength)
{
    FixedBytesRecord target(0);
    const uint8_t negSingleBuf[] = {0xFF, 0xFF, 0xFF, 0xFF, 0x01, 0x02};
    omnistream::datastream::SpillingAdaptiveSpanningRecordDeserializer nonSpanningDeserializer;
    nonSpanningDeserializer.setNextBuffer(negSingleBuf, sizeof(negSingleBuf));
    EXPECT_THROW(nonSpanningDeserializer.getNextRecord(target), std::invalid_argument);

    omnistream::datastream::SpillingAdaptiveSpanningRecordDeserializer spanningDeserializer;
    spanningDeserializer.setNextBuffer(negSingleBuf, 2);
    EXPECT_FALSE(spanningDeserializer.getNextRecord(target).isFullRecord());
    EXPECT_THROW(spanningDeserializer.setNextBuffer(negSingleBuf + 2, 4), std::invalid_argument);
}

TEST(NonSpanningWrapperTest, RejectsExhaustedUnsignedByteAndInvalidPosition)
{
    omnistream::datastream::NonSpanningWrapper input;
    uint8_t source[] = {0xFF};
    input.initializeFromMemoryBuffer(source, 1);
    EXPECT_EQ(input.readUnsignedByte(), 255);
    EXPECT_THROW(input.readUnsignedByte(), std::logic_error);
    EXPECT_THROW(input.setPosition(std::numeric_limits<size_t>::max()), std::logic_error);
    EXPECT_EQ(input.getPosition(), 1u);
    EXPECT_THROW(input.initializeFromMemoryBuffer(source, -1), std::logic_error);
    EXPECT_THROW(input.InitializeFromMemoryBuffer(source, 2, 1), std::logic_error);
}

TEST(NonSpanningWrapperTest, ReadFullyValidatesBothBuffersBeforeCopying)
{
    omnistream::datastream::NonSpanningWrapper input;
    uint8_t source[] = {1, 2, 3, 4};
    uint8_t destination[] = {9, 9, 9, 9};
    input.initializeFromMemoryBuffer(source, 4);
    EXPECT_THROW(input.readFully(destination, 4, -1, 1), std::logic_error);
    EXPECT_THROW(input.readFully(destination, 4, 3, 2), std::logic_error);
    EXPECT_THROW(input.readFully(destination, 4, 0, -1), std::logic_error);
    EXPECT_THROW(input.readFully(nullptr, 4, 0, 1), std::logic_error);
    EXPECT_EQ(input.getPosition(), 0u);
    EXPECT_EQ(destination[3], 9);
    input.readFully(destination, 4, 1, 3);
    EXPECT_EQ(destination[0], 9);
    EXPECT_EQ(destination[1], 1);
    EXPECT_EQ(destination[3], 3);
    EXPECT_THROW(input.readFully(destination, 4, 0, 2), std::logic_error);
    EXPECT_EQ(input.getPosition(), 3u);
    input.clear();
    EXPECT_NO_THROW(input.readFully(nullptr, 0, 0, 0));
}

TEST(NonSpanningWrapperTest, ReadsBothBytesOfBigEndianUnsignedShort)
{
    omnistream::datastream::NonSpanningWrapper input;
    uint8_t source[] = {0, 1, 1, 2, 0xFF, 0xFF, 0};
    input.initializeFromMemoryBuffer(source, sizeof(source));
    EXPECT_EQ(input.readUnsignedShort(), 1);
    EXPECT_EQ(input.readUnsignedShort(), 258);
    EXPECT_EQ(input.readUnsignedShort(), 65535);
    EXPECT_THROW(input.readUnsignedShort(), std::logic_error);
    EXPECT_EQ(input.getPosition(), 6u);
}

TEST(NonSpanningWrapperTest, UTFHandlesEmptyAsciiMultibyteAndTruncatedPayload)
{
    omnistream::datastream::NonSpanningWrapper input;
    uint8_t source[] = {0, 0, 0, 2, 'O', 'K', 0, 3, 'A', 0xC2, 0xA2};
    input.initializeFromMemoryBuffer(source, sizeof(source));
    EXPECT_EQ(input.readUTF(), "");
    EXPECT_EQ(input.readUTF(), "OK");
    EXPECT_EQ(input.readUTF(), std::string("A\xA2", 2));
    uint8_t truncated[] = {0, 2, 'A'};
    input.initializeFromMemoryBuffer(truncated, sizeof(truncated));
    EXPECT_THROW(input.readUTF(), std::logic_error);
    EXPECT_EQ(input.getPosition(), 2u);
}

TEST(NonSpanningWrapperTest, HugeRecordHeaderDoesNotAllocateDeclaredPayload)
{
    // A four-byte INT_MAX header must remain partial rather than trying to allocate INT_MAX bytes.
    const uint8_t header[] = {0x7F, 0xFF, 0xFF, 0xFF};
    FixedBytesRecord target(0);
    omnistream::datastream::SpillingAdaptiveSpanningRecordDeserializer fullHeader;
    fullHeader.setNextBuffer(header, 4);
    EXPECT_FALSE(fullHeader.getNextRecord(target).isFullRecord());
    fullHeader.clear();
    omnistream::datastream::SpillingAdaptiveSpanningRecordDeserializer splitHeader;
    splitHeader.setNextBuffer(header, 2);
    EXPECT_FALSE(splitHeader.getNextRecord(target).isFullRecord());
    splitHeader.setNextBuffer(header + 2, 2);
    EXPECT_FALSE(splitHeader.getNextRecord(target).isFullRecord());
    splitHeader.clear();
}

TEST(NonSpanningWrapperTest, MalformedUTFReportsLargeByteOffsetSafely)
{
    std::vector<uint8_t> source(67, 'A');
    source[0] = 0;
    source[1] = 65;
    source.back() = 0x80;
    omnistream::datastream::NonSpanningWrapper input;
    input.initializeFromMemoryBuffer(source.data(), static_cast<int>(source.size()));
    try {
        input.readUTF();
        FAIL() << "Expected malformed UTF rejection";
    } catch (const std::logic_error& error) {
        EXPECT_NE(std::string(error.what()).find("64"), std::string::npos);
    }
}

TEST(NonSpanningWrapperTest, ZeroLengthRecordsWorkWithFullAndSplitHeaders)
{
    const uint8_t header[] = {0, 0, 0, 0};
    FixedBytesRecord target(0);
    omnistream::datastream::SpillingAdaptiveSpanningRecordDeserializer fullHeader;
    fullHeader.setNextBuffer(header, 4);
    EXPECT_TRUE(fullHeader.getNextRecord(target).isFullRecord());
    omnistream::datastream::SpillingAdaptiveSpanningRecordDeserializer splitHeader;
    splitHeader.setNextBuffer(header, 2);
    EXPECT_FALSE(splitHeader.getNextRecord(target).isFullRecord());
    splitHeader.setNextBuffer(header + 2, 2);
    EXPECT_TRUE(splitHeader.getNextRecord(target).isFullRecord());
}

TEST(NonSpanningWrapperTest, SpanningChunkRejectsInvalidInput)
{
    omnistream::datastream::SpanningWrapper wrapper;
    uint8_t source[] = {1};
    EXPECT_THROW(wrapper.addNextChunkFromMemoryBuffer(source, -1), std::invalid_argument);
    EXPECT_THROW(wrapper.addNextChunkFromMemoryBuffer(nullptr, 1), std::invalid_argument);
    EXPECT_NO_THROW(wrapper.addNextChunkFromMemoryBuffer(nullptr, 0));
}

TEST(NonSpanningWrapperTest, ExportedUnconsumedBuffersCanResumeDeserialization)
{
    const uint8_t framed[] = {0, 0, 0, 3, 11, 12, 13, 0, 0, 0, 1, 99};
    // Partial length header, partial body, and complete body with the next record as leftover.
    for (int cut : {2, 5, 12}) {
        omnistream::datastream::SpanningWrapper spanning;
        if (cut == 2) {
            spanning.lengthBuffer_->putBytes(framed, cut);
        } else {
            omnistream::datastream::NonSpanningWrapper partial;
            partial.initializeFromMemoryBuffer(framed + 4, 1);
            spanning.transferFrom(partial, 3);
            if (cut > 5) {
                spanning.addNextChunkFromMemoryBuffer(framed + 5, cut - 5);
            }
        }
        auto* exported = spanning.GetUnconsumedSegment();
        ASSERT_NE(exported, nullptr);
        auto* segment = static_cast<MemorySegment*>(exported->GetSegment());
        std::vector<uint8_t> saved(segment->getData(), segment->getData() + exported->GetSize());
        exported->RecycleBuffer();
        ASSERT_EQ(saved.size(), static_cast<size_t>(cut));
        EXPECT_EQ(memcmp(saved.data(), framed, cut), 0);
        omnistream::datastream::SpillingAdaptiveSpanningRecordDeserializer restored;
        FixedBytesRecord first(3);
        restored.setNextBuffer(saved.data(), static_cast<int>(saved.size()));
        if (cut < 7) {
            EXPECT_FALSE(restored.getNextRecord(first).isFullRecord());
            restored.setNextBuffer(framed + cut, sizeof(framed) - cut);
        }
        ASSERT_TRUE(restored.getNextRecord(first).isFullRecord());
        EXPECT_EQ(first.bytes(), (std::vector<uint8_t>{11, 12, 13}));
        FixedBytesRecord second(1);
        ASSERT_TRUE(restored.getNextRecord(second).isFullRecord());
        EXPECT_EQ(second.bytes(), (std::vector<uint8_t>{99}));
    }
}

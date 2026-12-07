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

#ifndef FLINK_TNEL_SPANNINGWRAPPER_H
#define FLINK_TNEL_SPANNINGWRAPPER_H

#include <algorithm>
#include <limits>
#include <stdexcept>
#include <vector>
#include <memory>
#include "core/utils/ByteBuffer.h"
#include "core/memory/DataInputDeserializer.h"
#include "NonSpanningWrapper.h"
#include "core/utils/utils.h"
#include "core/include/common.h"

namespace omnistream::datastream {
class SpanningWrapper {
public:
    ByteBuffer* lengthBuffer_;

    SpanningWrapper();
    ~SpanningWrapper();
    inline bool hasFullRecord() const;
    inline size_t getNumGatheredBytes() const;
    inline void clear();

    inline DataInputView& getInputView();

    inline void transferLeftOverTo(NonSpanningWrapper& nonSpanningWrapper);
    inline void transferFrom(NonSpanningWrapper& partial, int nextRecordLength);
    inline void addNextChunkFromMemoryBuffer(const uint8_t* buffer, int numBytes);

    Buffer* GetUnconsumedSegment()
    {
        LOG("SpanningWrapper GetUnconsumedSegment position: " << lengthBuffer_->position());
        if (lengthBuffer_->position() > 0) {
            auto memorySegment = std::make_unique<MemorySegment>(lengthBuffer_->position());
            memorySegment->put(0, lengthBuffer_->getValue(), 0, lengthBuffer_->position());
            ::datastream::NetworkBuffer* networkBuffer = new ::datastream::NetworkBuffer(
                memorySegment.get(),
                lengthBuffer_->position(),
                0,
                std::make_shared<OriginalNetworkBufferRecycler>(),
                ObjectBufferDataType::DATA_BUFFER,
                true);
            memorySegment.release();
            return networkBuffer;
        } else if (recordLength_ == -1) {
            return nullptr;
        } else {
            return CopyDataBuffer();
        }
    }

    ::datastream::NetworkBuffer* CopyDataBuffer()
    {
        if (recordLength_ < 0 || accumulatedRecordBytes_ < 0 || accumulatedRecordBytes_ > recordLength_ ||
            static_cast<size_t>(accumulatedRecordBytes_) > buffer_.size() || leftOverStart_ < 0 ||
            leftOverLimit_ < leftOverStart_ || (leftOverLimit_ > 0 && leftOverData_ == nullptr)) {
            throw std::out_of_range("Invalid unconsumed record bounds");
        }
        int leftOverSize = leftOverLimit_ - leftOverStart_;
        const size_t totalSize = static_cast<size_t>(LENGTH_BYTES) + static_cast<size_t>(accumulatedRecordBytes_) +
                                 static_cast<size_t>(leftOverSize);
        if (totalSize > static_cast<size_t>(std::numeric_limits<int>::max())) {
            throw std::length_error("Unconsumed record exceeds supported buffer capacity");
        }
        const int unconsumedSize = static_cast<int>(totalSize);
        auto serializer = std::make_shared<DataOutputSerializer>(unconsumedSize);
        serializer->writeInt(recordLength_);
        serializer->write(buffer_.data(), accumulatedRecordBytes_, 0, accumulatedRecordBytes_);
        if (leftOverData_ != nullptr) {
            serializer->write(const_cast<uint8_t*>(leftOverData_), leftOverLimit_, leftOverStart_, leftOverSize);
        }
        auto memorySegment = std::make_unique<MemorySegment>(unconsumedSize);
        memorySegment->put(0, serializer->getData(), 0, unconsumedSize);
        ::datastream::NetworkBuffer* networkBuffer = new ::datastream::NetworkBuffer(
            memorySegment.get(),
            unconsumedSize,
            0,
            std::make_shared<OriginalNetworkBufferRecycler>(),
            ObjectBufferDataType::DATA_BUFFER,
            true);
        memorySegment.release();
        return networkBuffer;
    }

private:
    static constexpr size_t MAX_RECORD_LENGTH = static_cast<size_t>(std::numeric_limits<int>::max());

    std::vector<uint8_t> buffer_; // internal buff to stick data, has the ownership

    int recordLength_;
    int accumulatedRecordBytes_;

    DataInputDeserializer* serializationReadBuffer_;

    const uint8_t* leftOverData_; // ref to input buffer_ (flink MemSegment), no ownership
    int leftOverStart_;
    int leftOverLimit_;

    inline bool isReadingLength() const;
    inline void updateLength(int length);
    inline int readLength(const uint8_t* buffer, int remaining);
    inline void ensureBufferCapacity(size_t minLength);
    inline void copyIntoBuffer(const uint8_t* buffer, int offset, int length);
};

inline bool SpanningWrapper::hasFullRecord() const
{
    bool result = recordLength_ >= 0 && accumulatedRecordBytes_ >= recordLength_;
    // LOG("hasFullRecord is " << result)
#ifdef DEBUG
    if (result) PRINT_HEX(const_cast<uint8_t*>(buffer_.data()), 0, recordLength_);
#endif
    return result;
}

inline DataInputView& SpanningWrapper::getInputView()
{
    return *serializationReadBuffer_;
}

inline void SpanningWrapper::transferLeftOverTo(NonSpanningWrapper& nonSpanningWrapper)
{
    nonSpanningWrapper.clear();

    if (leftOverData_ != nullptr) {
        nonSpanningWrapper.initializeFromMemoryBuffer(leftOverData_ + leftOverStart_, leftOverLimit_ - leftOverStart_);
    }
    clear();
}

inline void SpanningWrapper::clear()
{
    recordLength_ = -1;
    accumulatedRecordBytes_ = 0;

    lengthBuffer_->clear();

    leftOverData_ = nullptr;
    leftOverStart_ = 0;
    leftOverLimit_ = 0;
}

// the function will be called after nonspanningwtrapper has read all full record. now the left is not full record
// length copy all nonspaccingwrapper remainings to spaandingwtriper buff
inline void SpanningWrapper::transferFrom(NonSpanningWrapper& partial, int nextRecordLength)
{
    // LOG("nextRecordLength :" << nextRecordLength)
    updateLength(nextRecordLength);
    const int partialRemaining = partial.remaining();
    if (partialRemaining < 0 || static_cast<size_t>(partialRemaining) > static_cast<size_t>(nextRecordLength)) {
        throw std::out_of_range("SpanningWrapper::transferFrom partial data exceeds record length");
    }
    ensureBufferCapacity(static_cast<size_t>(partialRemaining));
    accumulatedRecordBytes_ = partial.copyContentTo(buffer_.data());
    // LOG("after partial.copyContentTo : accumulatedRecordBytes_ is " << accumulatedRecordBytes_)
    partial.clear();
}

// numBytes total number of bytes of buffer
inline void SpanningWrapper::addNextChunkFromMemoryBuffer(const uint8_t* buffer, int numBytes)
{
    if (numBytes < 0 || (numBytes > 0 && buffer == nullptr)) {
        throw std::invalid_argument("Invalid spanning input chunk");
    }
    // 1. if the record length is not completed, get it
    // LOG("isReadingLength()  " << isReadingLength())
#ifdef DEBUG
    ByteBuffer::showInternalInfo(lengthBuffer_);
#endif
    int numBytesRead = isReadingLength() ? readLength(buffer, numBytes) : 0;
    int offset = numBytesRead;
    int remainNumBytes = numBytes - numBytesRead;
    // LOG("numBytesRead ()  " << numBytesRead  << " numBytes   " << numBytes  <<   " remainNumBytes  " <<
    // remainNumBytes  )
    if (remainNumBytes == 0) {
        if (hasFullRecord()) {
            serializationReadBuffer_->setBuffer(buffer_.data(), accumulatedRecordBytes_, 0, recordLength_);
        }
        return;
    }

    // 2. now the record length is ready, get the whole record
    // LOG("recordLength_  " << recordLength_   << " accumulatedRecordBytes_    " << accumulatedRecordBytes_  )
    int toCopy = std::min(recordLength_ - accumulatedRecordBytes_, remainNumBytes);
    // LOG("offset  " << offset   << " toCopy    " << toCopy  )
    if (toCopy > 0) {
        copyIntoBuffer(buffer, offset, toCopy);
    } else if (hasFullRecord()) {
        serializationReadBuffer_->setBuffer(buffer_.data(), accumulatedRecordBytes_, 0, recordLength_);
    }

    // 3. if there is leftover data in buffer_, ref the left one through leftover
    if (remainNumBytes > toCopy) {
        leftOverData_ = buffer;
        leftOverStart_ = offset + toCopy;
        leftOverLimit_ = numBytes;
    }
}

// private member functions
inline bool SpanningWrapper::isReadingLength() const
{
    return lengthBuffer_->position() > 0;
}

inline void SpanningWrapper::updateLength(int length)
{
    if (length < 0) {
        throw std::invalid_argument("Invalid spanning record length: " + std::to_string(length));
    }
    lengthBuffer_->clear();
    recordLength_ = length;
}

inline void SpanningWrapper::ensureBufferCapacity(size_t minLength)
{
    if (minLength > MAX_RECORD_LENGTH) {
        throw std::invalid_argument("Invalid spanning buffer capacity request: " + std::to_string(minLength));
    }
    if (minLength > buffer_.size()) {
        const size_t doubled = buffer_.size() <= MAX_RECORD_LENGTH / 2 ? buffer_.size() * 2 : MAX_RECORD_LENGTH;
        const size_t newSize = std::max(minLength, doubled);
        buffer_.resize(newSize);
    }
}

inline int SpanningWrapper::readLength(const uint8_t* buffer, int remaining)
{
    // LOG("lengthBuffer_->remaining(): "  << lengthBuffer_->remaining()  << " remaining:  "<< remaining)
    int bytesToRead = std::min(lengthBuffer_->remaining(), remaining);
    // LOG(" bytesToRead:  "<< bytesToRead)
    lengthBuffer_->putBytes(buffer, bytesToRead);
    // LOG("After put bytes lengthBuffer_->remaining(): "  << lengthBuffer_->remaining())
    if (!lengthBuffer_->hasRemaining()) {
        updateLength(lengthBuffer_->getIntBigEndian(0));
    }
    return bytesToRead;
}

inline void SpanningWrapper::copyIntoBuffer(const uint8_t* buffer, int offset, int length)
{
    if (buffer == nullptr || offset < 0 || length < 0 || accumulatedRecordBytes_ < 0 ||
        static_cast<size_t>(accumulatedRecordBytes_) > MAX_RECORD_LENGTH ||
        static_cast<size_t>(length) > MAX_RECORD_LENGTH - static_cast<size_t>(accumulatedRecordBytes_)) {
        throw std::out_of_range("SpanningWrapper::copyIntoBuffer out of bounds");
    }
    const size_t requiredSize = static_cast<size_t>(accumulatedRecordBytes_) + static_cast<size_t>(length);
    ensureBufferCapacity(requiredSize);
    const size_t destRemaining = buffer_.size() - static_cast<size_t>(accumulatedRecordBytes_);
    if (length > 0) {
        auto ret = memcpy_s(
            buffer_.data() + accumulatedRecordBytes_, destRemaining, buffer + offset, static_cast<size_t>(length));
        if (ret != EOK) {
            throw std::runtime_error("memcpy_s failed");
        }
    }
    accumulatedRecordBytes_ += length;
    if (hasFullRecord()) {
        // LOG("buffer_" << reinterpret_cast <long> (buffer_.data()) << " buffer size " << buffer_.size())
        // LOG("accumulatedRecordBytes_ " << accumulatedRecordBytes_  << " recordLength_ " << recordLength_)
        serializationReadBuffer_->setBuffer(buffer_.data(), accumulatedRecordBytes_, 0, recordLength_);
    }
}

inline size_t SpanningWrapper::getNumGatheredBytes() const
{
    return static_cast<size_t>(accumulatedRecordBytes_) +
           static_cast<size_t>(recordLength_ >= 0 ? LENGTH_BYTES : lengthBuffer_->position());
}
} // namespace omnistream::datastream

#endif

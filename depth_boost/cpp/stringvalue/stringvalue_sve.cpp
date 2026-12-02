/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "stringvalue_decoder.h"

#include <arm_sve.h>

#include <cstddef>
#include <cstdint>
#include <cstring>

namespace {

/*
 * Consecutive 7-bit groups encode each UTF-16 code unit, least significant first.
 * The Java reader accepts overlong encodings and masks every int shift by 31.
 */
const std::uint8_t* decode_tail(
    const std::uint8_t* src, const std::uint8_t* end, std::uint16_t* dst, std::uint16_t* stop)
{
    while (dst < stop) {
        if (src == end) {
            return nullptr;
        }
        unsigned byte = *src++;
        std::uint32_t value = byte & 127;
        unsigned shift = 0;
        while (byte >= 128) {
            if (src == end) {
                return nullptr;
            }
            byte = *src++;
            shift += 7;
            value |= (byte & 127) << (shift & 31);
        }
        *dst++ = static_cast<std::uint16_t>(value);
    }
    return src;
}

/* Canonical mixed-width payloads can have unpredictable continuation branches. */
const std::uint8_t* decode_mixed(
    const std::uint8_t* src, const std::uint8_t* end, std::uint16_t*& output, std::uint16_t* stop)
{
    std::uint16_t* dst = output;
    std::ptrdiff_t safe_count = (end - src) / 3;
    std::uint16_t* fast_stop = safe_count < stop - dst ? dst + safe_count : stop;
    for (; dst < fast_stop; ++dst) {
        unsigned first = src[0];
        unsigned second = src[1];
        unsigned third = src[2];
        unsigned more = first >> 7;
        unsigned third_needed = more & (second >> 7);
        if (third_needed & (third >> 7)) {
            src = decode_tail(src, end, dst, dst + 1);
            if (src == nullptr) {
                return nullptr;
            }
            output = dst + 1;
            return src;
        }
        unsigned second_group = ((second & 127) << 7) & (0u - more);
        unsigned third_group = (third << 14) & (0u - third_needed);
        *dst = static_cast<std::uint16_t>((first & 127) | second_group | third_group);
        src += 1 + more + third_needed;
    }
    output = stop;
    return decode_tail(src, end, dst, stop);
}

const std::uint8_t* decode_scalar(
    const std::uint8_t* src, const std::uint8_t* end, std::uint16_t*& output, std::uint16_t* stop)
{
    std::uint16_t* dst = output;
    /* One bounds check per run covers all canonical code units (at most three bytes each). */
    std::ptrdiff_t safe_count = (end - src) / 3;
    std::uint16_t* fast_stop = safe_count < stop - dst ? dst + safe_count : stop;
    for (; dst < fast_stop; ++dst) {
        unsigned first = src[0];
        if (first < 128) {
            *dst = static_cast<std::uint16_t>(first);
            src += 1;
            continue;
        }
        unsigned second = src[1];
        if (second < 128) {
            *dst = static_cast<std::uint16_t>((first & 127) | (second << 7));
            src += 2;
            continue;
        }
        unsigned third = src[2];
        if (third >= 128) {
            src = decode_tail(src, end, dst, dst + 1);
            if (src == nullptr) {
                return nullptr;
            }
            /* Bytes beyond the first three invalidate the bounds proof for this run. */
            output = dst + 1;
            return src;
        }
        *dst = static_cast<std::uint16_t>((first & 127) | ((second & 127) << 7) | (third << 14));
        src += 3;
    }
    output = stop;
    return decode_tail(src, end, dst, stop);
}

} // namespace

int decode_stringvalue_sve(const std::uint8_t* src, int available, std::uint16_t* dst, int length)
{
    if (available < length) {
        return -1;
    }
    const std::uint8_t* start = src;
    const std::uint8_t* end = src + available;
    std::uint16_t* stop = dst + length;
    const std::size_t lanes = svcnth();
    const svbool_t all = svptrue_b16();

    /* Detect irregular widths from adjacent eight-byte continuation masks. */
    bool mixed = false;
    if (available >= 48) {
        std::uint64_t first, second, third;
        std::memcpy(&first, src, sizeof(first));
        std::memcpy(&second, src + 24, sizeof(second));
        std::memcpy(&third, src + 40, sizeof(third));
        constexpr std::uint64_t high_bits = 0x8080808080808080ULL;
        first &= high_bits;
        second &= high_bits;
        third &= high_bits;
        /* Periods of 1, 2 and 3 bytes produce equal masks 24 bytes apart. */
        mixed = first != second && first != third && second != third;
    }

    while (dst < stop) {
        /* A successful vector advances one byte for every UTF-16 code unit. */
        const std::size_t remaining = stop - dst;
        const std::size_t readable = end - src;
        const std::size_t count = remaining < readable ? remaining : readable;
        if (count == 0) {
            return -1;
        }
        svbool_t active = count >= lanes ? all : svwhilelt_b16_u64(0, count);
        svuint16_t bytes = svld1ub_u16(active, src);
        svbool_t wide = svcmpge_n_u16(active, bytes, 128);
        if (!svptest_any(active, wide)) {
            svst1_u16(active, dst, bytes);
            const std::size_t step = count < lanes ? count : lanes;
            dst += step;
            src += step;
            continue;
        }

        svbool_t prefix = svbrkb_b_z(active, wide);
        std::size_t ascii = svcntp_b16(active, prefix);
        svst1_u16(prefix, dst, bytes);
        dst += ascii;
        src += ascii;

        /* Amortize the vector probe when ASCII comes in short runs. */
        const std::size_t scalar_count = stop - dst < 32 ? static_cast<std::size_t>(stop - dst) : 32;
        src =
            mixed ? decode_mixed(src, end, dst, dst + scalar_count) : decode_scalar(src, end, dst, dst + scalar_count);
        if (src == nullptr) {
            return -1;
        }
    }
    return static_cast<int>(src - start);
}

int encode_stringvalue_sve(const std::uint16_t* src, int length, std::uint8_t* dst)
{
    const std::uint16_t* end = src + length;
    std::uint8_t* start = dst;
    const std::size_t lanes = svcnth();
    const svbool_t all = svptrue_b16();

    while (src < end) {
        const std::size_t remaining = end - src;
        const std::size_t count = remaining < lanes ? remaining : lanes;
        svbool_t active = count == lanes ? all : svwhilelt_b16_u64(0, count);
        svuint16_t chars = svld1_u16(active, src);
        svbool_t wide = svcmpge_n_u16(active, chars, 128);
        if (!svptest_any(active, wide)) {
            svst1b_u16(active, dst, chars);
            src += count;
            dst += count;
            continue;
        }

        // Equal-width runs can be interleaved directly without a variable-length prefix sum.
        svbool_t three = svcmpge_n_u16(active, chars, 16384);
        const bool all_wide = svcntp_b16(active, wide) == count;
        const std::size_t three_count = svcntp_b16(active, three);
        if (all_wide && (three_count == 0 || three_count == count)) {
            svuint16_t first = svorr_n_u16_x(active, svand_n_u16_x(active, chars, 127), 128);
            svuint16_t second = svlsr_n_u16_x(active, chars, 7);
            svbool_t bytes = svwhilelt_b8_u64(0, count);
            svuint8_t first_bytes = svuzp1_u8(svreinterpret_u8_u16(first), svreinterpret_u8_u16(first));
            if (three_count == 0) {
                svuint8_t second_bytes = svuzp1_u8(svreinterpret_u8_u16(second), svreinterpret_u8_u16(second));
                svst2_u8(bytes, dst, svcreate2_u8(first_bytes, second_bytes));
                dst += count * 2;
            } else {
                second = svorr_n_u16_x(active, svand_n_u16_x(active, second, 127), 128);
                svuint16_t third = svlsr_n_u16_x(active, chars, 14);
                svuint8_t second_bytes = svuzp1_u8(svreinterpret_u8_u16(second), svreinterpret_u8_u16(second));
                svuint8_t third_bytes = svuzp1_u8(svreinterpret_u8_u16(third), svreinterpret_u8_u16(third));
                svst3_u8(bytes, dst, svcreate3_u8(first_bytes, second_bytes, third_bytes));
                dst += count * 3;
            }
            src += count;
            continue;
        }

        svbool_t prefix = svbrkb_b_z(active, wide);
        const std::size_t ascii = svcntp_b16(active, prefix);
        svst1b_u16(prefix, dst, chars);
        src += ascii;
        dst += ascii;

        // Amortize vector probes when code units have irregular widths, as in the decoder.
        const std::size_t scalar_count = end - src < 32 ? static_cast<std::size_t>(end - src) : 32;
        const std::uint16_t* stop = src + scalar_count;
        while (src < stop) {
            unsigned c = *src++;
            if (c < 128) {
                *dst++ = static_cast<std::uint8_t>(c);
            } else if (c < 16384) {
                *dst++ = static_cast<std::uint8_t>(c | 128);
                *dst++ = static_cast<std::uint8_t>(c >> 7);
            } else {
                *dst++ = static_cast<std::uint8_t>(c | 128);
                *dst++ = static_cast<std::uint8_t>((c >> 7) | 128);
                *dst++ = static_cast<std::uint8_t>(c >> 14);
            }
        }
    }
    return static_cast<int>(dst - start);
}

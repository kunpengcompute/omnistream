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

#pragma once

#include "core/include/common.h"
#include <string_view>

namespace omnistream::binaryjson {
inline bool isBinary(std::string_view type)
{
    auto root = type.substr(0, type.find_first_of("( "));
    return root == "BINARY" || root == "VARBINARY";
}

inline std::string encode(std::string_view bytes)
{
    return Base64_encode(std::vector<uint8_t>(bytes.begin(), bytes.end()));
}

// Jackson's default Base64 variant requires complete padded quartets and permits
// whitespace between quartets. Decode into bytes without applying CHAR padding.
inline bool decode(std::string_view text, std::string& bytes)
{
    constexpr std::string_view alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    size_t pos = 0;
    while (pos < text.size()) {
        if (static_cast<unsigned char>(text[pos]) <= ' ') {
            ++pos;
            continue;
        }
        if (text.size() - pos < 4) {
            break;
        }
        auto a = alphabet.find(text[pos]);
        auto b = alphabet.find(text[pos + 1]);
        auto c = alphabet.find(text[pos + 2]);
        auto d = alphabet.find(text[pos + 3]);
        bool padC = text[pos + 2] == '=';
        bool padD = text[pos + 3] == '=';
        if (a == alphabet.npos || b == alphabet.npos || (padC && !padD) || (!padC && c == alphabet.npos) ||
            (!padD && d == alphabet.npos)) {
            break;
        }
        bytes.push_back(static_cast<char>((a << 2) | (b >> 4)));
        if (!padC) {
            bytes.push_back(static_cast<char>((b << 4) | (c >> 2)));
        }
        if (!padD) {
            bytes.push_back(static_cast<char>((c << 6) | d));
        }
        pos += 4;
    }
    return pos == text.size();
}
} // namespace omnistream::binaryjson

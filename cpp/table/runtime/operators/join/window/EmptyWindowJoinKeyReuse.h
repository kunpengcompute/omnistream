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

// Only an already-installed zero-field key can be reused for an unkeyed WindowJoin.
// Query the actual backend context rather than caching a separate initialized flag.
template <typename Key>
inline bool CanReuseEmptyWindowJoinKey(bool emptyJoinKeys, const Key& currentKey)
{
    return emptyJoinKeys && currentKey != nullptr && currentKey->getArity() == 0;
}

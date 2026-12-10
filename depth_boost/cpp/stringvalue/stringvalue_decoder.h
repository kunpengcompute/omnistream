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

#ifndef FLINK_STRINGVALUE_DECODER_H
#define FLINK_STRINGVALUE_DECODER_H

#include <cstdint>

/* Returns the number of bytes consumed, or -1 for an incomplete payload. */
int decode_stringvalue_sve(const std::uint8_t* src, int available, std::uint16_t* dst, int length);

/* The caller reserves at least three bytes per UTF-16 code unit. Returns bytes written. */
int encode_stringvalue_sve(const std::uint16_t* src, int length, std::uint8_t* dst);

#endif

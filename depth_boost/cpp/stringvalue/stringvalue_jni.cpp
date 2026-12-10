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
#include "org_apache_flink_types_StringValueHelper.h"

#include <asm/hwcap.h>
#include <jni.h>
#include <sys/auxv.h>

#include <cstdint>
#include <memory>
#include <new>

constexpr jint STACK_CODE_UNITS = 2048;

extern "C" JNIEXPORT jboolean JNICALL Java_org_apache_flink_types_StringValueHelper_supportsCodec(JNIEnv*, jclass)
{
    return (getauxval(AT_HWCAP) & HWCAP_SVE) != 0;
}

extern "C" JNIEXPORT jcharArray JNICALL Java_org_apache_flink_types_StringValueHelper_decodeChars(
    JNIEnv* env,
    jclass,
    jbyteArray heap,
    jlong address,
    jint offset,
    jint available,
    jint length,
    jintArray bytes_read,
    jobject /* owner */)
{
    jchar stack_buffer[STACK_CODE_UNITS];
    std::unique_ptr<jchar[]> heap_buffer;
    jchar* dst = stack_buffer;
    if (length > STACK_CODE_UNITS) {
        heap_buffer.reset(new (std::nothrow) jchar[length]);
        if (!heap_buffer) {
            return nullptr;
        }
        dst = heap_buffer.get();
    }
    // Pin only for the bounded decode; Java allocation and result publication happen afterwards.
    void* pinned = heap == nullptr ? nullptr : env->GetPrimitiveArrayCritical(heap, nullptr);
    if (heap != nullptr && pinned == nullptr) {
        return nullptr;
    }
    const auto* src = heap == nullptr ? reinterpret_cast<const std::uint8_t*>(static_cast<std::uintptr_t>(address))
                                      : static_cast<const std::uint8_t*>(pinned);
    const jint consumed = decode_stringvalue_sve(src + offset, available, dst, length);
    if (heap != nullptr) {
        env->ReleasePrimitiveArrayCritical(heap, pinned, JNI_ABORT);
    }
    if (consumed < 0) {
        return nullptr;
    }
    jcharArray result = env->NewCharArray(length);
    if (result != nullptr) {
        env->SetCharArrayRegion(result, 0, length, dst);
        env->SetIntArrayRegion(bytes_read, 0, 1, &consumed);
    }
    return result;
}

extern "C" JNIEXPORT jint JNICALL Java_org_apache_flink_types_StringValueHelper_encodeString(
    JNIEnv* env,
    jclass,
    jstring value,
    jbyteArray heap,
    jlong address,
    jint offset,
    jint available,
    jobject /* owner */)
{
    const jsize length = env->GetStringLength(value);
    if (length > available / 3) {
        return -1;
    }
    // The public UTF-16 API handles both JDK 8 char[] and JDK 17 compact String storage.
    const jchar* chars = env->GetStringChars(value, nullptr);
    if (chars == nullptr) {
        return -1;
    }
    void* pinned = heap == nullptr ? nullptr : env->GetPrimitiveArrayCritical(heap, nullptr);
    if (heap != nullptr && pinned == nullptr) {
        env->ReleaseStringChars(value, chars);
        return -1;
    }
    auto* dst = heap == nullptr ? reinterpret_cast<std::uint8_t*>(static_cast<std::uintptr_t>(address))
                                : static_cast<std::uint8_t*>(pinned);
    const jint written = encode_stringvalue_sve(chars, length, dst + offset);
    if (heap != nullptr) {
        env->ReleasePrimitiveArrayCritical(heap, pinned, 0);
    }
    env->ReleaseStringChars(value, chars);
    return written;
}

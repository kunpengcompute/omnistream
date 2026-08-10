/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

#ifndef JNI_EXCEPTION_UTILS_H
#define JNI_EXCEPTION_UTILS_H

#include <jni.h>
#include <stdexcept>
#include <string>
#include "common.h"
#include "runtime/partition/PartitionNotFoundException.h"

namespace omnistream {

class JniExceptionUtils {
public:
    /**
     * Executes a native task operation and maps C++ exceptions to Java exceptions.
     *
     * @param jniEnv JNI environment of the current Java thread.
     * @param operation Native operation name used in the error log.
     * @param nativeCall Native operation to execute.
     * @return Zero on success, otherwise one.
     */
    template <typename F>
    static jlong ExecuteWithJavaExceptionMapping(JNIEnv* jniEnv, const char* operation, F&& nativeCall)
    {
        try {
            nativeCall();
            return 0;
        } catch (const PartitionNotFoundException& e) {
            return HandleJavaException(jniEnv, operation, "PartitionNotFoundException", "java/lang/RuntimeException",
                e.what());
        } catch (const std::invalid_argument& e) {
            return HandleJavaException(jniEnv, operation, "std::invalid_argument",
                "java/lang/IllegalArgumentException", e.what());
        } catch (const std::out_of_range& e) {
            return HandleJavaException(jniEnv, operation, "std::out_of_range",
                "java/lang/IndexOutOfBoundsException", e.what());
        } catch (const std::logic_error& e) {
            return HandleJavaException(
                jniEnv, operation, "std::logic_error", "java/lang/IllegalStateException", e.what());
        } catch (const std::runtime_error& e) {
            return HandleJavaException(
                jniEnv, operation, "std::runtime_error", "java/lang/RuntimeException", e.what());
        } catch (const std::exception& e) {
            return HandleJavaException(
                jniEnv, operation, "std::exception", "java/lang/RuntimeException", e.what());
        } catch (...) {
            return HandleJavaException(
                jniEnv, operation, "unknown exception", "java/lang/RuntimeException", "unknown native error");
        }
    }

private:
    /**
     * Creates a pending Java exception for the current JNI call.
     *
     * @param jniEnv JNI environment of the current Java thread.
     * @param exceptionClassName JNI class name of the Java exception.
     * @param message Native exception message passed to Java.
     */
    static void ThrowJavaException(JNIEnv* jniEnv, const char* exceptionClassName, const char* message)
    {
        jclass exceptionClass = jniEnv->FindClass(exceptionClassName);
        if (exceptionClass != nullptr) {
            jniEnv->ThrowNew(exceptionClass, message);
            jniEnv->DeleteLocalRef(exceptionClass);
        }
    }

    static jlong HandleJavaException(
        JNIEnv* jniEnv, const char* operation, const char* nativeType, const char* javaType, const char* message)
    {
        std::string formattedMessage = std::string(nativeType) + " during " + operation + ": " + message;
        ERROR_RELEASE(formattedMessage);
        ThrowJavaException(jniEnv, javaType, formattedMessage.c_str());
        return 1;
    }
};

} // namespace omnistream

#endif // JNI_EXCEPTION_UTILS_H

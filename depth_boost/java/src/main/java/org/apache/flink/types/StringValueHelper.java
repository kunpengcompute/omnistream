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

package org.apache.flink.types;

import org.apache.flink.core.memory.ContiguousDataInputView;
import org.apache.flink.core.memory.ContiguousDataOutputView;
import org.apache.flink.core.memory.MemorySegment;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/** Optional Linux AArch64 SVE codec for StringValue's variable-length UTF-16 payload. */
final class StringValueHelper {
    // A compile-time constant: short strings do not initialize this class or load native code.
    static final int MIN_LENGTH = 512;

    private static final ThreadLocal<int[]> BYTES_READ = ThreadLocal.withInitial(() -> new int[1]);

    private StringValueHelper() {}

    private static final class NativeCodec {
        private static String status;
        private static final boolean AVAILABLE = load();

        private static boolean load() {
            if (!Boolean.parseBoolean(System.getProperty("flink.stringvalue.sve.enabled", "true"))) {
                status = "disabled by flink.stringvalue.sve.enabled";
                return false;
            }
            if (!"Linux".equals(System.getProperty("os.name"))
                    || !"aarch64".equals(System.getProperty("os.arch"))) {
                status = "requires Linux/aarch64";
                return false;
            }
            try (InputStream library =
                    StringValueHelper.class.getResourceAsStream(
                            "/native/linux-aarch64/libflink_stringvalue_sve.so")) {
                if (library == null) {
                    status = "bundled native library is missing";
                    return false;
                }
                Path directory = Files.createTempDirectory("flink-stringvalue-sve-");
                directory.toFile().deleteOnExit();
                Path extracted = directory.resolve("libflink_stringvalue_sve.so");
                extracted.toFile().deleteOnExit();
                Files.copy(library, extracted, StandardCopyOption.REPLACE_EXISTING);
                System.load(extracted.toAbsolutePath().toString());
                boolean supported = supportsCodec();
                status = supported ? "SVE codec available" : "CPU does not support SVE";
                return supported;
            } catch (IOException | LinkageError | SecurityException e) {
                status = e.toString();
                return false;
            }
        }
    }

    static boolean supportsReadStringFast() {
        return NativeCodec.AVAILABLE;
    }

    static boolean supportsWriteStringFast() {
        return NativeCodec.AVAILABLE;
    }

    static String loadStatus() {
        return NativeCodec.status;
    }

    static int[] bytesRead() {
        return BYTES_READ.get();
    }

    /** Returns null on an incomplete payload; the caller owns all cursor advancement. */
    static String tryRead(ContiguousDataInputView input, int length) {
        int[] consumed = bytesRead();
        consumed[0] = 0;
        int position = input.getPosition();
        int available = input.getLimit() - position;
        if (available < length) {
            return null;
        }
        MemorySegment segment = input.getMemorySegment();
        boolean offHeap = segment.isOffHeap();
        char[] chars =
                decodeChars(
                        offHeap ? null : segment.getArray(),
                        offHeap ? segment.getAddress() : 0,
                        position,
                        available,
                        length,
                        consumed,
                        segment);
        return chars == null ? null : new String(chars);
    }

    /** Writes only the payload, returning its size or a nonpositive value on failure. */
    static int tryWrite(String value, ContiguousDataOutputView output) {
        MemorySegment segment = output.getMemorySegment();
        boolean offHeap = segment.isOffHeap();
        int position = output.getPosition();
        return encodeString(
                value,
                offHeap ? null : segment.getArray(),
                offHeap ? segment.getAddress() : 0,
                position,
                output.getLimit() - position,
                segment);
    }

    private static native boolean supportsCodec();

    // Retaining the owner as a JNI local reference keeps its memory reachable during the call.
    private static native char[] decodeChars(
            byte[] heap,
            long address,
            int offset,
            int available,
            int length,
            int[] consumed,
            MemorySegment owner);

    // Public JNI string access supports both JDK 8 and JDK 17 without private String fields.
    private static native int encodeString(
            String value,
            byte[] heap,
            long address,
            int offset,
            int available,
            MemorySegment owner);
}

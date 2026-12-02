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

package org.apache.flink.core.memory;

import org.apache.flink.annotation.Internal;

import java.io.IOException;

/** A borrowed, contiguous writable region of a data output view. */
@Internal
public interface ContiguousDataOutputView extends DataOutputView {
    /**
     * Returns the backing segment. The caller must not free it or retain it across buffer changes
     * or capacity requests. Direct writes do not advance the view.
     */
    MemorySegment getMemorySegment();

    /** Returns the current byte offset within the segment. */
    int getPosition();

    /** Returns the exclusive writable byte limit within the segment. */
    int getLimit();

    /**
     * Ensures at least {@code numBytes} writable bytes from the current position, preserving the
     * position and existing data. Obtain the segment after this call because it may be replaced.
     */
    void ensureWritableBytes(int numBytes) throws IOException;

    /** Advances the position without modifying bytes written directly to the segment. */
    @Override
    void skipBytesToWrite(int numBytes) throws IOException;
}

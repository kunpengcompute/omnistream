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

/** A borrowed, contiguous readable region of a data input view. */
@Internal
public interface ContiguousDataInputView extends DataInputView {
    /**
     * Returns the backing segment. The caller must not free it or retain it across buffer changes.
     * Direct reads do not advance the view; use {@link #skipBytesToRead(int)} after success.
     */
    MemorySegment getMemorySegment();

    /** Returns the current byte offset within the segment. */
    int getPosition();

    /** Returns the exclusive readable byte limit within the segment. */
    int getLimit();
}

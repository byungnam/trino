/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.operator.progressive;

import io.trino.spi.Page;

/**
 * In-band control signal used by progressive query execution.
 * <p>
 * A progressive pipeline produces a sequence of <i>snapshots</i>. Each snapshot is a complete,
 * self-contained result computed from the input processed so far. Snapshots are separated in
 * the page stream by the {@link #SNAPSHOT_BOUNDARY} page:
 * <pre>
 *     [pages of snapshot 0] BOUNDARY [pages of snapshot 1] BOUNDARY ... [pages of the final result]
 * </pre>
 * A boundary means: "all pages produced since the previous boundary form a complete partial result,
 * and whatever follows replaces it". The pages following the last boundary are the exact final result,
 * so a consumer that discards everything up to the last boundary observes regular query semantics.
 * <p>
 * A snapshot that could not be computed, because an operator failed for the partial input (for example
 * a division by an aggregate that is still zero), ends with the {@link #SNAPSHOT_ABORTED} boundary instead.
 * The pages of such a snapshot are meaningless and must be dropped. A failure of the final result
 * is a regular query failure.
 * <p>
 * The boundaries are represented by singleton pages that are compared by identity. They are preserved by
 * {@link io.trino.execution.buffer.PagesSerde} using a dedicated {@link io.trino.execution.buffer.PageCodecMarker}.
 */
public final class SnapshotBoundary
{
    public static final Page SNAPSHOT_BOUNDARY = new Page(0);
    public static final Page SNAPSHOT_ABORTED = new Page(0);

    private SnapshotBoundary() {}

    public static boolean isSnapshotBoundary(Page page)
    {
        return page == SNAPSHOT_BOUNDARY || page == SNAPSHOT_ABORTED;
    }

    /**
     * Is this a boundary ending a snapshot that must be dropped?
     */
    public static boolean isAbortedSnapshot(Page page)
    {
        return page == SNAPSHOT_ABORTED;
    }
}

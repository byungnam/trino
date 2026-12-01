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
 * The boundary is represented by a singleton page that is compared by identity. It is preserved by
 * {@link io.trino.execution.buffer.PagesSerde} using a dedicated {@link io.trino.execution.buffer.PageCodecMarker}.
 */
public final class SnapshotBoundary
{
    public static final Page SNAPSHOT_BOUNDARY = new Page(0);

    private SnapshotBoundary() {}

    public static boolean isSnapshotBoundary(Page page)
    {
        return page == SNAPSHOT_BOUNDARY;
    }
}

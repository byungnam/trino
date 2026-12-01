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
package io.trino.operator.exchange;

import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.Duration;
import io.trino.operator.progressive.SnapshotBoundary;
import io.trino.operator.progressive.SnapshotMerger;
import io.trino.spi.Page;

import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;

import java.util.List;
import java.util.function.Consumer;

import static io.trino.operator.Operator.NOT_BLOCKED;
import static io.trino.operator.progressive.SnapshotBoundary.SNAPSHOT_BOUNDARY;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * Progressive execution: merges the snapshot streams written by the sinks of a gathering local exchange
 * into the single stream read by its source (see {@link SnapshotMerger}).
 */
@ThreadSafe
class SnapshotMergingBuffer
{
    private final Consumer<PageReference> buffer;
    private final LocalExchangeMemoryManager memoryManager;

    @GuardedBy("this")
    private final SnapshotMerger<Object, Page> merger;
    // pages passed to the source that were not read yet
    @GuardedBy("this")
    private long unreadPages;
    @GuardedBy("this")
    private boolean emitting;

    public SnapshotMergingBuffer(Consumer<PageReference> buffer, LocalExchangeMemoryManager memoryManager, Duration minSnapshotInterval)
    {
        this.buffer = requireNonNull(buffer, "buffer is null");
        this.memoryManager = requireNonNull(memoryManager, "memoryManager is null");
        this.merger = new SnapshotMerger<>(
                SnapshotBoundary::isSnapshotBoundary,
                SnapshotBoundary::isAbortedSnapshot,
                SNAPSHOT_BOUNDARY,
                Page::getRetainedSizeInBytes,
                minSnapshotInterval.roundTo(NANOSECONDS),
                System::nanoTime);
    }

    /**
     * Creates an exchanger for a sink. Every sink is a producer of a stream of snapshots.
     */
    public LocalExchanger createExchanger()
    {
        return new LocalExchanger()
        {
            @GuardedBy("SnapshotMergingBuffer.this")
            private boolean finished;

            @Override
            public void accept(Page page)
            {
                synchronized (SnapshotMergingBuffer.this) {
                    // pages can be added after finish when the readers are closed early
                    if (finished || merger.isFinished()) {
                        return;
                    }
                    merger.addPage(this, page);
                    offerSnapshot();
                }
            }

            @Override
            public ListenableFuture<?> waitForWriting()
            {
                // The retained snapshots are released by writing more data, not by the reader, so the writers must never be blocked
                return NOT_BLOCKED;
            }

            @Override
            public void finish()
            {
                synchronized (SnapshotMergingBuffer.this) {
                    if (finished || merger.isFinished()) {
                        return;
                    }
                    finished = true;
                    merger.producerFinished(this);
                    offerSnapshot();
                }
            }
        };
    }

    /**
     * All the sinks are finished and no sink will be created, so the final result is known.
     */
    public synchronized void allProducersFinished()
    {
        if (!merger.isFinished()) {
            emit(merger.finish());
        }
    }

    /**
     * Passes a new merged snapshot to the reader, if there is one, and the reader has processed the previous one.
     */
    @GuardedBy("this")
    private void offerSnapshot()
    {
        if (unreadPages > 0 || emitting || merger.isFinished()) {
            return;
        }
        emit(merger.pollSnapshot());
    }

    @GuardedBy("this")
    private void emit(List<Page> pages)
    {
        emitting = true;
        try {
            for (Page page : pages) {
                unreadPages++;
                memoryManager.updateMemoryUsage(page.getRetainedSizeInBytes());
                buffer.accept(new PageReference(page, 1, this::pageRead));
            }
        }
        finally {
            emitting = false;
        }
    }

    private void pageRead(long retainedSizeInBytes)
    {
        memoryManager.updateMemoryUsage(-retainedSizeInBytes);
        synchronized (this) {
            unreadPages--;
            offerSnapshot();
        }
    }
}

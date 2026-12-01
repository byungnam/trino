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

import com.google.common.collect.ImmutableList;

import javax.annotation.concurrent.NotThreadSafe;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.ToLongFunction;

import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;

/**
 * Merges the snapshot streams of multiple producers into a single snapshot stream.
 * <p>
 * Progressive execution runs the operators producing snapshots in parallel, in multiple drivers and tasks.
 * Every producer outputs its own sequence of snapshots, at its own pace:
 * <pre>
 *     producer A:  [A0] BOUNDARY [A1] BOUNDARY [A2] BOUNDARY ... [A final]
 *     producer B:  [B0] BOUNDARY [B1] BOUNDARY ... [B final]
 * </pre>
 * The producers process disjoint parts of the data (e.g. hash partitions of the groups of an aggregation), so the result
 * for the data processed so far is the union of the most recent complete snapshots of all the producers. The merger keeps
 * the most recent complete snapshot of every producer, and outputs a merged snapshot when any of them has changed:
 * <pre>
 *     merged:  [A0] BOUNDARY [A1, B0] BOUNDARY [A2, B0] BOUNDARY [A2, B1] BOUNDARY ... [A final, B final]
 * </pre>
 * Snapshots of different producers do not have to be taken at the same time: any combination of complete snapshots is
 * a result for some part of the data that was processed. The final result is output when all the producers are finished,
 * and it consists of the final results of all the producers.
 * <p>
 * The pages of a snapshot that is in progress cannot be passed downstream, as it is not known whether they belong to
 * a partial result or to the final result until the boundary or the end of the stream arrives. Hence the merger retains,
 * for every producer, the most recent complete snapshot and the snapshot in progress.
 * <p>
 * A stream without boundaries is a valid input: it is retained until all the producers are finished and then output as is.
 *
 * @param <K> identity of a producer
 * @param <P> page representation
 */
@NotThreadSafe
public class SnapshotMerger<K, P>
{
    private final Predicate<P> isBoundary;
    private final Predicate<P> isAbortedBoundary;
    private final P boundary;
    private final ToLongFunction<P> retainedSize;
    private final long minIntervalNanos;
    private final LongSupplier nanoTime;

    private final Map<K, Producer<P>> producers = new LinkedHashMap<>();
    private long retainedBytes;
    // some producer completed a snapshot since the last merged snapshot
    private boolean changed;
    private long lastSnapshotNanos;
    private boolean finished;

    public SnapshotMerger(
            Predicate<P> isBoundary,
            Predicate<P> isAbortedBoundary,
            P boundary,
            ToLongFunction<P> retainedSize,
            long minIntervalNanos,
            LongSupplier nanoTime)
    {
        this.isBoundary = requireNonNull(isBoundary, "isBoundary is null");
        this.isAbortedBoundary = requireNonNull(isAbortedBoundary, "isAbortedBoundary is null");
        this.boundary = requireNonNull(boundary, "boundary is null");
        this.retainedSize = requireNonNull(retainedSize, "retainedSize is null");
        this.minIntervalNanos = minIntervalNanos;
        this.nanoTime = requireNonNull(nanoTime, "nanoTime is null");
        this.lastSnapshotNanos = nanoTime.getAsLong();
    }

    public void addPage(K producerKey, P page)
    {
        requireNonNull(page, "page is null");
        checkState(!finished, "merger is finished");
        Producer<P> producer = producers.computeIfAbsent(producerKey, ignored -> new Producer<>());
        checkState(!producer.finished, "producer is finished");

        if (isAbortedBoundary.test(page)) {
            // the snapshot could not be computed, so the previous one remains the most recent
            retainedBytes -= producer.inProgressBytes;
            producer.inProgress = new ArrayList<>();
            producer.inProgressBytes = 0;
            return;
        }
        if (isBoundary.test(page)) {
            retainedBytes -= producer.completeBytes;
            producer.complete = producer.inProgress;
            producer.completeBytes = producer.inProgressBytes;
            producer.inProgress = new ArrayList<>();
            producer.inProgressBytes = 0;
            changed = true;
            return;
        }

        long size = retainedSize.applyAsLong(page);
        producer.inProgress.add(page);
        producer.inProgressBytes += size;
        retainedBytes += size;
    }

    /**
     * The pages received from the producer since its last boundary are its final result.
     */
    public void producerFinished(K producerKey)
    {
        checkState(!finished, "merger is finished");
        Producer<P> producer = producers.computeIfAbsent(producerKey, ignored -> new Producer<>());
        if (producer.finished) {
            return;
        }
        producer.finished = true;
        retainedBytes -= producer.completeBytes;
        producer.complete = producer.inProgress;
        producer.completeBytes = producer.inProgressBytes;
        producer.inProgress = new ArrayList<>();
        producer.inProgressBytes = 0;
        changed = true;
    }

    /**
     * Returns the pages of a new merged snapshot followed by the boundary, or an empty list when there is nothing new
     * or when the previous snapshot was produced too recently. Should be called only when the consumer is ready
     * for another snapshot, as every snapshot repeats the unchanged data of the previous one.
     */
    public List<P> pollSnapshot()
    {
        checkState(!finished, "merger is finished");
        if (!changed) {
            return ImmutableList.of();
        }
        long now = nanoTime.getAsLong();
        if (now - lastSnapshotNanos < minIntervalNanos) {
            return ImmutableList.of();
        }
        changed = false;
        lastSnapshotNanos = now;

        ImmutableList.Builder<P> snapshot = ImmutableList.builder();
        for (Producer<P> producer : producers.values()) {
            if (producer.complete != null) {
                snapshot.addAll(producer.complete);
            }
        }
        snapshot.add(boundary);
        return snapshot.build();
    }

    /**
     * Declares that all the producers are finished, and returns the final result.
     * The retained size is not affected, because the returned pages are still referenced by the caller.
     */
    public List<P> finish()
    {
        checkState(!finished, "merger is already finished");
        finished = true;

        ImmutableList.Builder<P> result = ImmutableList.builder();
        for (Producer<P> producer : producers.values()) {
            checkState(producer.finished, "producer is not finished");
            result.addAll(producer.complete);
        }
        producers.clear();
        return result.build();
    }

    public boolean isFinished()
    {
        return finished;
    }

    public long getRetainedBytes()
    {
        return retainedBytes;
    }

    private static class Producer<P>
    {
        // pages received since the last boundary
        private List<P> inProgress = new ArrayList<>();
        private long inProgressBytes;
        // the most recent complete snapshot, or the final result when finished
        private List<P> complete;
        private long completeBytes;
        private boolean finished;
    }
}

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

import org.testng.annotations.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestSnapshotMerger
{
    private static final String BOUNDARY = "|";
    private static final String ABORTED = "X";

    private final AtomicLong clock = new AtomicLong();

    private SnapshotMerger<String, String> createMerger(long minIntervalNanos)
    {
        clock.set(0);
        return new SnapshotMerger<>(
                page -> page.equals(BOUNDARY) || page.equals(ABORTED),
                page -> page.equals(ABORTED),
                BOUNDARY,
                String::length,
                minIntervalNanos,
                clock::get);
    }

    @Test
    public void testMergesMostRecentSnapshots()
    {
        SnapshotMerger<String, String> merger = createMerger(0);

        // nothing is complete yet
        merger.addPage("a", "a0");
        assertThat(merger.pollSnapshot()).isEmpty();

        merger.addPage("a", BOUNDARY);
        assertThat(merger.pollSnapshot()).containsExactly("a0", BOUNDARY);
        // nothing new
        assertThat(merger.pollSnapshot()).isEmpty();

        // a snapshot in progress is not visible
        merger.addPage("b", "b0");
        merger.addPage("a", "a1");
        assertThat(merger.pollSnapshot()).isEmpty();

        // the most recent complete snapshot of every producer
        merger.addPage("b", BOUNDARY);
        assertThat(merger.pollSnapshot()).containsExactly("a0", "b0", BOUNDARY);

        merger.addPage("a", "a1'");
        merger.addPage("a", BOUNDARY);
        assertThat(merger.pollSnapshot()).containsExactly("a1", "a1'", "b0", BOUNDARY);

        // an empty snapshot replaces the previous one
        merger.addPage("b", BOUNDARY);
        assertThat(merger.pollSnapshot()).containsExactly("a1", "a1'", BOUNDARY);

        // the final result of a finished producer is used for the following snapshots
        merger.addPage("a", "aF");
        merger.producerFinished("a");
        assertThat(merger.pollSnapshot()).containsExactly("aF", BOUNDARY);

        merger.addPage("b", "bF");
        merger.producerFinished("b");
        assertThat(merger.finish()).containsExactly("aF", "bF");
        assertThat(merger.isFinished()).isTrue();
    }

    @Test
    public void testAbortedSnapshotIsDropped()
    {
        SnapshotMerger<String, String> merger = createMerger(0);

        merger.addPage("a", "a0");
        merger.addPage("a", BOUNDARY);
        assertThat(merger.pollSnapshot()).containsExactly("a0", BOUNDARY);

        // the previous snapshot of the producer remains the most recent one
        merger.addPage("a", "garbage");
        merger.addPage("a", ABORTED);
        assertThat(merger.pollSnapshot()).isEmpty();
        assertThat(merger.getRetainedBytes()).isEqualTo(2);

        merger.addPage("b", "b0");
        merger.addPage("b", BOUNDARY);
        assertThat(merger.pollSnapshot()).containsExactly("a0", "b0", BOUNDARY);
    }

    @Test
    public void testStreamsWithoutSnapshots()
    {
        // regular streams are passed as they are when all the producers are finished
        SnapshotMerger<String, String> merger = createMerger(0);
        merger.addPage("a", "a0");
        merger.addPage("b", "b0");
        merger.addPage("a", "a1");
        assertThat(merger.pollSnapshot()).isEmpty();
        merger.producerFinished("b");
        merger.producerFinished("a");
        merger.producerFinished("c");
        assertThat(merger.finish()).containsExactly("a0", "a1", "b0");
    }

    @Test
    public void testFinishRequiresAllProducersFinished()
    {
        SnapshotMerger<String, String> merger = createMerger(0);
        merger.addPage("a", "a0");
        assertThatThrownBy(merger::finish).isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void testMinimumInterval()
    {
        SnapshotMerger<String, String> merger = createMerger(100);

        merger.addPage("a", "a0");
        merger.addPage("a", BOUNDARY);
        clock.set(50);
        assertThat(merger.pollSnapshot()).isEmpty();

        // the snapshots completed in the meantime are not lost
        merger.addPage("a", "a1");
        merger.addPage("a", BOUNDARY);
        clock.set(100);
        assertThat(merger.pollSnapshot()).containsExactly("a1", BOUNDARY);

        merger.addPage("a", "a2");
        merger.addPage("a", BOUNDARY);
        clock.set(150);
        assertThat(merger.pollSnapshot()).isEmpty();
        clock.set(200);
        assertThat(merger.pollSnapshot()).containsExactly("a2", BOUNDARY);
    }

    @Test
    public void testRetainedBytes()
    {
        SnapshotMerger<String, String> merger = createMerger(0);
        merger.addPage("a", "12345");
        assertThat(merger.getRetainedBytes()).isEqualTo(5);
        merger.addPage("a", BOUNDARY);
        merger.addPage("a", "123");
        // the complete snapshot and the one in progress
        assertThat(merger.getRetainedBytes()).isEqualTo(8);
        merger.addPage("a", BOUNDARY);
        assertThat(merger.getRetainedBytes()).isEqualTo(3);
        merger.addPage("a", "1");
        merger.producerFinished("a");
        assertThat(merger.getRetainedBytes()).isEqualTo(1);
    }
}

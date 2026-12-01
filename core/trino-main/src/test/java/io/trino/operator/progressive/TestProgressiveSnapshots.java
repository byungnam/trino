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
import io.airlift.units.Duration;
import io.trino.execution.buffer.PagesSerde;
import io.trino.execution.buffer.SerializedPage;
import io.trino.metadata.Metadata;
import io.trino.operator.AggregationOperator.AggregationOperatorFactory;
import io.trino.operator.DriverContext;
import io.trino.operator.LimitOperator.LimitOperatorFactory;
import io.trino.operator.Operator;
import io.trino.operator.OperatorContext;
import io.trino.operator.OperatorFactory;
import io.trino.operator.aggregation.InternalAggregationFunction;
import io.trino.operator.progressive.SnapshotReplayOperator.SnapshotReplayOperatorFactory;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.tree.QualifiedName;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.buffer.TestingPagesSerdeFactory.testingPagesSerde;
import static io.trino.metadata.MetadataManager.createTestMetadataManager;
import static io.trino.operator.progressive.SnapshotBoundary.SNAPSHOT_ABORTED;
import static io.trino.operator.progressive.SnapshotBoundary.SNAPSHOT_BOUNDARY;
import static io.trino.operator.progressive.SnapshotBoundary.isAbortedSnapshot;
import static io.trino.operator.progressive.SnapshotBoundary.isSnapshotBoundary;
import static io.trino.spi.StandardErrorCode.DIVISION_BY_ZERO;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.analyzer.TypeSignatureProvider.fromTypes;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Test(singleThreaded = true)
public class TestProgressiveSnapshots
{
    private static final Metadata METADATA = createTestMetadataManager();
    private static final InternalAggregationFunction LONG_SUM = METADATA.getAggregateFunctionImplementation(
            METADATA.resolveFunction(QualifiedName.of("sum"), fromTypes(BIGINT)));

    private static final Long ABORTED = Long.MIN_VALUE;

    private ExecutorService executor;
    private ScheduledExecutorService scheduledExecutor;

    @BeforeClass
    public void setUp()
    {
        executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
        scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));
    }

    @AfterClass(alwaysRun = true)
    public void tearDown()
    {
        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }

    @Test
    public void testBoundarySerialization()
    {
        PagesSerde serde = testingPagesSerde();
        try (PagesSerde.PagesSerdeContext context = serde.newContext()) {
            SerializedPage serialized = serde.serialize(context, SNAPSHOT_BOUNDARY);
            assertThat(serialized.isSnapshotBoundary()).isTrue();
            assertThat(isSnapshotBoundary(serde.deserialize(context, serialized))).isTrue();

            // a regular empty page is not a boundary
            Page emptyPage = new Page(0);
            SerializedPage aborted = serde.serialize(context, SNAPSHOT_ABORTED);
            assertThat(aborted.isSnapshotBoundary()).isTrue();
            assertThat(aborted.isSnapshotAborted()).isTrue();
            assertThat(serialized.isSnapshotAborted()).isFalse();
            assertThat(isAbortedSnapshot(serde.deserialize(context, aborted))).isTrue();
            assertThat(isAbortedSnapshot(serde.deserialize(context, serialized))).isFalse();

            assertThat(serde.serialize(context, emptyPage).isSnapshotBoundary()).isFalse();
            assertThat(isSnapshotBoundary(serde.deserialize(context, serde.serialize(context, emptyPage)))).isFalse();
        }
    }

    @Test
    public void testAggregationSnapshots()
            throws Exception
    {
        List<Page> input = rowPagesBuilder(BIGINT)
                .addSequencePage(10, 1)
                .addSequencePage(10, 11)
                .build();

        try (Operator operator = sumFactory(Optional.of(new Duration(0, NANOSECONDS))).createOperator(createDriverContext())) {
            // no input, no snapshot
            assertThat(operator.getOutput()).isNull();

            operator.addInput(input.get(0));
            assertThat(operator.needsInput()).isTrue();
            assertThat(getOnlyLong(operator.getOutput())).isEqualTo(55);
            // input is not accepted in the middle of a snapshot
            assertThat(operator.needsInput()).isFalse();
            assertThat(isSnapshotBoundary(operator.getOutput())).isTrue();

            // no new input, no new snapshot
            assertThat(operator.getOutput()).isNull();
            assertThat(operator.needsInput()).isTrue();

            // the snapshot did not disturb the aggregation
            operator.addInput(input.get(1));
            assertThat(getOnlyLong(operator.getOutput())).isEqualTo(210);
            assertThat(isSnapshotBoundary(operator.getOutput())).isTrue();

            // the final result is not followed by a boundary
            operator.finish();
            assertThat(getOnlyLong(operator.getOutput())).isEqualTo(210);
            assertThat(operator.isFinished()).isTrue();
        }
    }

    @Test
    public void testNoSnapshotBeforeInterval()
            throws Exception
    {
        List<Page> input = rowPagesBuilder(BIGINT).addSequencePage(10, 1).build();

        try (Operator operator = sumFactory(Optional.of(new Duration(1, DAYS))).createOperator(createDriverContext())) {
            operator.addInput(input.get(0));
            assertThat(operator.getOutput()).isNull();
            operator.finish();
            assertThat(getOnlyLong(operator.getOutput())).isEqualTo(55);
            assertThat(operator.isFinished()).isTrue();
        }
    }

    @Test
    public void testReplayAggregation()
            throws Exception
    {
        // each snapshot is aggregated separately
        OperatorFactory factory = new SnapshotReplayOperatorFactory(sumFactory(Optional.empty()));
        DriverContext driverContext = createDriverContext();
        Operator operator = factory.createOperator(driverContext);
        factory.noMoreOperators();
        assertThat(operator.acceptsSnapshotBoundary()).isTrue();

        List<Page> input = rowPagesBuilder(BIGINT)
                .addSequencePage(10, 1)
                .addSequencePage(10, 11)
                .addSequencePage(10, 21)
                .build();

        operator.addInput(input.get(0));
        operator.addInput(input.get(1));
        assertThat(operator.getOutput()).isNull();
        operator.addInput(SNAPSHOT_BOUNDARY);
        assertThat(operator.needsInput()).isFalse();
        assertThat(drain(operator)).containsExactly(210L, null);

        operator.addInput(input.get(2));
        operator.addInput(SNAPSHOT_BOUNDARY);
        assertThat(drain(operator)).containsExactly(255L, null);

        operator.addInput(input.get(0));
        assertThat(operator.isFinished()).isFalse();
        operator.finish();
        assertThat(drain(operator)).containsExactly(55L);
        assertThat(operator.isFinished()).isTrue();

        operator.close();
        // only the operator processing the last snapshot is still registered
        assertThat(driverContext.getOperatorContexts()).hasSize(1);
    }

    @Test
    public void testReplayOperatorFinishingEarly()
            throws Exception
    {
        // LIMIT finishes before the end of the input, but the remaining snapshots must still be processed
        OperatorFactory factory = new SnapshotReplayOperatorFactory(new LimitOperatorFactory(0, new PlanNodeId("test"), 3));
        Operator operator = factory.createOperator(createDriverContext());

        List<Page> input = rowPagesBuilder(BIGINT)
                .addSequencePage(2, 1)
                .addSequencePage(2, 3)
                .addSequencePage(2, 5)
                .build();

        List<Long> output = new ArrayList<>();
        for (Page page : input) {
            assertThat(operator.needsInput()).isTrue();
            operator.addInput(page);
            output.addAll(drain(operator));
        }
        assertThat(output).containsExactly(1L, 2L, 3L);
        assertThat(operator.isFinished()).isFalse();

        operator.addInput(SNAPSHOT_BOUNDARY);
        assertThat(drain(operator)).containsExactly((Long) null);

        operator.addInput(input.get(2));
        operator.finish();
        assertThat(drain(operator)).containsExactly(5L, 6L);
        assertThat(operator.isFinished()).isTrue();
        operator.close();
    }

    @Test
    public void testFailureOfPartialSnapshotIsContained()
            throws Exception
    {
        OperatorFactory factory = new SnapshotReplayOperatorFactory(new FailingOnZeroOperatorFactory());
        Operator operator = factory.createOperator(createDriverContext());

        Page zero = rowPagesBuilder(BIGINT).addSequencePage(1, 0).build().get(0);
        Page seven = rowPagesBuilder(BIGINT).addSequencePage(1, 7).build().get(0);

        // the snapshot fails after some of its output was produced
        operator.addInput(seven);
        assertThat(drain(operator)).containsExactly(7L);
        operator.addInput(zero);
        // the rest of the failed snapshot is dropped
        assertThat(operator.needsInput()).isTrue();
        operator.addInput(seven);
        assertThat(drain(operator)).isEmpty();
        operator.addInput(SNAPSHOT_BOUNDARY);
        assertThat(operator.needsInput()).isFalse();
        assertThat(drain(operator)).containsExactly(ABORTED);

        // the following snapshots are not affected
        operator.addInput(seven);
        operator.addInput(SNAPSHOT_BOUNDARY);
        assertThat(drain(operator)).containsExactly(7L, null);

        // a snapshot that failed upstream is dropped, including what was not output yet
        operator.addInput(seven);
        operator.addInput(SNAPSHOT_ABORTED);
        assertThat(drain(operator)).containsExactly(ABORTED);

        operator.addInput(seven);
        operator.finish();
        assertThat(drain(operator)).containsExactly(7L);
        assertThat(operator.isFinished()).isTrue();
        operator.close();
    }

    @Test
    public void testFailureOfFinalResultFailsQuery()
            throws Exception
    {
        OperatorFactory factory = new SnapshotReplayOperatorFactory(new FailingOnZeroOperatorFactory());
        Operator operator = factory.createOperator(createDriverContext());

        Page zero = rowPagesBuilder(BIGINT).addSequencePage(1, 0).build().get(0);

        operator.addInput(zero);
        operator.addInput(SNAPSHOT_BOUNDARY);
        assertThat(drain(operator)).containsExactly(ABORTED);

        // no boundary follows, so this is the final result
        operator.addInput(zero);
        assertThatThrownBy(operator::finish)
                .isInstanceOf(TrinoException.class)
                .hasMessage("Division by zero");
        operator.close();
    }

    private static class FailingOnZeroOperatorFactory
            implements OperatorFactory
    {
        @Override
        public Operator createOperator(DriverContext driverContext)
        {
            OperatorContext operatorContext = driverContext.addOperatorContext(0, new PlanNodeId("test"), "FailingOnZero");
            return new Operator()
            {
                private Page page;
                private boolean finishing;

                @Override
                public OperatorContext getOperatorContext()
                {
                    return operatorContext;
                }

                @Override
                public boolean needsInput()
                {
                    return !finishing && page == null;
                }

                @Override
                public void addInput(Page page)
                {
                    if (BIGINT.getLong(page.getBlock(0), 0) == 0) {
                        throw new TrinoException(DIVISION_BY_ZERO, "Division by zero");
                    }
                    this.page = page;
                }

                @Override
                public Page getOutput()
                {
                    Page result = page;
                    page = null;
                    return result;
                }

                @Override
                public void finish()
                {
                    finishing = true;
                }

                @Override
                public boolean isFinished()
                {
                    return finishing && page == null;
                }
            };
        }

        @Override
        public void noMoreOperators() {}

        @Override
        public OperatorFactory duplicate()
        {
            return new FailingOnZeroOperatorFactory();
        }
    }

    private static OperatorFactory sumFactory(Optional<Duration> snapshotInterval)
    {
        AggregationOperatorFactory factory = new AggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                Step.SINGLE,
                ImmutableList.of(LONG_SUM.bind(ImmutableList.of(0), Optional.empty())),
                false);
        snapshotInterval.ifPresent(factory::withProgressiveSnapshots);
        return factory;
    }

    private DriverContext createDriverContext()
    {
        return createTaskContext(executor, scheduledExecutor, TEST_SESSION)
                .addPipelineContext(0, true, true, false)
                .addDriverContext();
    }

    private static long getOnlyLong(Page page)
    {
        assertThat(page).isNotNull();
        assertThat(page.getPositionCount()).isEqualTo(1);
        return BIGINT.getLong(page.getBlock(0), 0);
    }

    /**
     * Returns the values of the first channel of the available output. A snapshot boundary is represented by null,
     * and the boundary of an aborted snapshot by {@link #ABORTED}.
     */
    private static List<Long> drain(Operator operator)
    {
        List<Long> values = new ArrayList<>();
        while (true) {
            Page page = operator.getOutput();
            if (page == null) {
                return values;
            }
            if (isAbortedSnapshot(page)) {
                values.add(ABORTED);
                continue;
            }
            if (isSnapshotBoundary(page)) {
                values.add(null);
                continue;
            }
            for (int position = 0; position < page.getPositionCount(); position++) {
                values.add(BIGINT.getLong(page.getBlock(0), position));
            }
        }
    }
}

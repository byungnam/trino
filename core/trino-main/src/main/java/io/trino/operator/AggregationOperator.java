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
package io.trino.operator;

import com.google.common.collect.ImmutableList;
import io.airlift.units.Duration;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.aggregation.AccumulatorFactory;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.operator.progressive.SnapshotBoundary.SNAPSHOT_BOUNDARY;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * Group input data and produce a single block for each sequence of identical values.
 */
public class AggregationOperator
        implements Operator
{
    public static class AggregationOperatorFactory
            implements OperatorFactory
    {
        private final int operatorId;
        private final PlanNodeId planNodeId;
        private final Step step;
        private final List<AccumulatorFactory> accumulatorFactories;
        private final boolean useSystemMemory;
        private Optional<Duration> progressiveSnapshotInterval = Optional.empty();
        private boolean closed;

        public AggregationOperatorFactory(int operatorId, PlanNodeId planNodeId, Step step, List<AccumulatorFactory> accumulatorFactories, boolean useSystemMemory)
        {
            this.operatorId = operatorId;
            this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
            this.step = step;
            this.accumulatorFactories = ImmutableList.copyOf(accumulatorFactories);
            this.useSystemMemory = useSystemMemory;
        }

        /**
         * Makes operators created by this factory periodically emit a snapshot of the current
         * aggregation result (followed by a snapshot boundary) while input is still being consumed.
         * Must be called before the first operator is created.
         */
        public AggregationOperatorFactory withProgressiveSnapshots(Duration snapshotInterval)
        {
            checkArgument(!step.isOutputPartial(), "progressive snapshots are supported only for the final aggregation step");
            this.progressiveSnapshotInterval = Optional.of(requireNonNull(snapshotInterval, "snapshotInterval is null"));
            return this;
        }

        @Override
        public Operator createOperator(DriverContext driverContext)
        {
            checkState(!closed, "Factory is already closed");
            OperatorContext operatorContext = driverContext.addOperatorContext(operatorId, planNodeId, AggregationOperator.class.getSimpleName());
            AggregationOperator operator = new AggregationOperator(operatorContext, step, accumulatorFactories, useSystemMemory);
            progressiveSnapshotInterval.ifPresent(interval -> operator.snapshotIntervalNanos = OptionalLong.of(interval.roundTo(NANOSECONDS)));
            return operator;
        }

        @Override
        public void noMoreOperators()
        {
            closed = true;
        }

        @Override
        public OperatorFactory duplicate()
        {
            AggregationOperatorFactory duplicate = new AggregationOperatorFactory(operatorId, planNodeId, step, accumulatorFactories, useSystemMemory);
            progressiveSnapshotInterval.ifPresent(duplicate::withProgressiveSnapshots);
            return duplicate;
        }
    }

    private enum State
    {
        NEEDS_INPUT,
        HAS_OUTPUT,
        FINISHED
    }

    private final OperatorContext operatorContext;
    private final LocalMemoryContext systemMemoryContext;
    private final LocalMemoryContext userMemoryContext;
    private final List<Aggregator> aggregates;
    private final boolean useSystemMemory;

    private State state = State.NEEDS_INPUT;

    // progressive execution
    private OptionalLong snapshotIntervalNanos = OptionalLong.empty();
    private long lastSnapshotNanos = System.nanoTime();
    private boolean inputSinceLastSnapshot;
    private boolean snapshotBoundaryPending;

    public AggregationOperator(OperatorContext operatorContext, Step step, List<AccumulatorFactory> accumulatorFactories, boolean useSystemMemory)
    {
        this.operatorContext = requireNonNull(operatorContext, "operatorContext is null");
        this.systemMemoryContext = operatorContext.newLocalSystemMemoryContext(AggregationOperator.class.getSimpleName());
        this.userMemoryContext = operatorContext.localUserMemoryContext();
        this.useSystemMemory = useSystemMemory;

        requireNonNull(step, "step is null");

        // wrapper each function with an aggregator
        requireNonNull(accumulatorFactories, "accumulatorFactories is null");
        ImmutableList.Builder<Aggregator> builder = ImmutableList.builder();
        for (AccumulatorFactory accumulatorFactory : accumulatorFactories) {
            builder.add(new Aggregator(accumulatorFactory, step));
        }
        aggregates = builder.build();
    }

    @Override
    public OperatorContext getOperatorContext()
    {
        return operatorContext;
    }

    @Override
    public void finish()
    {
        if (state == State.NEEDS_INPUT) {
            state = State.HAS_OUTPUT;
        }
    }

    @Override
    public void close()
    {
        userMemoryContext.setBytes(0);
        systemMemoryContext.close();
    }

    @Override
    public boolean isFinished()
    {
        return state == State.FINISHED;
    }

    @Override
    public boolean needsInput()
    {
        return state == State.NEEDS_INPUT && !snapshotBoundaryPending;
    }

    @Override
    public void addInput(Page page)
    {
        checkState(needsInput(), "Operator is already finishing");
        requireNonNull(page, "page is null");
        inputSinceLastSnapshot = true;

        long memorySize = 0;
        for (Aggregator aggregate : aggregates) {
            aggregate.processPage(page);
            memorySize += aggregate.getEstimatedSize();
        }
        if (useSystemMemory) {
            systemMemoryContext.setBytes(memorySize);
        }
        else {
            userMemoryContext.setBytes(memorySize);
        }
    }

    @Override
    public Page getOutput()
    {
        if (snapshotBoundaryPending) {
            // the snapshot is complete; whatever is produced from now on replaces it
            snapshotBoundaryPending = false;
            return SNAPSHOT_BOUNDARY;
        }

        if (state == State.NEEDS_INPUT && shouldEmitSnapshot()) {
            // progressive execution: output the current state of the aggregation, but keep aggregating
            inputSinceLastSnapshot = false;
            lastSnapshotNanos = System.nanoTime();
            snapshotBoundaryPending = true;
            return evaluate(true);
        }

        if (state != State.HAS_OUTPUT) {
            return null;
        }

        state = State.FINISHED;
        return evaluate(false);
    }

    private boolean shouldEmitSnapshot()
    {
        return snapshotIntervalNanos.isPresent() &&
                inputSinceLastSnapshot &&
                System.nanoTime() - lastSnapshotNanos >= snapshotIntervalNanos.getAsLong();
    }

    private Page evaluate(boolean snapshot)
    {
        // project results into output blocks
        List<Type> types = aggregates.stream().map(Aggregator::getType).collect(toImmutableList());

        // output page is constructed rarely,
        // so a new PageBuilder is constructed (instead of using PageBuilder.reset)
        PageBuilder pageBuilder = new PageBuilder(1, types);

        pageBuilder.declarePosition();
        for (int i = 0; i < aggregates.size(); i++) {
            Aggregator aggregator = aggregates.get(i);
            BlockBuilder blockBuilder = pageBuilder.getBlockBuilder(i);
            if (snapshot) {
                aggregator.evaluateSnapshot(blockBuilder);
            }
            else {
                aggregator.evaluate(blockBuilder);
            }
        }

        return pageBuilder.build();
    }
}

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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableSet;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TopNNode;

import java.util.Optional;
import java.util.Set;

import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static java.util.Objects.requireNonNull;

/**
 * Decides which part of a plan is executed progressively.
 * <p>
 * Progressive execution has a single <i>snapshot source</i>: an aggregation that periodically outputs
 * its current result while it is still consuming input. Everything between the snapshot source and
 * the query output (the <i>progressive region</i>) is re-evaluated for every snapshot. Everything below
 * the snapshot source runs as usual.
 * <p>
 * The region must be a linear chain of nodes that can be re-evaluated for partial input and it must
 * be executed as a single stream (one task, one driver), so that snapshots are never interleaved.
 * The analysis is purely structural, so it gives consistent answers when applied to the logical plan
 * (by the optimizers that make the region single-stream) and to the plan fragment (by the local
 * execution planner that instantiates the progressive operators).
 */
public final class ProgressiveExecutionAnalyzer
{
    private ProgressiveExecutionAnalyzer() {}

    public static Optional<ProgressiveRegion> analyze(PlanNode root)
    {
        requireNonNull(root, "root is null");
        if (!(root instanceof OutputNode)) {
            // only plans that return rows to the client can be progressive
            return Optional.empty();
        }

        ImmutableSet.Builder<PlanNodeId> visited = ImmutableSet.builder();
        Optional<ProgressiveRegion> result = Optional.empty();

        PlanNode node = root;
        while (isReplayable(node)) {
            if (node instanceof AggregationNode && isSnapshotSource((AggregationNode) node)) {
                // prefer the aggregation closest to the data, as everything below the source is blocking
                result = Optional.of(new ProgressiveRegion(node.getId(), visited.build()));
            }
            visited.add(node.getId());
            node = node.getSources().get(0);
        }
        return result;
    }

    /**
     * Can the node be evaluated repeatedly, once for every snapshot of its input?
     */
    private static boolean isReplayable(PlanNode node)
    {
        if (node instanceof OutputNode ||
                node instanceof ProjectNode ||
                node instanceof FilterNode ||
                node instanceof TopNNode ||
                node instanceof SortNode ||
                node instanceof DistinctLimitNode) {
            return true;
        }
        if (node instanceof LimitNode) {
            return !((LimitNode) node).isWithTies();
        }
        if (node instanceof AggregationNode) {
            AggregationNode aggregation = (AggregationNode) node;
            return isFinalStep(aggregation) && !hasMixedGroupingSets(aggregation);
        }
        return false;
    }

    /**
     * Can the aggregation output its current result without disturbing its state?
     */
    private static boolean isSnapshotSource(AggregationNode node)
    {
        return isFinalStep(node) &&
                !hasMixedGroupingSets(node) &&
                !node.isStreamable() &&
                !node.hasOrderings() &&
                node.getAggregations().values().stream().noneMatch(AggregationNode.Aggregation::isDistinct);
    }

    private static boolean isFinalStep(AggregationNode node)
    {
        return node.getStep() == SINGLE || node.getStep() == FINAL;
    }

    private static boolean hasMixedGroupingSets(AggregationNode node)
    {
        return node.hasEmptyGroupingSet() && node.hasNonEmptyGroupingSet();
    }

    public static final class ProgressiveRegion
    {
        private final PlanNodeId snapshotSource;
        private final Set<PlanNodeId> replayedNodes;

        private ProgressiveRegion(PlanNodeId snapshotSource, Set<PlanNodeId> replayedNodes)
        {
            this.snapshotSource = requireNonNull(snapshotSource, "snapshotSource is null");
            this.replayedNodes = ImmutableSet.copyOf(requireNonNull(replayedNodes, "replayedNodes is null"));
        }

        /**
         * The aggregation that produces snapshots.
         */
        public PlanNodeId getSnapshotSource()
        {
            return snapshotSource;
        }

        /**
         * Nodes between the snapshot source (exclusive) and the plan root (inclusive).
         */
        public Set<PlanNodeId> getReplayedNodes()
        {
            return replayedNodes;
        }

        public boolean contains(PlanNodeId id)
        {
            return snapshotSource.equals(id) || replayedNodes.contains(id);
        }
    }
}

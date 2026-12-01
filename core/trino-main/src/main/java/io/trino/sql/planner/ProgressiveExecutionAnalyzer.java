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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;

import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.JoinNode.Type.INNER;
import static io.trino.sql.planner.plan.JoinNode.Type.LEFT;
import static java.util.Objects.requireNonNull;

/**
 * Decides which part of a plan is executed progressively.
 * <p>
 * Progressive execution has a single <i>snapshot source</i>: an aggregation that periodically outputs
 * its current result while it is still consuming input. Everything between the snapshot source and
 * the query output (the <i>progressive region</i>) is re-evaluated for every snapshot. Everything below
 * the snapshot source runs as usual.
 * <p>
 * The region must be a chain of nodes that can be re-evaluated for partial input. The snapshot source,
 * and the nodes directly above it, are executed in parallel by multiple drivers and tasks, each of them producing
 * its own stream of snapshots. These streams are merged by gathering exchanges
 * (see {@link io.trino.operator.progressive.SnapshotMerger}), which are the only exchanges allowed in the region.
 * A join can be a part of the region when the snapshots are its probe side: every snapshot is
 * then joined with the complete build side, which is computed as usual.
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
                node instanceof DistinctLimitNode ||
                node instanceof WindowNode ||
                node instanceof RowNumberNode ||
                node instanceof TopNRankingNode ||
                node instanceof MarkDistinctNode ||
                node instanceof UnnestNode ||
                node instanceof AssignUniqueId ||
                node instanceof EnforceSingleRowNode) {
            return true;
        }
        if (node instanceof ExchangeNode) {
            // A gathering exchange merges the snapshot streams of its producers into a single stream.
            // Other exchanges would have to split snapshots, and a merging exchange would have to order them.
            ExchangeNode exchange = (ExchangeNode) node;
            return exchange.getType() == GATHER && exchange.getSources().size() == 1 && exchange.getOrderingScheme().isEmpty();
        }
        if (node instanceof JoinNode) {
            // The snapshots are joined, as the probe side, with the complete build side.
            // The region continues in the first source of the node, which is the probe side.
            return isProbeReplayable(((JoinNode) node).getType());
        }
        if (node instanceof LimitNode) {
            return !((LimitNode) node).isWithTies();
        }
        if (node instanceof AggregationNode) {
            // a partial aggregation is evaluated for every snapshot by each producer, and the final one after their snapshots are merged
            return !hasMixedGroupingSets((AggregationNode) node);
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

    /**
     * A join can be evaluated for every snapshot of its probe side when it does not output
     * the unmatched rows of the build side, because these are produced by a separate pipeline
     * after all the probe side rows are processed.
     */
    private static boolean isProbeReplayable(JoinNode.Type type)
    {
        return type == INNER || type == LEFT;
    }

    /**
     * Makes the side of a join that contains a snapshot source the probe side, when the other side
     * is small enough to be the build side. Without this, a join of an aggregation with a bigger table
     * would not be executed progressively, as the planner makes the smaller side the build side.
     *
     * @param isSmall tells whether the result of a plan is known to be small enough to be the build side of a join
     */
    public static PlanNode orientJoins(PlanNode root, Predicate<PlanNode> isSmall)
    {
        requireNonNull(root, "root is null");
        requireNonNull(isSmall, "isSmall is null");
        if (!(root instanceof OutputNode)) {
            return root;
        }
        return orientJoins(root, isSmall, true).orElse(root);
    }

    /**
     * Returns the rewritten plan if a snapshot source is reachable in it.
     */
    private static Optional<PlanNode> orientJoins(PlanNode node, Predicate<PlanNode> isSmall, boolean allowFlip)
    {
        if (node instanceof JoinNode) {
            JoinNode join = (JoinNode) node;
            if (isProbeReplayable(join.getType())) {
                Optional<PlanNode> left = orientJoins(join.getLeft(), isSmall, allowFlip);
                if (left.isPresent()) {
                    return Optional.of(join.replaceChildren(ImmutableList.of(left.get(), join.getRight())));
                }
            }
            JoinNode flipped = join.flipChildren();
            if (allowFlip && isProbeReplayable(flipped.getType()) && isSmall.test(flipped.getRight())) {
                Optional<PlanNode> left = orientJoins(flipped.getLeft(), isSmall, allowFlip);
                if (left.isPresent()) {
                    return Optional.of(flipped.replaceChildren(ImmutableList.of(left.get(), flipped.getRight())));
                }
            }
            return Optional.empty();
        }

        if (!isReplayable(node)) {
            return Optional.empty();
        }
        PlanNode source = node.getSources().get(0);
        Optional<PlanNode> rewrittenSource = orientJoins(source, isSmall, allowFlip);
        if (rewrittenSource.isPresent()) {
            if (rewrittenSource.get() == source) {
                return Optional.of(node);
            }
            return Optional.of(node.replaceChildren(ImmutableList.of(rewrittenSource.get())));
        }
        if (node instanceof AggregationNode && isSnapshotSource((AggregationNode) node)) {
            return Optional.of(node);
        }
        return Optional.empty();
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

        @JsonCreator
        public ProgressiveRegion(
                @JsonProperty("snapshotSource") PlanNodeId snapshotSource,
                @JsonProperty("replayedNodes") Set<PlanNodeId> replayedNodes)
        {
            this.snapshotSource = requireNonNull(snapshotSource, "snapshotSource is null");
            this.replayedNodes = ImmutableSet.copyOf(requireNonNull(replayedNodes, "replayedNodes is null"));
        }

        /**
         * The aggregation that produces snapshots.
         */
        @JsonProperty
        public PlanNodeId getSnapshotSource()
        {
            return snapshotSource;
        }

        /**
         * Nodes between the snapshot source (exclusive) and the plan root (inclusive).
         */
        @JsonProperty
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

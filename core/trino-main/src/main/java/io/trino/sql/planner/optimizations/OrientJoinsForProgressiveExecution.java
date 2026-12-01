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
package io.trino.sql.planner.optimizations;

import io.trino.Session;
import io.trino.cost.CachingStatsProvider;
import io.trino.cost.StatsCalculator;
import io.trino.cost.StatsProvider;
import io.trino.execution.warnings.WarningCollector;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.ProgressiveExecutionAnalyzer;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.TypeProvider;
import io.trino.sql.planner.plan.PlanNode;

import static io.trino.SystemSessionProperties.getJoinMaxBroadcastTableSize;
import static io.trino.SystemSessionProperties.isProgressiveExecutionEnabled;
import static java.util.Objects.requireNonNull;

/**
 * Progressive execution can evaluate a join for every snapshot only when the snapshots are the probe side
 * of the join. The planner makes the smaller side of a join the build side, which is typically the side with
 * the aggregation. This optimizer swaps the sides of such joins, as long as the other side is known to be small.
 * <p>
 * Must run before {@link AddExchanges}.
 */
public class OrientJoinsForProgressiveExecution
        implements PlanOptimizer
{
    private final StatsCalculator statsCalculator;

    public OrientJoinsForProgressiveExecution(StatsCalculator statsCalculator)
    {
        this.statsCalculator = requireNonNull(statsCalculator, "statsCalculator is null");
    }

    @Override
    public PlanNode optimize(PlanNode plan, Session session, TypeProvider types, SymbolAllocator symbolAllocator, PlanNodeIdAllocator idAllocator, WarningCollector warningCollector)
    {
        if (!isProgressiveExecutionEnabled(session)) {
            return plan;
        }

        StatsProvider statsProvider = new CachingStatsProvider(statsCalculator, session, types);
        double maxBuildSideSize = getJoinMaxBroadcastTableSize(session).toBytes();
        return ProgressiveExecutionAnalyzer.orientJoins(plan, node -> {
            double size = statsProvider.getStats(node).getOutputSizeInBytes(node.getOutputSymbols(), types);
            // the size is NaN when it is not known
            return size <= maxBuildSideSize;
        });
    }
}

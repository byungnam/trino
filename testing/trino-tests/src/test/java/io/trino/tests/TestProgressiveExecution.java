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
package io.trino.tests;

import com.google.common.collect.ImmutableList;
import io.trino.Session;
import io.trino.client.QueryData;
import io.trino.client.QueryStatusInfo;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.AbstractTestingTrinoClient;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import io.trino.testing.ResultsSession;
import io.trino.tests.tpch.TpchQueryRunnerBuilder;
import org.intellij.lang.annotations.Language;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.SystemSessionProperties.PROGRESSIVE_EXECUTION_ENABLED;
import static io.trino.SystemSessionProperties.PROGRESSIVE_SNAPSHOT_INTERVAL;
import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

// a query that is stuck must not block the build
@Test(singleThreaded = true, timeOut = 15 * 60 * 1000)
public class TestProgressiveExecution
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return TpchQueryRunnerBuilder.builder().build();
    }

    private static final AtomicInteger failedSnapshots = new AtomicInteger();

    private Session progressiveSession()
    {
        return Session.builder(getSession())
                .setSystemProperty(PROGRESSIVE_EXECUTION_ENABLED, "true")
                .setSystemProperty(PROGRESSIVE_SNAPSHOT_INTERVAL, "1ms")
                .build();
    }

    @Test
    public void testFinalResultIsUnchanged()
    {
        assertProgressive("SELECT count(*), sum(extendedprice), min(shipdate), avg(quantity) FROM tpch.sf1.lineitem", false);
        assertProgressive("SELECT returnflag, linestatus, count(*), sum(quantity), avg(discount) FROM tpch.sf1.lineitem GROUP BY returnflag, linestatus", false);
        assertProgressive("SELECT orderkey % 1000, count(*), sum(extendedprice) FROM tpch.sf1.lineitem GROUP BY 1", false);
    }

    @Test
    public void testDownstreamOperators()
    {
        // every operator between the aggregation and the output is re-evaluated for each snapshot
        assertProgressive("SELECT shipmode, count(*) c FROM tpch.sf1.lineitem GROUP BY shipmode HAVING count(*) > 100", false);
        assertProgressive("SELECT shipmode, count(*) * 2 + 1 c FROM tpch.sf1.lineitem GROUP BY shipmode ORDER BY c DESC, shipmode", true);
        assertProgressive("SELECT orderkey % 1000 k, sum(quantity) q FROM tpch.sf1.lineitem GROUP BY 1 ORDER BY q DESC, k LIMIT 10", true);
        assertProgressive("SELECT count(*) FROM (SELECT orderkey % 1000 k, sum(quantity) q FROM tpch.sf1.lineitem GROUP BY 1) WHERE q > 0", false);
        assertProgressive("SELECT max(c), min(c) FROM (SELECT shipmode, count(*) c FROM tpch.sf1.lineitem GROUP BY shipmode)", false);
        assertProgressive(
                "SELECT n.name, count(*) c FROM tpch.sf1.orders o JOIN tpch.sf1.customer cu ON o.custkey = cu.custkey JOIN tpch.tiny.nation n ON cu.nationkey = n.nationkey GROUP BY n.name ORDER BY c DESC, n.name LIMIT 5",
                true);
    }

    @Test
    public void testFinalAggregationIsDistributed()
    {
        // The aggregation producing snapshots runs in all the tasks of a hash partitioned stage, as usual.
        // The snapshot streams of the tasks are merged by the gathering exchange above it.
        assertThat(fragmentOfFinalAggregation("SELECT custkey, count(*) FROM tpch.sf1.orders GROUP BY custkey"))
                .contains("[HASH]");
        // partial TopN is evaluated for every snapshot in the tasks of the aggregation
        assertThat(fragmentOfFinalAggregation("SELECT custkey, count(*) c FROM tpch.sf1.orders GROUP BY custkey ORDER BY c DESC, custkey LIMIT 10"))
                .contains("[HASH]")
                .contains("TopNPartial");

        assertProgressiveWithPartialResults("SELECT custkey, count(*) c FROM tpch.sf1.orders GROUP BY custkey ORDER BY c DESC, custkey LIMIT 10", true);
        assertProgressiveWithPartialResults("SELECT orderkey % 100000 k, count(*) c, sum(CAST(quantity AS decimal(12, 2))) q FROM tpch.sf1.lineitem GROUP BY 1", false);
        // aggregation of the merged snapshots: its partial step is evaluated in the tasks of the snapshot source
        assertProgressiveWithPartialResults(
                "SELECT c, count(*) FROM (SELECT custkey, count(*) c FROM tpch.sf1.orders GROUP BY custkey) GROUP BY c",
                false);
    }

    private String fragmentOfFinalAggregation(@Language("SQL") String sql)
    {
        String plan = (String) computeActual(progressiveSession(), "EXPLAIN (TYPE DISTRIBUTED) " + sql).getOnlyValue();
        return Arrays.stream(plan.split("(?m)^Fragment "))
                .filter(fragment -> fragment.contains("Aggregate(FINAL)"))
                .reduce((first, second) -> second)
                .orElseThrow(() -> new AssertionError("no final aggregation in plan:\n" + plan));
    }

    @Test
    public void testAggregateFunctions()
    {
        // snapshots must not disturb the state of any kind of accumulator
        assertProgressiveWithPartialResults(
                "SELECT " +
                        "count(*), count(comment), count_if(quantity > 25), " +
                        "sum(orderkey), sum(CAST(quantity AS decimal(12, 2))), avg(partkey), " +
                        "min(shipdate), max(shipdate), min(comment), max(comment), " +
                        "bool_and(quantity > 0), bool_or(quantity > 49), every(linenumber < 8), " +
                        "approx_distinct(suppkey), cardinality(approx_set(orderkey)), arbitrary(1), " +
                        "min_by(comment, orderkey * 10 + linenumber), max_by(comment, orderkey * 10 + linenumber), " +
                        "checksum(orderkey), bitwise_and_agg(linenumber), bitwise_or_agg(linenumber), " +
                        "round(stddev(quantity), 4), round(variance(quantity), 4), round(corr(quantity, extendedprice), 6), " +
                        "round(geometric_mean(quantity), 6), round(regr_slope(extendedprice, quantity), 4), " +
                        "approx_percentile(linenumber, 0.5), max(orderkey, 3), min(orderkey, 3) " +
                        "FROM tpch.sf1.lineitem",
                false);
        assertProgressiveWithPartialResults(
                "SELECT returnflag, linestatus, " +
                        "count(*), count(*) FILTER (WHERE quantity > 25), sum(orderkey), avg(partkey), " +
                        "min(shipdate), max(comment), approx_distinct(suppkey), " +
                        "histogram(linenumber), map_agg(linenumber, linenumber), " +
                        "array_sort(array_agg(orderkey) FILTER (WHERE orderkey < 100)), " +
                        "max_by(comment, orderkey * 10 + linenumber), round(stddev(quantity), 4), " +
                        "approx_percentile(linenumber, 0.9), max(orderkey, 3) " +
                        "FROM tpch.sf1.lineitem GROUP BY returnflag, linestatus",
                false);
        // many groups
        assertProgressiveWithPartialResults(
                "SELECT custkey, count(*), sum(CAST(totalprice AS decimal(12, 2))), min(orderdate), max(orderpriority), array_sort(array_agg(orderkey)) " +
                        "FROM tpch.sf1.orders GROUP BY custkey",
                false);
        // SELECT DISTINCT is an aggregation
        assertProgressiveWithPartialResults("SELECT DISTINCT shipmode, shipinstruct FROM tpch.sf1.lineitem", false);
        // single DISTINCT aggregation is planned as two aggregations
        assertProgressiveWithPartialResults("SELECT count(DISTINCT suppkey) FROM tpch.sf1.lineitem", false);
    }

    @Test
    public void testJoinAfterAggregation()
    {
        @Language("SQL") String ordersPerCustomer = "(SELECT custkey, count(*) c, sum(CAST(totalprice AS decimal(12, 2))) total FROM tpch.sf1.orders GROUP BY custkey)";
        @Language("SQL") String ordersPerNation = "(SELECT cu.nationkey, count(*) c FROM tpch.sf1.orders o JOIN tpch.sf1.customer cu ON o.custkey = cu.custkey GROUP BY cu.nationkey)";

        // every snapshot of the aggregation is joined with the complete other side of the join
        assertProgressiveWithPartialResults(
                "SELECT n.name, t.c FROM " + ordersPerNation + " t JOIN tpch.tiny.nation n ON t.nationkey = n.nationkey",
                false);
        assertProgressiveWithPartialResults(
                "SELECT n.name, t.c FROM tpch.tiny.nation n JOIN " + ordersPerNation + " t ON t.nationkey = n.nationkey",
                false);
        assertProgressiveWithPartialResults(
                "SELECT n.name, r.name, t.c FROM " + ordersPerNation + " t, tpch.tiny.nation n, tpch.tiny.region r " +
                        "WHERE t.nationkey = n.nationkey AND n.regionkey = r.regionkey ORDER BY t.c DESC, n.name LIMIT 10",
                true);
        // outer joins preserving the rows of the aggregation
        assertProgressiveWithPartialResults(
                "SELECT t.nationkey, t.c, n.name FROM " + ordersPerNation + " t LEFT JOIN tpch.tiny.nation n ON t.nationkey = n.nationkey AND n.regionkey = 1",
                false);
        assertProgressiveWithPartialResults(
                "SELECT t.nationkey, t.c, n.name FROM tpch.tiny.nation n RIGHT JOIN " + ordersPerNation + " t ON t.nationkey = n.nationkey AND n.regionkey = 1",
                false);
        // aggregation of the join result
        assertProgressiveWithPartialResults(
                "SELECT n.regionkey, sum(t.c), count(*) FROM " + ordersPerNation + " t JOIN tpch.tiny.nation n ON t.nationkey = n.nationkey GROUP BY n.regionkey",
                false);
        // join with a bigger table
        assertProgressiveWithPartialResults(
                "SELECT cu.name, t.c, t.total FROM " + ordersPerCustomer + " t JOIN tpch.sf1.customer cu ON t.custkey = cu.custkey ORDER BY t.total DESC, cu.name LIMIT 20",
                true);
        // cross join and scalar subquery
        assertProgressiveWithPartialResults(
                "SELECT a.c, b.c FROM (SELECT count(*) c FROM tpch.sf1.lineitem) a CROSS JOIN (SELECT count(*) c FROM tpch.tiny.nation) b",
                false);
        assertProgressiveWithPartialResults(
                "SELECT shipmode, count(*) * 100.0 / (SELECT count(*) FROM tpch.tiny.lineitem) FROM tpch.sf1.lineitem GROUP BY shipmode",
                false);

        // Outer joins preserving the rows of the other side are not progressive: the unmatched rows are produced only at the end
        assertProgressive(
                "SELECT n.name, t.c FROM " + ordersPerNation + " t RIGHT JOIN tpch.tiny.nation n ON t.nationkey = n.nationkey AND t.c > 60000",
                false);
        assertProgressive(
                "SELECT n.name, t.c FROM " + ordersPerNation + " t FULL JOIN tpch.tiny.nation n ON t.nationkey = n.nationkey AND t.c > 60000",
                false);
    }

    @Test
    public void testWindowAfterAggregation()
    {
        assertProgressiveWithPartialResults(
                "SELECT shipmode, c, rank() OVER (ORDER BY c DESC), sum(c) OVER () " +
                        "FROM (SELECT shipmode, count(*) c FROM tpch.sf1.lineitem GROUP BY shipmode)",
                false);
        assertProgressiveWithPartialResults(
                "SELECT * FROM (" +
                        "SELECT returnflag, shipmode, c, row_number() OVER (PARTITION BY returnflag ORDER BY c DESC, shipmode) rn " +
                        "FROM (SELECT returnflag, shipmode, count(*) c FROM tpch.sf1.lineitem GROUP BY returnflag, shipmode)) " +
                        "WHERE rn <= 2",
                false);
    }

    @Test
    public void testSnapshotsAreConsistentPartialResults()
    {
        List<List<List<Object>>> snapshots = executeProgressive("SELECT count(*) FROM tpch.sf1.lineitem");
        assertThat(snapshots.size()).as("number of snapshots").isGreaterThan(1);

        long previous = 0;
        for (List<List<Object>> snapshot : snapshots) {
            // a global aggregation always produces a single row
            assertThat(snapshot).hasSize(1);
            long count = ((Number) snapshot.get(0).get(0)).longValue();
            assertThat(count).isGreaterThanOrEqualTo(previous);
            previous = count;
        }
        assertThat(previous).isEqualTo(6001215L);
    }

    @Test
    public void testLimitIsAppliedToEverySnapshot()
    {
        List<List<List<Object>>> snapshots = executeProgressive("SELECT orderkey % 1000 k, count(*) c FROM tpch.sf1.lineitem GROUP BY 1 ORDER BY c DESC, k LIMIT 7");
        assertThat(snapshots.size()).as("number of snapshots").isGreaterThan(1);
        for (List<List<Object>> snapshot : snapshots) {
            assertThat(snapshot.size()).isLessThanOrEqualTo(7);
            // every snapshot is sorted
            for (int i = 1; i < snapshot.size(); i++) {
                long current = ((Number) snapshot.get(i).get(1)).longValue();
                long preceding = ((Number) snapshot.get(i - 1).get(1)).longValue();
                assertThat(current).isLessThanOrEqualTo(preceding);
            }
        }
        assertThat(snapshots.get(snapshots.size() - 1)).hasSize(7);
    }

    @Test
    public void testFailureOfPartialResultDoesNotFailQuery()
    {
        // The division fails for every partial result, because the divisor is zero until all the rows are counted.
        // Only a failure of the final result is a failure of the query.
        @Language("SQL") String sql = "SELECT 100 / (count(*) / 6001215) FROM tpch.sf1.lineitem";
        failedSnapshots.set(0);
        List<List<List<Object>>> snapshots = executeProgressive(sql);
        assertThat(failedSnapshots.get()).as("number of failed snapshots").isGreaterThan(0);
        // Failed snapshots are not presented. A partial result taken after the last row was counted is already correct.
        assertThat(snapshots).isNotEmpty();
        for (List<List<Object>> snapshot : snapshots) {
            assertThat(snapshot).hasSize(1);
            assertThat(((Number) snapshot.get(0).get(0)).longValue()).isEqualTo(100L);
        }

        assertThatThrownBy(() -> executeProgressive("SELECT 100 / (count(*) / 6001216) FROM tpch.sf1.lineitem"))
                .hasMessageContaining("Division by zero");
    }

    @Test
    public void testUnsupportedQueriesAreExecutedAsUsual()
    {
        // no aggregation
        assertThat(executeProgressive("SELECT name FROM tpch.tiny.nation WHERE nationkey < 5")).hasSize(1);
        assertProgressive("SELECT count(DISTINCT custkey) FROM tpch.tiny.orders", false);
        assertProgressive("SELECT orderstatus, count(*) FROM tpch.tiny.orders GROUP BY ROLLUP (orderstatus)", false);
    }

    private void assertProgressive(@Language("SQL") String sql, boolean ordered)
    {
        MaterializedResult expected = computeActual(sql);
        MaterializedResult actual = computeActual(progressiveSession(), sql);
        if (ordered) {
            assertThat(actual.getMaterializedRows()).isEqualTo(expected.getMaterializedRows());
        }
        else {
            assertEqualsIgnoreOrder(actual.getMaterializedRows(), expected.getMaterializedRows());
        }
    }

    /**
     * Verifies also that the query returns partial results.
     */
    private void assertProgressiveWithPartialResults(@Language("SQL") String sql, boolean ordered)
    {
        assertProgressive(sql, ordered);
        assertThat(executeProgressive(sql).size()).as("number of snapshots of: " + sql).isGreaterThan(1);
    }

    /**
     * Returns all the result snapshots received from the server. The last one is the final result.
     */
    private List<List<List<Object>>> executeProgressive(@Language("SQL") String sql)
    {
        TestingTrinoServer coordinator = getDistributedQueryRunner().getCoordinator();
        try (SnapshotCollectingClient client = new SnapshotCollectingClient(coordinator, progressiveSession())) {
            return client.execute(sql).getResult();
        }
    }

    private static class SnapshotCollectingClient
            extends AbstractTestingTrinoClient<List<List<List<Object>>>>
    {
        public SnapshotCollectingClient(TestingTrinoServer trinoServer, Session defaultSession)
        {
            super(trinoServer, defaultSession);
        }

        @Override
        protected ResultsSession<List<List<List<Object>>>> getResultSession(Session session)
        {
            return new ResultsSession<>()
            {
                private final List<List<List<Object>>> snapshots = new ArrayList<>();
                private List<List<Object>> current = new ArrayList<>();
                private long expectedSnapshotId;

                @Override
                public void addResults(QueryStatusInfo statusInfo, QueryData data)
                {
                    if (data.getSnapshotId() == null) {
                        // the query is still queued
                        assertThat(data.getData()).isNull();
                        assertThat(data.isSnapshotComplete()).isFalse();
                        return;
                    }
                    assertThat(data.getSnapshotId()).isEqualTo(expectedSnapshotId);
                    if (data.getData() != null) {
                        data.getData().forEach(current::add);
                    }
                    if (data.isSnapshotComplete()) {
                        if (data.isSnapshotFailed()) {
                            failedSnapshots.incrementAndGet();
                        }
                        else {
                            snapshots.add(current);
                        }
                        current = new ArrayList<>();
                        expectedSnapshotId++;
                    }
                }

                @Override
                public List<List<List<Object>>> build(Map<String, String> setSessionProperties, Set<String> resetSessionProperties)
                {
                    return ImmutableList.<List<List<Object>>>builder()
                            .addAll(snapshots)
                            .add(current)
                            .build();
                }
            };
        }
    }
}

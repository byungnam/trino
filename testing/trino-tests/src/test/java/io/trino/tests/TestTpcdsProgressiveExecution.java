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

import io.trino.Session;
import io.trino.client.QueryData;
import io.trino.client.QueryStatusInfo;
import io.trino.client.Warning;
import io.trino.plugin.tpcds.TpcdsPlugin;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.ResultsSession;
import io.trino.testing.TestingTrinoClient;
import org.testng.annotations.Test;

import java.io.PrintWriter;
import java.io.Writer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.PROGRESSIVE_EXECUTION_ENABLED;
import static io.trino.SystemSessionProperties.PROGRESSIVE_SNAPSHOT_INTERVAL;
import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.lang.String.format;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs all the TPC-DS queries with and without progressive execution and verifies that the final results are the same.
 * <p>
 * The following system properties can be used to run the comparison manually on a bigger data set:
 * {@code tpcds.schema} (e.g. {@code sf1}), {@code tpcds.only} (comma separated query names),
 * {@code tpcds.interval} (snapshot interval) and {@code tpcds.report} (file to write per-query statistics to).
 */
public class TestTpcdsProgressiveExecution
{
    // the queries are maintained in the benchmarks module
    private static final String DEFAULT_QUERIES = "../trino-benchto-benchmarks/src/main/resources/sql/presto/tpcds";

    @Test
    public void testAllQueries()
            throws Exception
    {
        String schema = System.getProperty("tpcds.schema", "tiny");
        Path queries = Paths.get(System.getProperty("tpcds.queries", DEFAULT_QUERIES));
        Optional<Path> report = Optional.ofNullable(System.getProperty("tpcds.report")).map(Paths::get);
        Set<String> only = Optional.ofNullable(System.getProperty("tpcds.only"))
                .map(value -> Set.of(value.split(",")))
                .orElse(Set.of());

        Session session = testSessionBuilder().setCatalog("tpcds").setSchema(schema).build();
        Session progressive = Session.builder(session)
                .setSystemProperty(PROGRESSIVE_EXECUTION_ENABLED, "true")
                .setSystemProperty(PROGRESSIVE_SNAPSHOT_INTERVAL, System.getProperty("tpcds.interval", "1ms"))
                .build();

        List<Path> files;
        try (Stream<Path> stream = Files.list(queries)) {
            files = stream.filter(path -> path.toString().endsWith(".sql")).sorted().collect(toImmutableList());
        }
        assertThat(files).as("TPC-DS queries in " + queries.toAbsolutePath()).isNotEmpty();

        List<String> failures = new ArrayList<>();
        int queriesWithPartialResults = 0;
        try (DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(session).build();
                PrintWriter out = new PrintWriter(report.isPresent() ? Files.newBufferedWriter(report.get()) : Writer.nullWriter())) {
            queryRunner.installPlugin(new TpcdsPlugin());
            queryRunner.createCatalog("tpcds", "tpcds");

            for (Path file : files) {
                String name = file.getFileName().toString().replace(".sql", "");
                if (!only.isEmpty() && !only.contains(name)) {
                    continue;
                }
                String sql = Files.readString(file).replace("${database}", "tpcds").replace("${schema}", schema);

                // some queries fail for the small data sets (division by zero), and then they must fail the same way
                MaterializedResult expected = null;
                String expectedFailure = null;
                long start = System.nanoTime();
                try {
                    expected = queryRunner.execute(session, sql);
                }
                catch (RuntimeException e) {
                    expectedFailure = firstLine(e);
                }
                long regularMillis = NANOSECONDS.toMillis(System.nanoTime() - start);

                AtomicInteger partialResults = new AtomicInteger();
                AtomicInteger failedPartialResults = new AtomicInteger();
                MaterializedResult actual = null;
                String actualFailure = null;
                start = System.nanoTime();
                try (CountingClient client = new CountingClient(queryRunner.getCoordinator(), progressive, partialResults, failedPartialResults)) {
                    actual = client.execute(progressive, sql).getResult();
                }
                catch (RuntimeException e) {
                    actualFailure = firstLine(e);
                }
                long progressiveMillis = NANOSECONDS.toMillis(System.nanoTime() - start);

                String status = "OK";
                if (expected == null || actual == null) {
                    if (!Objects.equals(expectedFailure, actualFailure)) {
                        status = format("FAILURE expected [%s] but got [%s]", expectedFailure, actualFailure);
                    }
                    else {
                        status = "OK (fails as usual: " + expectedFailure + ")";
                    }
                }
                else {
                    try {
                        assertEqualsIgnoreOrder(actual.getMaterializedRows(), expected.getMaterializedRows());
                    }
                    catch (AssertionError e) {
                        status = "MISMATCH " + firstLine(e);
                    }
                }
                if (!status.startsWith("OK")) {
                    failures.add(name + ": " + status);
                }
                if (partialResults.get() > 0) {
                    queriesWithPartialResults++;
                }
                out.printf(
                        "%s\t%s\tpartialResults=%s\tfailedPartialResults=%s\trows=%s\tregularMs=%s\tprogressiveMs=%s%n",
                        name,
                        status,
                        partialResults.get(),
                        failedPartialResults.get(),
                        expected == null ? "-" : expected.getRowCount(),
                        regularMillis,
                        progressiveMillis);
                out.flush();
            }
        }

        assertThat(failures).isEmpty();
        if (only.isEmpty()) {
            assertThat(queriesWithPartialResults).as("number of queries that returned partial results").isGreaterThan(0);
        }
    }

    private static String firstLine(Throwable e)
    {
        String message = String.valueOf(e.getMessage());
        return message.lines().limit(3).collect(joining(" | "));
    }

    private static class CountingClient
            extends TestingTrinoClient
    {
        private final AtomicInteger partialResults;
        private final AtomicInteger failedPartialResults;

        public CountingClient(TestingTrinoServer server, Session session, AtomicInteger partialResults, AtomicInteger failedPartialResults)
        {
            super(server, session);
            this.partialResults = partialResults;
            this.failedPartialResults = failedPartialResults;
        }

        @Override
        protected ResultsSession<MaterializedResult> getResultSession(Session session)
        {
            ResultsSession<MaterializedResult> delegate = super.getResultSession(session);
            return new ResultsSession<>()
            {
                @Override
                public void setWarnings(List<Warning> warnings)
                {
                    delegate.setWarnings(warnings);
                }

                @Override
                public void addResults(QueryStatusInfo statusInfo, QueryData data)
                {
                    if (data.isSnapshotFailed()) {
                        failedPartialResults.incrementAndGet();
                    }
                    else if (data.isSnapshotComplete()) {
                        partialResults.incrementAndGet();
                    }
                    delegate.addResults(statusInfo, data);
                }

                @Override
                public MaterializedResult build(Map<String, String> setSessionProperties, Set<String> resetSessionProperties)
                {
                    return delegate.build(setSessionProperties, resetSessionProperties);
                }
            };
        }
    }
}

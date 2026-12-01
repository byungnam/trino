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
package io.trino.client;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.ImmutableList;

import javax.annotation.Nullable;
import javax.annotation.concurrent.Immutable;

import java.net.URI;
import java.util.List;

import static com.google.common.base.MoreObjects.firstNonNull;
import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.Iterables.unmodifiableIterable;
import static io.trino.client.FixJsonDataUtils.fixData;
import static java.util.Objects.requireNonNull;

@Immutable
public class QueryResults
        implements QueryStatusInfo, QueryData
{
    private final String id;
    private final URI infoUri;
    private final URI partialCancelUri;
    private final URI nextUri;
    private final List<Column> columns;
    private final Iterable<List<Object>> data;
    private final StatementStats stats;
    private final QueryError error;
    private final List<Warning> warnings;
    private final String updateType;
    private final Long updateCount;
    private final Long snapshotId;
    private final boolean snapshotComplete;
    private final boolean snapshotFailed;

    @JsonCreator
    public QueryResults(
            @JsonProperty("id") String id,
            @JsonProperty("infoUri") URI infoUri,
            @JsonProperty("partialCancelUri") URI partialCancelUri,
            @JsonProperty("nextUri") URI nextUri,
            @JsonProperty("columns") List<Column> columns,
            @JsonProperty("data") List<List<Object>> data,
            @JsonProperty("stats") StatementStats stats,
            @JsonProperty("error") QueryError error,
            @JsonProperty("warnings") List<Warning> warnings,
            @JsonProperty("updateType") String updateType,
            @JsonProperty("updateCount") Long updateCount,
            @JsonProperty("snapshotId") Long snapshotId,
            @JsonProperty("snapshotComplete") Boolean snapshotComplete,
            @JsonProperty("snapshotFailed") Boolean snapshotFailed)
    {
        this(
                id,
                infoUri,
                partialCancelUri,
                nextUri,
                columns,
                fixData(columns, data),
                stats,
                error,
                firstNonNull(warnings, ImmutableList.of()),
                updateType,
                updateCount,
                snapshotId,
                firstNonNull(snapshotComplete, false),
                firstNonNull(snapshotFailed, false));
    }

    public QueryResults(
            String id,
            URI infoUri,
            URI partialCancelUri,
            URI nextUri,
            List<Column> columns,
            List<List<Object>> data,
            StatementStats stats,
            QueryError error,
            List<Warning> warnings,
            String updateType,
            Long updateCount)
    {
        this(id, infoUri, partialCancelUri, nextUri, columns, data, stats, error, warnings, updateType, updateCount, null, null, null);
    }

    public QueryResults(
            String id,
            URI infoUri,
            URI partialCancelUri,
            URI nextUri,
            List<Column> columns,
            Iterable<List<Object>> data,
            StatementStats stats,
            QueryError error,
            List<Warning> warnings,
            String updateType,
            Long updateCount)
    {
        this(id, infoUri, partialCancelUri, nextUri, columns, data, stats, error, warnings, updateType, updateCount, null, false, false);
    }

    public QueryResults(
            String id,
            URI infoUri,
            URI partialCancelUri,
            URI nextUri,
            List<Column> columns,
            Iterable<List<Object>> data,
            StatementStats stats,
            QueryError error,
            List<Warning> warnings,
            String updateType,
            Long updateCount,
            Long snapshotId,
            boolean snapshotComplete,
            boolean snapshotFailed)
    {
        this.id = requireNonNull(id, "id is null");
        this.infoUri = requireNonNull(infoUri, "infoUri is null");
        this.partialCancelUri = partialCancelUri;
        this.nextUri = nextUri;
        this.columns = (columns != null) ? ImmutableList.copyOf(columns) : null;
        this.data = (data != null) ? unmodifiableIterable(data) : null;
        checkArgument(data == null || columns != null, "data present without columns");
        this.stats = requireNonNull(stats, "stats is null");
        this.error = error;
        this.warnings = ImmutableList.copyOf(requireNonNull(warnings, "warnings is null"));
        this.updateType = updateType;
        this.updateCount = updateCount;
        checkArgument(snapshotId != null || !snapshotComplete, "snapshotComplete set without snapshotId");
        this.snapshotId = snapshotId;
        this.snapshotComplete = snapshotComplete;
        checkArgument(snapshotComplete || !snapshotFailed, "snapshotFailed set without snapshotComplete");
        this.snapshotFailed = snapshotFailed;
    }

    /**
     * Progressive execution: the sequence number of the result snapshot the {@link #getData() data}
     * of this response belongs to, or null when the query is not executed progressively.
     * <p>
     * A progressive query returns a sequence of snapshots. Each snapshot is a complete result computed
     * from the part of the input processed so far, and it replaces all the previous snapshots. The data
     * of the last snapshot is the final result of the query.
     */
    @Nullable
    @JsonProperty
    @Override
    public Long getSnapshotId()
    {
        return snapshotId;
    }

    /**
     * Progressive execution: true when this response contains the last piece of data of a snapshot
     * that is a partial result. The rows received so far for the snapshot can be presented to the user,
     * and they must be discarded before the data of the following responses is processed.
     */
    @JsonProperty
    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    @Override
    public boolean isSnapshotComplete()
    {
        return snapshotComplete;
    }

    /**
     * Progressive execution: true when the snapshot that this response completes could not be computed
     * from the input processed so far (for example, because of a division by an aggregate that is still zero).
     * The rows received for the snapshot must be discarded without presenting them. This is not a failure
     * of the query: the following snapshots, and the final result, may be computed successfully.
     */
    @JsonProperty
    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    @Override
    public boolean isSnapshotFailed()
    {
        return snapshotFailed;
    }

    @JsonProperty
    @Override
    public String getId()
    {
        return id;
    }

    @JsonProperty
    @Override
    public URI getInfoUri()
    {
        return infoUri;
    }

    @Nullable
    @JsonProperty
    @Override
    public URI getPartialCancelUri()
    {
        return partialCancelUri;
    }

    @Nullable
    @JsonProperty
    @Override
    public URI getNextUri()
    {
        return nextUri;
    }

    @Nullable
    @JsonProperty
    @Override
    public List<Column> getColumns()
    {
        return columns;
    }

    @Nullable
    @JsonProperty
    @Override
    public Iterable<List<Object>> getData()
    {
        return data;
    }

    @JsonProperty
    @Override
    public StatementStats getStats()
    {
        return stats;
    }

    @Nullable
    @JsonProperty
    @Override
    public QueryError getError()
    {
        return error;
    }

    @JsonProperty
    @Override
    public List<Warning> getWarnings()
    {
        return warnings;
    }

    @Nullable
    @JsonProperty
    @Override
    public String getUpdateType()
    {
        return updateType;
    }

    @Nullable
    @JsonProperty
    @Override
    public Long getUpdateCount()
    {
        return updateCount;
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("id", id)
                .add("infoUri", infoUri)
                .add("partialCancelUri", partialCancelUri)
                .add("nextUri", nextUri)
                .add("columns", columns)
                .add("hasData", data != null)
                .add("stats", stats)
                .add("error", error)
                .add("updateType", updateType)
                .add("updateCount", updateCount)
                .toString();
    }
}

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

import java.util.List;

public interface QueryData
{
    Iterable<List<Object>> getData();

    /**
     * Progressive execution: the sequence number of the result snapshot the data belongs to,
     * or null when the query is not executed progressively.
     */
    default Long getSnapshotId()
    {
        return null;
    }

    /**
     * Progressive execution: true when the data ends a snapshot that is a partial result.
     * All the rows received so far must be discarded before processing any further data.
     */
    default boolean isSnapshotComplete()
    {
        return false;
    }

    /**
     * Progressive execution: true when the snapshot ended by the data could not be computed
     * from the input processed so far, so its rows must be discarded without presenting them.
     */
    default boolean isSnapshotFailed()
    {
        return false;
    }
}

===========================
Progressive query execution
===========================

Progressive query execution returns partial results of a query while the query
is still running. The partial result is refreshed periodically, and the last
result returned is identical to the result of the regular execution of the query.
It allows observing an approximate answer of a long running aggregation query
long before the query completes.

This feature is experimental.

Enabling progressive execution
------------------------------

Progressive execution is disabled by default, and it is controlled with session
properties:

================================== ========= ==================================================
Session property                   Default   Description
================================== ========= ==================================================
``progressive_execution_enabled``  ``false`` Return partial results for the supported queries.
``progressive_snapshot_interval``  ``1s``    Minimum time between two partial results.
================================== ========= ==================================================

Queries that are not supported are executed as usual.

Execution model
---------------

A progressive query has a *snapshot source*: an aggregation that periodically
outputs its current result, a *snapshot*, without waiting for the end of its input.
The aggregation state is not affected by a snapshot, so the aggregation continues
with the remaining input.

A snapshot is a complete result computed from the input processed so far.
Snapshots are separated in the stream of pages by a *snapshot boundary*, which
tells the consumer that the rows received since the previous boundary are a
complete partial result, and that the rows that follow replace them::

    [snapshot 0] BOUNDARY [snapshot 1] BOUNDARY ... [final result]

All operators between the snapshot source and the query output are evaluated
separately for every snapshot. When a boundary arrives, an operator is finished
as if its input had ended, its output is passed downstream followed by the boundary,
and a new instance of the operator is created for the next snapshot. For example,
in the following query the ``HAVING`` filter, the ordering and the limit are applied
to every partial result of the aggregation:

.. code-block:: sql

    SELECT returnflag, count(*) AS c
    FROM lineitem
    GROUP BY returnflag
    HAVING count(*) > 100
    ORDER BY c DESC
    LIMIT 10

An expression may fail for a partial result even though it does not fail for
the final result, for example a division by an aggregate that is still zero.
Such a failure does not fail the query. The partial result is dropped, and the
query continues. Only a failure of the final result is a failure of the query.

The part of the query below the snapshot source, including table scans, joins
and partial aggregations, is executed as usual on all the workers.

Distributed execution
^^^^^^^^^^^^^^^^^^^^^

The snapshot source is distributed like any other aggregation: it runs in
all the tasks of a hash partitioned stage, and in multiple drivers of every task.
Every driver produces its own stream of snapshots, at its own pace, for its part
of the groups.

The streams are merged by the gathering exchanges above the snapshot source,
both between the drivers of a task and between the tasks of a stage. An exchange
keeps the most recent complete snapshot of each of its producers. When any of
them changes, the exchange outputs a merged snapshot that consists of the most
recent snapshots of all the producers::

    task A:   [A0] BOUNDARY [A1] BOUNDARY ............ [A final]
    task B:   ...... [B0] BOUNDARY ...... [B1] BOUNDARY [B final]
    merged:   [A0] BOUNDARY [A1, B0] BOUNDARY [A1, B1] BOUNDARY [A final, B final]

Snapshots of different producers do not have to be taken at the same moment,
because the producers aggregate disjoint sets of groups. The final result is
output when all the producers are finished.

Operators that do not need all the rows in one place are evaluated for every
snapshot before the streams are merged, in the tasks of the snapshot source.
This includes filters, projections, and the partial steps of ``ORDER BY ... LIMIT``,
``LIMIT``, and aggregations. Operators that would require the rows to be
repartitioned, such as window functions, sorting, joins, and the final steps of
aggregations, are evaluated on a single node for the merged snapshots.

Supported queries
-----------------

A query is executed progressively when it returns rows to the client, and its
plan contains an aggregation such that only the following operations are computed
between the aggregation and the query output:

* projections and filters, including ``HAVING``,
* ``ORDER BY``, ``LIMIT``, and ``SELECT DISTINCT``,
* other aggregations,
* window functions,
* ``UNNEST``,
* joins in which the result of the aggregation is the probe side.

When there are multiple such aggregations, the one closest to the table scans
produces the snapshots.

All aggregate functions are supported. A snapshot is computed from a copy of
the state of the aggregation, because computing the final value of some
aggregate functions, for example ``max(x, n)``, destroys their state.

The following aggregations cannot produce snapshots:

* aggregations with ``DISTINCT`` or ``ORDER BY`` arguments. A query with a single
  ``DISTINCT`` aggregate is still progressive, because it is planned as two
  regular aggregations.
* aggregations over grouping sets that include the empty grouping set together
  with other grouping sets, for example ``ROLLUP``,
* streaming aggregations over pre-grouped data,
* aggregations that were spilled to disk.

Joins
^^^^^

A join is evaluated for every snapshot when the snapshots are the probe side of
the join. Every partial result of the aggregation is then joined with the complete
other side of the join, which is computed as usual before the first partial
result is returned:

.. code-block:: sql

    SELECT n.name, t.orders
    FROM (SELECT nationkey, count(*) AS orders FROM customer_orders GROUP BY nationkey) t
    JOIN nation n ON t.nationkey = n.nationkey

The planner normally makes the smaller side of a join the build side, which is
often the aggregation. When progressive execution is enabled, the sides of
such a join are swapped as long as the estimated size of the other side does not
exceed ``join_max_broadcast_table_size``. Table statistics are required for that.

Inner joins, cross joins, and outer joins that preserve the rows of the aggregation
are supported. A join that must output the unmatched rows of the other side
(``FULL JOIN``, or the outer side being the other table) is not progressive,
because the unmatched rows are known only when all rows have been processed.
Semi joins (``IN`` with a subquery) and unions are not supported yet.

Limitations
-----------

* An exchange that merges snapshots keeps the most recent snapshot of every
  producer in memory, and it cannot pass rows downstream before it knows whether
  they belong to a partial result or to the final one. A query that returns
  a very large result without reducing it above the aggregation, for example
  with ``LIMIT``, therefore uses memory proportional to the size of the result.
* Window functions, sorting, and the final steps of aggregations above the snapshot
  source are executed on a single node.
* Stages using grouped execution of bucketed tables are not progressive.
* A join above the snapshot source is executed on a single node, with its
  complete build side in memory on that node.
* Operators below the snapshot source are not progressive. For example,
  no partial result is produced before the build side of a join is ready.
* There is a single snapshot source in a query. An aggregation on the build
  side of a join, or in a branch of a ``UNION``, is computed as usual.
* A partial result is exact for the data processed so far. It is not scaled,
  and no error bounds are provided.

Client protocol
---------------

The responses of the client REST API (``/v1/statement``) for
a progressive query include additional fields:

* ``snapshotId`` is the sequence number of the snapshot the ``data`` of the
  response belongs to.
* ``snapshotComplete`` is ``true`` in the response containing the last rows of
  a snapshot that is a partial result. The client can present the rows received
  for the snapshot, and it must discard them before processing the following
  responses.

* ``snapshotFailed`` is ``true``, together with ``snapshotComplete``, when the
  snapshot could not be computed from the input processed so far. The client
  must discard the rows received for the snapshot without presenting them.

The rows of the last snapshot, which is never marked as complete, are the result
of the query.

The CLI prints every partial result as a separate table when the ``ALIGNED``
output format is used, and only the final result for the other formats.
Clients that are not aware of these fields, including the JDBC driver, must not
enable progressive execution, as they would return rows of all the snapshots.

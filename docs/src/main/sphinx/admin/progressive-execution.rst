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

Supported queries
-----------------

A query is executed progressively when it returns rows to the client, and its
plan contains an aggregation such that only projections, filters, ``ORDER BY``,
``LIMIT``, and other aggregations are computed between the aggregation and
the query output. When there are multiple such aggregations, the one closest
to the table scans produces the snapshots.

The following aggregations cannot produce snapshots:

* aggregations with ``DISTINCT`` or ``ORDER BY`` arguments,
* aggregations over grouping sets that include the empty grouping set together
  with other grouping sets, for example ``ROLLUP``,
* streaming aggregations over pre-grouped data,
* aggregations that were spilled to disk.

Limitations
-----------

* The snapshot source, and everything above it, is executed by a single
  driver on a single node, so that snapshots never have to be merged.
  Queries producing very many groups may run slower than usual.
* Operators below the snapshot source are not progressive. For example,
  no partial result is produced before the build side of a join is ready.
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

"""Per-micro-batch values supplied as *data* instead of literals.

Spark's code generator inlines literal values (``lit(batch_id)``, ``current_timestamp()``
which streaming replaces by a per-batch literal, ...) into the generated Java source. A
value that changes every micro-batch therefore produces new source code every batch:
the codegen cache never hits, every batch pays Janino compilation, and the JIT keeps
re-compiling freshly loaded classes. On this platform that churn cost ~20 class
compilations per batch and a permanently busy C2 compiler thread.

Joining a one-row broadcast relation keeps the generated code byte-for-byte identical
between batches while still giving every row the batch's id and processing time.

The row is built as an inline SQL ``VALUES`` table, i.e. a JVM ``LocalRelation``:
broadcasting it needs no Spark job. (``SparkSession.createDataFrame(list)`` would build a
Python RDD, which runs a job with one task per default-parallelism slot through Python
workers on the executors: ~0.3-0.6 s per micro-batch, measured.)
"""

from __future__ import annotations

import time

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CONTEXT_COLUMNS = ("ctx_batch_id", "ctx_batch_time", "ctx_t0_ms")


def batch_context(df: DataFrame, batch_id: int, t0_ms: int | None = None) -> DataFrame:
    """The one-row context relation (local, no Spark job to materialise)."""
    t0_ms = int(time.time() * 1000) if t0_ms is None else int(t0_ms)
    batch_id = int(batch_id)
    return df.sparkSession.sql(
        f"SELECT * FROM VALUES (CAST({batch_id} AS BIGINT), timestamp_millis({t0_ms}), "
        f"CAST({t0_ms} AS BIGINT)) AS ctx({', '.join(CONTEXT_COLUMNS)})"
    )


def with_batch_context(df: DataFrame, batch_id: int, t0_ms: int | None = None) -> DataFrame:
    """Add ``ctx_batch_id``, ``ctx_batch_time`` and ``ctx_t0_ms`` columns to ``df``."""
    return df.crossJoin(F.broadcast(batch_context(df, batch_id, t0_ms)))

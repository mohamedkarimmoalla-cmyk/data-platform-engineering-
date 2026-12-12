"""Per-micro-batch values supplied as *data* instead of literals.

Spark's code generator inlines literal values (``lit(batch_id)``, ``current_timestamp()``
which streaming replaces by a per-batch literal, ...) into the generated Java source. A
value that changes every micro-batch therefore produces new source code every batch:
the codegen cache never hits, every batch pays Janino compilation, and the JIT keeps
re-compiling freshly loaded classes. On this platform that churn cost ~20 class
compilations per batch and a permanently busy C2 compiler thread.

Joining a one-row broadcast DataFrame keeps the generated code byte-for-byte identical
between batches while still giving every row the batch's id and processing time.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CONTEXT_SCHEMA = "ctx_batch_id long, ctx_batch_time timestamp, ctx_t0_ms long"


def with_batch_context(df: DataFrame, batch_id: int, t0_ms: int | None = None) -> DataFrame:
    """Add ``ctx_batch_id``, ``ctx_batch_time`` and ``ctx_t0_ms`` columns to ``df``."""
    t0_ms = int(time.time() * 1000) if t0_ms is None else t0_ms
    batch_time = datetime.fromtimestamp(t0_ms / 1000, tz=UTC)
    context = df.sparkSession.createDataFrame([(batch_id, batch_time, t0_ms)], CONTEXT_SCHEMA)
    return df.crossJoin(F.broadcast(context))

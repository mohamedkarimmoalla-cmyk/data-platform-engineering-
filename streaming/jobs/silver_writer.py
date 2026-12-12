"""Silver micro-batch writer (``foreachBatch`` sink).

Responsibilities per micro-batch:

1. Append the de-duplicated events to the Silver Delta table **idempotently**
   (``txnAppId`` + ``txnVersion=batch_id``): if the batch is replayed after a crash
   between the Delta commit and the checkpoint commit, Delta skips the duplicate write.
2. Record the wall-clock commit time and a latency histogram of
   ``commit_time - produced_time`` for every event in the batch. This is the platform's
   end-to-end latency measurement (producer -> Kafka -> Spark -> queryable in Delta).

To keep the number of Spark jobs per micro-batch minimal, a single aggregation computes
the row count, the late-event count and a histogram of ``t0 - produced_time`` (``t0`` =
reference time taken just before the aggregation). After the commit, every bucket is
shifted by ``ceil((commit_time - t0) / bucket)``. The shifted bucket is never lower than
the true bucket and at most one bucket (10 ms by default) higher, i.e. the measurement
can only over-state latency, never under-state it.
"""

from __future__ import annotations

import logging
import time
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from monitoring.latency import shift_histogram
from monitoring.metrics_store import append_jsonl
from streaming.jobs.batch_context import with_batch_context
from streaming.transformations.normalization import SILVER_COLUMNS

logger = logging.getLogger(__name__)


class SilverBatchWriter:
    def __init__(
        self,
        table_path: str,
        txn_app_id: str,
        commit_log: str | Path,
        bucket_ms: int = 10,
        write_partitions: int = 2,
    ) -> None:
        self.table_path = table_path
        self.txn_app_id = txn_app_id
        self.commit_log = Path(commit_log)
        self.bucket_ms = bucket_ms
        self.write_partitions = write_partitions

    def __call__(self, batch_df: DataFrame, batch_id: int) -> None:
        started = time.time()
        t0_ms = int(started * 1000)
        # batch id / processing time arrive as data (no per-batch codegen, see batch_context)
        out = (
            with_batch_context(batch_df, batch_id, t0_ms)
            .withColumn("batch_id", F.col("ctx_batch_id"))
            .withColumn("processing_time", F.col("ctx_batch_time"))
            .select(*SILVER_COLUMNS, "ctx_t0_ms")
            .persist()
        )
        try:
            relative_hist, rows, late = self._profile(out)
            if rows == 0:
                return  # no-data batch (e.g. watermark-driven state eviction)
            materialized = time.time()
            (
                out.drop("ctx_t0_ms")
                .coalesce(self.write_partitions)
                .write.format("delta")
                .mode("append")
                .option("txnAppId", self.txn_app_id)
                .option("txnVersion", batch_id)
                .save(self.table_path)
            )
            commit_ms = int(time.time() * 1000)
            histogram = shift_histogram(relative_hist, commit_ms - t0_ms, self.bucket_ms)
            record = {
                "query": "silver_events",
                "batch_id": batch_id,
                "rows": rows,
                "late_rows": late,
                "batch_start_ms": int(started * 1000),
                "materialize_ms": int((materialized - started) * 1000),
                "write_ms": commit_ms - int(materialized * 1000),
                "commit_ms": commit_ms,
                "bucket_ms": self.bucket_ms,
                "latency_hist": {str(k): v for k, v in histogram.items()},
            }
            append_jsonl(self.commit_log, [record])
            logger.info(
                "silver batch committed",
                extra={
                    "batch_id": batch_id,
                    "rows": rows,
                    "duration_ms": commit_ms - int(started * 1000),
                },
            )
        finally:
            out.unpersist()

    def _profile(self, out: DataFrame) -> tuple[dict[int, int], int, int]:
        """One Spark job: histogram of ``t0 - produced_time``, row count, late count."""
        bucket = F.floor(
            (F.col("ctx_t0_ms") - F.expr("unix_millis(produced_time)")) / F.lit(self.bucket_ms)
        ).cast("long")
        rows = (
            out.select(F.greatest(bucket, F.lit(0)).alias("bucket"), "is_late")
            .groupBy("bucket")
            .agg(F.count(F.lit(1)).alias("n"), F.sum("is_late").alias("late"))
            .collect()
        )
        histogram = {int(r["bucket"]): int(r["n"]) for r in rows if r["bucket"] is not None}
        total = sum(int(r["n"]) for r in rows)
        late = sum(int(r["late"] or 0) for r in rows)
        return histogram, total, late

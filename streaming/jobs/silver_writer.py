"""Silver micro-batch writer (``foreachBatch`` sink).

Responsibilities per micro-batch:

1. Append the de-duplicated events to the Silver Delta table **idempotently**
   (``txnAppId`` + ``txnVersion=batch_id``): if the batch is replayed after a crash
   between the Delta commit and the checkpoint commit, Delta skips the duplicate write.
2. Record the wall-clock commit time and a latency histogram of
   ``commit_time - produced_time`` for every event in the batch. This is the platform's
   end-to-end latency measurement (producer -> Kafka -> Spark -> queryable in Delta).

Only the Delta write is on the micro-batch's critical path. The batch is cached while it
is written; the latency profile (row count, late count, histogram) is then computed from
that cache by a background thread, so the next micro-batch can start as soon as the Delta
commit has landed. (A separate profiling job *before* the write cost ~1 s per batch, and
``DataFrame.observe`` metrics are not delivered through Delta writes in Spark 3.5.)

The histogram is built from ``produced_time`` bucketed on absolute time (no per-batch
literal enters the generated code). For a bucket starting at ``b`` the true latency of
its events lies in ``(commit - b - bucket, commit - b]``; it is recorded in the bucket of
the upper bound, i.e. the measurement can only over-state latency (by at most one
bucket, 10 ms by default), never under-state it.
"""

from __future__ import annotations

import logging
import time
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from monitoring.latency import latency_histogram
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
        scheduler_pool: str | None = None,
    ) -> None:
        self.table_path = table_path
        self.txn_app_id = txn_app_id
        self.commit_log = Path(commit_log)
        self.bucket_ms = bucket_ms
        self.scheduler_pool = scheduler_pool
        # One worker: profiles are recorded in batch order and at most one runs at a time.
        self._profiler = ThreadPoolExecutor(max_workers=1, thread_name_prefix="silver-profile")
        self._pending: list[Future[None]] = []

    def __call__(self, batch_df: DataFrame, batch_id: int) -> None:
        started = time.time()
        # batch id / processing time arrive as data (no per-batch codegen, see batch_context)
        out = (
            with_batch_context(batch_df, batch_id, int(started * 1000))
            .withColumn("batch_id", F.col("ctx_batch_id"))
            .withColumn("processing_time", F.col("ctx_batch_time"))
            .select(*SILVER_COLUMNS)
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        try:
            (
                out.write.format("delta")
                .mode("append")
                .option("txnAppId", self.txn_app_id)
                .option("txnVersion", batch_id)
                .save(self.table_path)
            )
        except BaseException:
            out.unpersist()
            raise
        commit_ms = int(time.time() * 1000)
        self._pending = [f for f in self._pending if not f.done()]
        self._pending.append(
            self._profiler.submit(self._record, out, batch_id, int(started * 1000), commit_ms)
        )

    def flush(self, timeout: float | None = None) -> None:
        """Wait for pending latency profiles (used by tests and on shutdown)."""
        for future in list(self._pending):
            future.result(timeout=timeout)
        self._pending.clear()

    def _record(self, out: DataFrame, batch_id: int, started_ms: int, commit_ms: int) -> None:
        try:
            if self.scheduler_pool:
                out.sparkSession.sparkContext.setLocalProperty(
                    "spark.scheduler.pool", self.scheduler_pool
                )
            produced, rows, late = self._profile(out)
            if rows == 0:
                return  # e.g. every record of the batch was a duplicate
            profiled_ms = int(time.time() * 1000)
            record = {
                "query": "silver_events",
                "batch_id": batch_id,
                "rows": rows,
                "late_rows": late,
                "batch_start_ms": started_ms,
                "write_ms": commit_ms - started_ms,
                "commit_ms": commit_ms,
                "profile_ms": profiled_ms - commit_ms,
                "bucket_ms": self.bucket_ms,
                "latency_hist": {
                    str(k): v
                    for k, v in latency_histogram(produced, commit_ms, self.bucket_ms).items()
                },
            }
            append_jsonl(self.commit_log, [record])
            logger.info(
                "silver batch committed",
                extra={"batch_id": batch_id, "rows": rows, "duration_ms": commit_ms - started_ms},
            )
        except Exception:
            logger.exception("silver latency profile failed", extra={"batch_id": batch_id})
        finally:
            out.unpersist()

    def _profile(self, out: DataFrame) -> tuple[dict[int, int], int, int]:
        """One Spark job over the cached batch: counts per ``produced_time`` bucket."""
        bucket = F.floor(F.expr("unix_millis(produced_time)") / F.lit(self.bucket_ms)).cast("long")
        rows = (
            out.select(bucket.alias("bucket"), "is_late")
            .groupBy("bucket")
            .agg(F.count(F.lit(1)).alias("n"), F.sum("is_late").alias("late"))
            .collect()
        )
        produced = {int(r["bucket"]): int(r["n"]) for r in rows if r["bucket"] is not None}
        total = sum(int(r["n"]) for r in rows)
        late = sum(int(r["late"] or 0) for r in rows)
        return produced, total, late

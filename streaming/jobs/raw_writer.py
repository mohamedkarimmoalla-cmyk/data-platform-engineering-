"""Bronze + quarantine micro-batch writer (``foreachBatch`` sink).

One Kafka read feeds two tables:

* **Bronze**: every record exactly as received plus Kafka metadata (immutable archive).
* **Quarantine**: records failing validation, with the list of validation errors.

Both writes are idempotent (``txnAppId`` + ``txnVersion=batch_id``) so a replayed batch
never duplicates rows, giving the same effective exactly-once guarantee as Delta's
native streaming sink while parsing Kafka payloads only once.
"""

from __future__ import annotations

import logging
import time

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming.jobs.batch_context import with_batch_context
from streaming.transformations.parsing import parse_events, to_bronze
from streaming.transformations.validation import invalid_events, with_validation

logger = logging.getLogger(__name__)


class RawBatchWriter:
    def __init__(
        self,
        bronze_path: str,
        quarantine_path: str,
        txn_app_id: str,
        max_future_skew_seconds: int,
        bronze_partitions: int = 2,
    ) -> None:
        self.bronze_path = bronze_path
        self.quarantine_path = quarantine_path
        self.txn_app_id = txn_app_id
        self.max_future_skew_seconds = max_future_skew_seconds
        self.bronze_partitions = bronze_partitions

    def __call__(self, decoded_df: DataFrame, batch_id: int) -> None:
        started = time.time()
        # batch time arrives as data, not as a literal (see batch_context.py)
        decoded = with_batch_context(decoded_df, batch_id).persist()
        now = F.col("ctx_batch_time")
        try:
            (
                to_bronze(decoded, ingested_at=now)
                .coalesce(self.bronze_partitions)
                .write.format("delta")
                .mode("append")
                .option("txnAppId", self.txn_app_id + "-bronze")
                .option("txnVersion", batch_id)
                .save(self.bronze_path)
            )
            invalid = invalid_events(
                with_validation(parse_events(decoded), self.max_future_skew_seconds),
                quarantined_at=now,
            ).persist()
            quarantined = invalid.count()
            if quarantined:
                (
                    invalid.coalesce(1)
                    .write.format("delta")
                    .mode("append")
                    .option("txnAppId", self.txn_app_id + "-quarantine")
                    .option("txnVersion", batch_id)
                    .save(self.quarantine_path)
                )
            invalid.unpersist()
            logger.debug(
                "raw batch committed",
                extra={
                    "batch_id": batch_id,
                    "quarantined": quarantined,
                    "duration_ms": int((time.time() - started) * 1000),
                },
            )
        finally:
            decoded.unpersist()

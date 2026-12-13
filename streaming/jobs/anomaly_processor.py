"""Anomaly detection micro-batch processor (``foreachBatch`` on the Silver stream).

Per micro-batch:

1. Load the current rolling baselines (small Delta table, broadcast).
2. Score every event: threshold rules + z-score against its source baseline.
3. Append anomalies to ``gold/anomalies`` (idempotent: txnAppId/txnVersion).
4. Merge the batch's *normal* observations into the baselines and overwrite the
   baseline table (idempotent with the same batch id).

If the driver crashes between steps 3 and 4 the batch is replayed: step 3 is skipped by
Delta, step 4 recomputes from the unchanged baseline, so state stays consistent.
"""

from __future__ import annotations

import logging
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from streaming.anomaly_detection.core import AnomalyRules
from streaming.anomaly_detection.spark_detector import (
    ANOMALY_COLUMNS,
    batch_statistics,
    detect_anomalies,
    merge_baselines,
    score_events,
    threshold_frame,
    zscore_config_frame,
)
from streaming.jobs.batch_context import with_batch_context

logger = logging.getLogger(__name__)


class AnomalyBatchProcessor:
    def __init__(
        self,
        spark: SparkSession,
        rules: AnomalyRules,
        anomalies_path: str,
        baselines_path: str,
        txn_app_id: str,
    ) -> None:
        self.spark = spark
        self.anomalies_path = anomalies_path
        self.baselines_path = baselines_path
        self.txn_app_id = txn_app_id
        self.zscore_cfg = zscore_config_frame(spark, rules).cache()
        self.thresholds = threshold_frame(spark, rules).cache()

    def __call__(self, batch_df: DataFrame, batch_id: int) -> None:
        started = time.time()
        events = batch_df.select(
            "event_id",
            "scenario",
            "event_type",
            "source_id",
            "metric",
            "value",
            "event_time",
            "region",
            "run_id",
            "attributes",
        )
        # A stateless foreachBatch query is only invoked for micro-batches with new Silver
        # files, so no emptiness check (an extra Spark job per batch) is needed.
        t0_ms = int(started * 1000)
        events_ctx = with_batch_context(events, batch_id, t0_ms)
        baselines = self.spark.read.format("delta").load(self.baselines_path).cache()
        scored = score_events(events_ctx, baselines, self.zscore_cfg, self.thresholds).persist()
        new_baselines = None
        try:
            anomalies = detect_anomalies(scored).select(*ANOMALY_COLUMNS)
            (
                anomalies.write.format("delta")
                .mode("append")
                .option("txnAppId", self.txn_app_id)
                .option("txnVersion", batch_id)
                .save(self.anomalies_path)
            )

            merged = merge_baselines(baselines, batch_statistics(scored), self.zscore_cfg)
            new_baselines = (
                with_batch_context(merged.drop("updated_at"), batch_id, t0_ms)
                .select(
                    "scenario",
                    "source_id",
                    "metric",
                    "count",
                    "mean",
                    "m2",
                    F.col("ctx_batch_time").alias("updated_at"),
                )
                .cache()
            )
            # materialise before overwriting the table the merge reads from
            key_count = new_baselines.count()
            (
                new_baselines.coalesce(1)
                .write.format("delta")
                .mode("overwrite")
                .option("txnAppId", self.txn_app_id + "-baselines")
                .option("txnVersion", batch_id)
                .save(self.baselines_path)
            )
            logger.info(
                "anomaly batch processed",
                extra={
                    "batch_id": batch_id,
                    "baseline_keys": key_count,
                    "duration_ms": int((time.time() - started) * 1000),
                },
            )
        finally:
            scored.unpersist()
            baselines.unpersist()
            if new_baselines is not None:
                new_baselines.unpersist()


def anomaly_count_by_label(anomalies: DataFrame) -> DataFrame:
    """Helper for evaluation: anomalies split by ground-truth injection label."""
    return anomalies.groupBy(
        "detector", F.coalesce("injected_label", F.lit("false")).alias("injected")
    ).count()

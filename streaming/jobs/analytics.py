"""Analytics driver: Silver -> Gold aggregates, anomaly detection, anomaly summary.

All queries read the Silver Delta table as a stream (true medallion flow):

* ``gold_<window>``        event-time window aggregates (tumbling + sliding), append mode
* ``anomaly_detection``    threshold + rolling z-score detection -> gold/anomalies
* ``gold_anomaly_summary`` per-minute anomaly counts by scenario/detector/severity

A background thread periodically compacts (OPTIMIZE) and vacuums the tables.
"""

from __future__ import annotations

import logging
import sys
import threading

from config.logging_setup import configure_logging
from config.settings import Settings, get_settings
from storage.delta_tables import TABLES, ensure_tables, optimize_and_vacuum, stable_txn_app_id
from streaming.anomaly_detection.core import AnomalyRules
from streaming.jobs.anomaly_processor import AnomalyBatchProcessor
from streaming.jobs.runtime import StreamLifecycle, build_spark, register_listener, start_in_pool
from streaming.windows.aggregations import anomaly_summary, build_window_specs, windowed_aggregates

logger = logging.getLogger("stream-analytics")


def start_analytics_queries(spark, settings: Settings) -> list:
    lake = settings.lakehouse
    streaming = settings.streaming
    silver = (
        spark.readStream.format("delta").option("maxFilesPerTrigger", 2000).load(lake.silver_events)
    )
    queries = []

    specs = build_window_specs(streaming.tumbling_window_list, streaming.sliding_window_list)
    for spec in specs:
        name = f"gold_{spec.label}"
        queries.append(
            start_in_pool(
                spark,
                name,
                lambda spec=spec, name=name: (
                    windowed_aggregates(silver, spec, streaming.gold_watermark)
                    .writeStream.format("delta")
                    .outputMode("append")
                    .queryName(name)
                    .option("checkpointLocation", lake.checkpoint(name))
                    .trigger(processingTime=streaming.gold_trigger)
                    .start(lake.gold_window_aggregates)
                ),
            )
        )

    rules = AnomalyRules.from_yaml(settings.anomaly.rules_path)
    anomaly_checkpoint = lake.checkpoint("anomaly_detection")
    processor = AnomalyBatchProcessor(
        spark,
        rules,
        lake.gold_anomalies,
        lake.gold_baselines,
        stable_txn_app_id(anomaly_checkpoint, "anomaly_detection"),
    )
    queries.append(
        start_in_pool(
            spark,
            "anomaly_detection",
            lambda: (
                silver.writeStream.queryName("anomaly_detection")
                .option("checkpointLocation", anomaly_checkpoint)
                .foreachBatch(processor)
                .trigger(processingTime=streaming.anomaly_trigger)
                .start()
            ),
        )
    )

    anomalies = spark.readStream.format("delta").load(lake.gold_anomalies)
    queries.append(
        start_in_pool(
            spark,
            "gold_anomaly_summary",
            lambda: (
                anomaly_summary(anomalies, "1 minute", "2 minutes")
                .writeStream.format("delta")
                .outputMode("append")
                .queryName("gold_anomaly_summary")
                .option("checkpointLocation", lake.checkpoint("gold_anomaly_summary"))
                .trigger(processingTime=streaming.gold_trigger)
                .start(lake.gold_anomaly_summary)
            ),
        )
    )
    return queries


def start_maintenance(spark, settings: Settings, stop: threading.Event) -> threading.Thread:
    interval = settings.streaming.maintenance_interval_minutes * 60

    def loop() -> None:
        while not stop.wait(interval):
            results = optimize_and_vacuum(spark, settings.lakehouse)
            logger.info("table maintenance finished", extra={"results": results})

    thread = threading.Thread(target=loop, name="delta-maintenance", daemon=True)
    if interval > 0:
        thread.start()
    return thread


def main() -> int:
    configure_logging("stream-analytics")
    settings = get_settings()
    spark = build_spark(
        "reti-analytics",
        settings,
        settings.streaming.analytics_cores_max,
        settings.streaming.analytics_executor_memory,
        # baseline table is rewritten every batch; allow short VACUUM retention for it
        extra_conf={"spark.databricks.delta.retentionDurationCheck.enabled": "false"},
    )
    lifecycle = StreamLifecycle(spark)
    lifecycle.install_signal_handlers()
    ensure_tables(spark, settings.lakehouse, list(TABLES))
    register_listener(spark, settings)
    queries = start_analytics_queries(spark, settings)
    start_maintenance(spark, settings, lifecycle.stop_requested)
    code = lifecycle.run(queries)
    logger.info("analytics driver exiting", extra={"exit_code": code})
    return code


if __name__ == "__main__":
    sys.exit(main())

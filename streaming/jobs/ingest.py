"""Ingestion driver: Kafka -> Bronze + Quarantine, Kafka -> Silver.

Two independent streaming queries consume the same Kafka topics, each with its own
checkpoint (and therefore its own processed offsets):

* ``bronze_ingest``  raw records + Kafka metadata -> Bronze, and records failing
                     validation -> Quarantine (idempotent ``foreachBatch``,
                     see ``raw_writer.py``)
* ``silver_events``  validated, normalised, de-duplicated events -> Silver
                     (idempotent ``foreachBatch``, see ``silver_writer.py``)

Silver reads Kafka directly instead of tailing the Bronze table: this removes one Delta
commit + polling hop from the latency-critical path, while Bronze remains the
replayable raw archive of the very same immutable log.
"""

from __future__ import annotations

import sys

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQuery

from config.logging_setup import configure_logging
from config.settings import Settings, get_settings, parse_duration
from storage.delta_tables import ensure_tables, stable_txn_app_id
from streaming.jobs.raw_writer import RawBatchWriter
from streaming.jobs.runtime import (
    StreamLifecycle,
    build_spark,
    read_kafka,
    register_listener,
    start_in_pool,
)
from streaming.jobs.silver_writer import SilverBatchWriter
from streaming.transformations.normalization import deduplicate_events, normalize_events
from streaming.transformations.parsing import decode_kafka_records, parse_events
from streaming.transformations.validation import valid_events, with_validation


def start_ingest_queries(spark: SparkSession, settings: Settings) -> list[StreamingQuery]:
    lake = settings.lakehouse
    streaming = settings.streaming
    trigger = {"processingTime": streaming.ingest_trigger}
    skew = parse_duration(streaming.max_future_skew)

    decoded = decode_kafka_records(read_kafka(spark, settings))

    raw_checkpoint = lake.checkpoint("bronze_ingest")
    raw_writer = RawBatchWriter(
        bronze_path=lake.bronze_events,
        quarantine_path=lake.silver_quarantine,
        txn_app_id=stable_txn_app_id(raw_checkpoint, "bronze_ingest"),
        max_future_skew_seconds=skew,
    )
    bronze = start_in_pool(
        spark,
        "bronze",
        lambda: (
            decoded.writeStream.queryName("bronze_ingest")
            .option("checkpointLocation", raw_checkpoint)
            .foreachBatch(raw_writer)
            .trigger(processingTime=streaming.bronze_trigger)
            .start()
        ),
    )

    silver_stream = deduplicate_events(
        normalize_events(
            valid_events(with_validation(parse_events(decoded), skew)),
            parse_duration(streaming.late_event_threshold),
        ),
        streaming.dedup_watermark,
    )
    silver_checkpoint = lake.checkpoint("silver_events")
    silver_writer = SilverBatchWriter(
        table_path=lake.silver_events,
        txn_app_id=stable_txn_app_id(silver_checkpoint, "silver_events"),
        commit_log=lake.metrics_root / "silver_commits.jsonl",
        bucket_ms=settings.monitoring.latency_bucket_ms,
        scheduler_pool="silver",
    )
    silver = start_in_pool(
        spark,
        "silver",
        lambda: (
            silver_stream.writeStream.queryName("silver_events")
            .option("checkpointLocation", silver_checkpoint)
            .foreachBatch(silver_writer)
            .trigger(**trigger)
            .start()
        ),
    )
    return [bronze, silver]


def main() -> int:
    log = configure_logging("stream-ingest")
    settings = get_settings()
    spark = build_spark(
        "reti-ingest",
        settings,
        settings.streaming.ingest_cores_max,
        settings.streaming.ingest_executor_memory,
    )
    lifecycle = StreamLifecycle(spark)
    lifecycle.install_signal_handlers()
    ensure_tables(
        spark, settings.lakehouse, ["bronze_events", "silver_events", "silver_quarantine"]
    )
    register_listener(spark, settings)
    queries = start_ingest_queries(spark, settings)
    code = lifecycle.run(queries)
    log.info("ingest driver exiting", extra={"exit_code": code})
    return code


if __name__ == "__main__":
    sys.exit(main())

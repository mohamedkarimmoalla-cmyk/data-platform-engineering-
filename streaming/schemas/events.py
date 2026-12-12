"""Spark schemas for every layer of the lakehouse."""

from __future__ import annotations

from pyspark.sql.types import (
    ArrayType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

SUPPORTED_SCHEMA_VERSIONS = (1,)
CORRUPT_RECORD_COLUMN = "_corrupt_record"

# Payload contract produced by the event producers (see producers/generators.py).
EVENT_PAYLOAD_SCHEMA = StructType(
    [
        StructField("schema_version", IntegerType()),
        StructField("event_id", StringType()),
        StructField("scenario", StringType()),
        StructField("event_type", StringType()),
        StructField("source_id", StringType()),
        StructField("event_ts", StringType()),
        StructField("produced_ts", StringType()),
        StructField("metric", StringType()),
        StructField("value", DoubleType()),
        StructField("unit", StringType()),
        StructField("attributes", MapType(StringType(), StringType())),
        StructField("run_id", StringType()),
    ]
)

# Same schema plus the corrupt-record column used by PERMISSIVE parsing.
EVENT_PARSE_SCHEMA = StructType(
    [
        *EVENT_PAYLOAD_SCHEMA.fields,
        StructField(CORRUPT_RECORD_COLUMN, StringType()),
    ]
)

BRONZE_SCHEMA = StructType(
    [
        StructField("kafka_key", StringType()),
        StructField("raw_value", StringType()),
        StructField("topic", StringType()),
        StructField("partition", IntegerType()),
        StructField("offset", LongType()),
        StructField("kafka_timestamp", TimestampType()),
        StructField("ingested_at", TimestampType()),
        StructField("ingest_date", DateType()),
    ]
)

SILVER_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("schema_version", IntegerType()),
        StructField("scenario", StringType()),
        StructField("event_type", StringType()),
        StructField("source_id", StringType()),
        StructField("metric", StringType()),
        StructField("value", DoubleType()),
        StructField("unit", StringType()),
        StructField("region", StringType()),
        StructField("attributes", MapType(StringType(), StringType())),
        StructField("run_id", StringType()),
        StructField("event_time", TimestampType()),
        StructField("produced_time", TimestampType()),
        StructField("ingestion_time", TimestampType()),
        StructField("processing_time", TimestampType()),
        StructField("ingestion_lag_ms", LongType()),
        StructField("is_late", IntegerType()),
        StructField("topic", StringType()),
        StructField("partition", IntegerType()),
        StructField("offset", LongType()),
        StructField("batch_id", LongType()),
        StructField("event_date", DateType()),
    ]
)

QUARANTINE_SCHEMA = StructType(
    [
        StructField("raw_value", StringType()),
        StructField("validation_errors", ArrayType(StringType())),
        StructField("topic", StringType()),
        StructField("partition", IntegerType()),
        StructField("offset", LongType()),
        StructField("kafka_timestamp", TimestampType()),
        StructField("quarantined_at", TimestampType()),
        StructField("quarantine_date", DateType()),
    ]
)

GOLD_WINDOW_SCHEMA = StructType(
    [
        StructField("window_spec", StringType()),
        StructField("window_start", TimestampType()),
        StructField("window_end", TimestampType()),
        StructField("window_seconds", IntegerType()),
        StructField("slide_seconds", IntegerType()),
        StructField("scenario", StringType()),
        StructField("event_type", StringType()),
        StructField("metric", StringType()),
        StructField("event_count", LongType()),
        StructField("source_count", LongType()),
        StructField("late_event_count", LongType()),
        StructField("value_sum", DoubleType()),
        StructField("value_avg", DoubleType()),
        StructField("value_min", DoubleType()),
        StructField("value_max", DoubleType()),
        StructField("value_stddev", DoubleType()),
        StructField("value_p95", DoubleType()),
        StructField("window_date", DateType()),
    ]
)

ANOMALY_SCHEMA = StructType(
    [
        StructField("anomaly_id", StringType(), False),
        StructField("detector", StringType()),
        StructField("severity", StringType()),
        StructField("severity_rank", IntegerType()),
        StructField("scenario", StringType()),
        StructField("event_type", StringType()),
        StructField("source_id", StringType()),
        StructField("metric", StringType()),
        StructField("value", DoubleType()),
        StructField("event_id", StringType()),
        StructField("event_time", TimestampType()),
        StructField("detected_at", TimestampType()),
        StructField("baseline_mean", DoubleType()),
        StructField("baseline_std", DoubleType()),
        StructField("baseline_count", DoubleType()),
        StructField("z_score", DoubleType()),
        StructField("threshold", DoubleType()),
        StructField("message", StringType()),
        StructField("region", StringType()),
        StructField("run_id", StringType()),
        StructField("injected_label", StringType()),
        StructField("anomaly_date", DateType()),
    ]
)

BASELINE_SCHEMA = StructType(
    [
        StructField("scenario", StringType(), False),
        StructField("source_id", StringType(), False),
        StructField("metric", StringType(), False),
        StructField("count", DoubleType()),
        StructField("mean", DoubleType()),
        StructField("m2", DoubleType()),
        StructField("updated_at", TimestampType()),
    ]
)

ANOMALY_SUMMARY_SCHEMA = StructType(
    [
        StructField("window_start", TimestampType()),
        StructField("window_end", TimestampType()),
        StructField("scenario", StringType()),
        StructField("detector", StringType()),
        StructField("severity", StringType()),
        StructField("anomaly_count", LongType()),
        StructField("source_count", LongType()),
        StructField("max_abs_z", DoubleType()),
        StructField("window_date", DateType()),
    ]
)

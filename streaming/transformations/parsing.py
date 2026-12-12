"""Kafka record decoding and JSON deserialisation."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from streaming.schemas.events import CORRUPT_RECORD_COLUMN, EVENT_PARSE_SCHEMA

KAFKA_METADATA_COLUMNS = ("topic", "partition", "offset", "kafka_timestamp")


def decode_kafka_records(kafka_df: DataFrame) -> DataFrame:
    """Project the Kafka source columns into strings + ingestion metadata.

    ``kafka_timestamp`` is the broker LogAppendTime (ingestion time) because topics are
    created with ``message.timestamp.type=LogAppendTime``.
    """
    return kafka_df.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_value"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    )


def to_bronze(decoded_df: DataFrame, ingested_at: Column | None = None) -> DataFrame:
    """Bronze keeps the payload untouched plus ingestion metadata.

    ``ingested_at`` defaults to ``current_timestamp()``; streaming writers pass the
    batch-context time column instead (see ``streaming/jobs/batch_context.py``).
    """
    return decoded_df.select(
        "kafka_key",
        "raw_value",
        *KAFKA_METADATA_COLUMNS,
        (F.current_timestamp() if ingested_at is None else ingested_at).alias("ingested_at"),
        F.to_date("kafka_timestamp").alias("ingest_date"),
    )


def parse_events(decoded_df: DataFrame) -> DataFrame:
    """Deserialise JSON payloads with an enforced schema.

    Parsing is PERMISSIVE: malformed payloads (invalid JSON, wrong field types) do not
    fail the stream; the raw text lands in ``_corrupt_record`` so validation can route
    the record to quarantine.
    """
    parsed = F.from_json(
        F.col("raw_value"),
        EVENT_PARSE_SCHEMA,
        {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": CORRUPT_RECORD_COLUMN},
    )
    # Keep every decoded column except the key (e.g. batch-context columns added upstream).
    carried = [c for c in decoded_df.columns if c != "kafka_key"]
    # ``select("payload.*")`` would let the optimizer inline ``from_json`` into every field
    # access (CollapseProject treats struct-field extraction as free), so each row was
    # parsed ~28 times (measured on the optimized plan; it dominated executor CPU).
    # A generator is an optimisation barrier: ``inline(array(struct))`` parses exactly
    # once and expands the struct fields as top-level columns (one output row per input).
    return decoded_df.select(*carried, F.inline(F.array(parsed)))

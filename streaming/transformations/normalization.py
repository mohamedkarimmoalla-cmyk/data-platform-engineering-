"""Normalisation, enrichment and de-duplication of validated events (Silver layer)."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming.schemas.events import SILVER_SCHEMA

FAHRENHEIT_UNITS = ("fahrenheit", "f", "degf", "°f")

SILVER_COLUMNS = [field.name for field in SILVER_SCHEMA.fields]


def normalize_events(valid_df: DataFrame, late_threshold_seconds: int) -> DataFrame:
    """Canonicalise identifiers/units and attach the three notions of time.

    * event_time      - when the event happened (from the payload)
    * ingestion_time  - when Kafka appended it to the log (LogAppendTime)
    * processing_time - Spark micro-batch time (assigned by the Silver writer)
    """
    unit = F.lower(F.trim(F.col("unit")))
    is_fahrenheit = unit.isin(*FAHRENHEIT_UNITS)
    df = (
        valid_df.withColumn("scenario", F.lower(F.trim("scenario")))
        .withColumn("event_type", F.lower(F.trim("event_type")))
        .withColumn("source_id", F.trim("source_id"))
        .withColumn("metric", F.lower(F.trim(F.coalesce(F.col("metric"), F.lit("value")))))
        .withColumn(
            "value",
            F.when(is_fahrenheit, (F.col("value") - 32.0) * 5.0 / 9.0).otherwise(F.col("value")),
        )
        .withColumn("unit", F.when(is_fahrenheit, F.lit("celsius")).otherwise(unit))
        .withColumn(
            "attributes", F.coalesce(F.col("attributes"), F.create_map().cast("map<string,string>"))
        )
        .withColumn("region", F.coalesce(F.col("attributes")["region"], F.lit("unknown")))
        .withColumn("produced_time", F.to_timestamp("produced_ts"))
        .withColumn("ingestion_time", F.col("kafka_timestamp"))
        # filled per micro-batch by the Silver writer (batch context, no codegen churn)
        .withColumn("processing_time", F.lit(None).cast("timestamp"))
        .withColumn(
            "ingestion_lag_ms", F.expr("unix_millis(ingestion_time) - unix_millis(event_time)")
        )
        .withColumn(
            "is_late", (F.col("ingestion_lag_ms") > late_threshold_seconds * 1000).cast("int")
        )
        .withColumn("event_date", F.to_date("event_time"))
        .withColumn("batch_id", F.lit(None).cast("long"))
    )
    return df.select(*SILVER_COLUMNS)


def deduplicate_events(df: DataFrame, watermark: str) -> DataFrame:
    """Drop duplicate ``event_id``s seen within the event-time watermark.

    ``dropDuplicatesWithinWatermark`` (Spark >= 3.5) keeps state for each event_id only
    until the watermark passes, bounding state size. Records arriving later than the
    watermark are dropped by Spark and reported as ``numRowsDroppedByWatermark``.
    """
    if not df.isStreaming:  # batch re-processing / backfills: plain de-duplication
        return df.dropDuplicates(["event_id"])
    return df.withWatermark("event_time", watermark).dropDuplicatesWithinWatermark(["event_id"])

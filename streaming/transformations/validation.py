"""Schema/data validation: every record gets an explicit list of validation errors."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from config.settings import SCENARIOS
from streaming.schemas.events import CORRUPT_RECORD_COLUMN, SUPPORTED_SCHEMA_VERSIONS

VALIDATION_ERRORS = (
    "malformed_json",
    "unsupported_schema_version",
    "missing_event_id",
    "missing_scenario",
    "unknown_scenario",
    "missing_event_type",
    "missing_source_id",
    "missing_event_ts",
    "invalid_event_ts",
    "future_event_ts",
    "missing_value",
    "non_finite_value",
)


def parse_event_time(ts_col: Column) -> Column:
    """Event time from either ISO-8601 strings or epoch-millisecond strings.

    Legacy IoT firmware sends epoch milliseconds; everything else sends ISO-8601 UTC.
    Unparseable values yield NULL (and are reported as ``invalid_event_ts``).
    """
    trimmed = F.trim(ts_col)
    epoch_ms = F.when(trimmed.rlike(r"^\d{12,14}$"), F.timestamp_millis(trimmed.cast("long")))
    return F.coalesce(epoch_ms, F.to_timestamp(trimmed))


def _blank(column: str) -> Column:
    return F.col(column).isNull() | (F.trim(F.col(column)) == "")


def with_validation(parsed_df: DataFrame, max_future_skew_seconds: int) -> DataFrame:
    """Add ``event_time`` and ``validation_errors`` (empty array == valid)."""
    df = parsed_df.withColumn("event_time", parse_event_time(F.col("event_ts")))
    value = F.col("value")
    checks: list[tuple[Column, str]] = [
        (F.col(CORRUPT_RECORD_COLUMN).isNotNull(), "malformed_json"),
        (
            F.col("schema_version").isNotNull()
            & ~F.col("schema_version").isin(*SUPPORTED_SCHEMA_VERSIONS),
            "unsupported_schema_version",
        ),
        (_blank("event_id"), "missing_event_id"),
        (_blank("scenario"), "missing_scenario"),
        (
            F.col("scenario").isNotNull() & ~F.lower(F.trim(F.col("scenario"))).isin(*SCENARIOS),
            "unknown_scenario",
        ),
        (_blank("event_type"), "missing_event_type"),
        (_blank("source_id"), "missing_source_id"),
        (_blank("event_ts"), "missing_event_ts"),
        (~_blank("event_ts") & F.col("event_time").isNull(), "invalid_event_ts"),
        (
            F.col("event_time")
            > F.col("kafka_timestamp") + F.expr(f"INTERVAL {int(max_future_skew_seconds)} SECONDS"),
            "future_event_ts",
        ),
        (value.isNull() & F.col(CORRUPT_RECORD_COLUMN).isNull(), "missing_value"),
        (F.isnan(value) | (F.abs(value) == float("inf")), "non_finite_value"),
    ]
    errors = F.array_compact(F.array(*[F.when(cond, F.lit(name)) for cond, name in checks]))
    return df.withColumn("validation_errors", errors)


def valid_events(validated_df: DataFrame) -> DataFrame:
    return validated_df.filter(F.size("validation_errors") == 0)


def invalid_events(validated_df: DataFrame, quarantined_at: Column | None = None) -> DataFrame:
    """Rows to quarantine, in the quarantine table layout."""
    now = F.current_timestamp() if quarantined_at is None else quarantined_at
    return validated_df.filter(F.size("validation_errors") > 0).select(
        "raw_value",
        "validation_errors",
        "topic",
        "partition",
        "offset",
        "kafka_timestamp",
        now.alias("quarantined_at"),
        F.to_date(F.coalesce(F.col("kafka_timestamp"), now)).alias("quarantine_date"),
    )

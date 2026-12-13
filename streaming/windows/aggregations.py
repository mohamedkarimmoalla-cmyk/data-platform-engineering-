"""Event-time window aggregations for the Gold layer."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from config.settings import parse_duration


@dataclass(frozen=True)
class WindowSpec:
    """A tumbling (``slide is None``) or sliding event-time window."""

    duration: str
    slide: str | None = None

    @property
    def seconds(self) -> int:
        return parse_duration(self.duration)

    @property
    def slide_seconds(self) -> int:
        return parse_duration(self.slide) if self.slide else self.seconds

    @property
    def label(self) -> str:
        if self.slide:
            return f"sliding_{_short(self.seconds)}_every_{_short(self.slide_seconds)}"
        return f"tumbling_{_short(self.seconds)}"


def _short(seconds: int) -> str:
    if seconds % 3600 == 0:
        return f"{seconds // 3600}h"
    if seconds % 60 == 0:
        return f"{seconds // 60}m"
    return f"{seconds}s"


def build_window_specs(tumbling: list[str], sliding: list[tuple[str, str]]) -> list[WindowSpec]:
    specs = [WindowSpec(d) for d in tumbling] + [WindowSpec(d, s) for d, s in sliding]
    labels = [s.label for s in specs]
    if len(set(labels)) != len(labels):
        raise ValueError(f"Duplicate window definitions: {labels}")
    return specs


def all_window_aggregates(
    silver_df: DataFrame, specs: list[WindowSpec], watermark: str
) -> DataFrame:
    """Every window specification in **one** streaming query (union of aggregations).

    One query means one read of the Silver source per trigger, one checkpoint, one Gold
    commit and one set of per-batch fixed costs, instead of one of each per window
    specification (measured: ~5 s of fixed cost per query and trigger, even when idle).
    The watermark is defined once, so all specifications finalise windows consistently.
    """
    if not specs:
        raise ValueError("at least one window specification is required")
    watermarked = silver_df.withWatermark("event_time", watermark)
    result = windowed_aggregates(watermarked, specs[0], None)
    for spec in specs[1:]:
        result = result.unionByName(windowed_aggregates(watermarked, spec, None))
    return result


def windowed_aggregates(silver_df: DataFrame, spec: WindowSpec, watermark: str | None) -> DataFrame:
    """Aggregate Silver events per (window, scenario, event_type, metric).

    Uses the event-time column, so results are independent of arrival order as long as
    events arrive before the watermark. In streaming append mode a window is emitted once
    ``watermark > window_end`` and is never updated afterwards. ``watermark=None`` means
    the input already carries an event-time watermark.
    """
    window_col = (
        F.window("event_time", spec.duration, spec.slide)
        if spec.slide
        else F.window("event_time", spec.duration)
    )
    source = silver_df if watermark is None else silver_df.withWatermark("event_time", watermark)
    aggregated = source.groupBy(window_col.alias("window"), "scenario", "event_type", "metric").agg(
        F.count(F.lit(1)).alias("event_count"),
        F.approx_count_distinct("source_id").alias("source_count"),
        F.sum("is_late").cast("long").alias("late_event_count"),
        F.sum("value").alias("value_sum"),
        F.avg("value").alias("value_avg"),
        F.min("value").alias("value_min"),
        F.max("value").alias("value_max"),
        F.stddev_samp("value").alias("value_stddev"),
        F.percentile_approx("value", 0.95, 1000).alias("value_p95"),
    )
    return aggregated.select(
        F.lit(spec.label).alias("window_spec"),
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.lit(spec.seconds).cast("int").alias("window_seconds"),
        F.lit(spec.slide_seconds).cast("int").alias("slide_seconds"),
        "scenario",
        "event_type",
        "metric",
        F.col("event_count").cast("long").alias("event_count"),
        F.col("source_count").cast("long").alias("source_count"),
        "late_event_count",
        "value_sum",
        "value_avg",
        "value_min",
        "value_max",
        "value_stddev",
        F.col("value_p95").cast("double").alias("value_p95"),
        F.to_date("window.start").alias("window_date"),
    )


def anomaly_summary(anomalies_df: DataFrame, window_duration: str, watermark: str) -> DataFrame:
    """Gold summary: anomalies per minute, scenario, detector and severity."""
    return (
        anomalies_df.withWatermark("event_time", watermark)
        .groupBy(
            F.window("event_time", window_duration).alias("window"),
            "scenario",
            "detector",
            "severity",
        )
        .agg(
            F.count(F.lit(1)).alias("anomaly_count"),
            F.approx_count_distinct("source_id").alias("source_count"),
            F.max(F.abs("z_score")).alias("max_abs_z"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "scenario",
            "detector",
            "severity",
            F.col("anomaly_count").cast("long").alias("anomaly_count"),
            F.col("source_count").cast("long").alias("source_count"),
            "max_abs_z",
            F.to_date("window.start").alias("window_date"),
        )
    )

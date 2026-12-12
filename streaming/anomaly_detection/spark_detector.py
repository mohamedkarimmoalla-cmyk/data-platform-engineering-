"""Spark implementation of threshold and rolling z-score anomaly detection.

All logic is expressed with native column expressions (no Python UDFs), so it runs on
the executors at JVM speed. Formulas mirror ``core.py``.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from config.settings import SCENARIOS
from streaming.anomaly_detection.core import AnomalyRules, Severity
from streaming.schemas.events import ANOMALY_SCHEMA

KEY_COLUMNS = ["scenario", "source_id", "metric"]
ANOMALY_COLUMNS = [f.name for f in ANOMALY_SCHEMA.fields]

_ZSCORE_CONFIG_SCHEMA = StructType(
    [
        StructField("scenario", StringType(), False),
        StructField("z_medium", DoubleType()),
        StructField("z_high", DoubleType()),
        StructField("z_critical", DoubleType()),
        StructField("min_observations", DoubleType()),
        StructField("max_effective_count", DoubleType()),
        StructField("min_std", DoubleType()),
    ]
)

_THRESHOLD_SCHEMA = StructType(
    [
        StructField("scenario", StringType(), False),
        StructField("metric", StringType(), False),
        StructField("rule_min", DoubleType()),
        StructField("rule_max", DoubleType()),
        StructField("rule_severity", StringType()),
        StructField("rule_description", StringType()),
    ]
)


def severity_rank(severity: Column) -> Column:
    expr = None
    for level in Severity:
        expr = (
            F.when(severity == level.label, F.lit(level.value))
            if expr is None
            else expr.when(severity == level.label, F.lit(level.value))
        )
    return expr.cast(IntegerType())


def zscore_config_frame(spark: SparkSession, rules: AnomalyRules) -> DataFrame:
    rows = []
    for scenario in SCENARIOS:
        cfg = rules.zscore_for(scenario)
        rows.append(
            (
                scenario,
                float(cfg.medium),
                float(cfg.high),
                float(cfg.critical),
                float(cfg.min_observations),
                float(cfg.max_effective_count),
                float(cfg.min_std),
            )
        )
    return spark.createDataFrame(rows, _ZSCORE_CONFIG_SCHEMA)


def threshold_frame(spark: SparkSession, rules: AnomalyRules) -> DataFrame:
    rows = [
        (r.scenario, r.metric, r.min, r.max, r.severity.label, r.description)
        for r in rules.thresholds
    ]
    return spark.createDataFrame(rows, _THRESHOLD_SCHEMA)


def score_events(
    events: DataFrame, baselines: DataFrame, zscore_cfg: DataFrame, thresholds: DataFrame
) -> DataFrame:
    """Attach baseline statistics, z-score severities and threshold violations."""
    base = baselines.select(
        *KEY_COLUMNS,
        F.col("count").alias("baseline_count"),
        F.col("mean").alias("baseline_mean"),
        F.when(
            F.col("count") > 1, F.sqrt(F.greatest(F.col("m2") / (F.col("count") - 1), F.lit(0.0)))
        )
        .otherwise(F.lit(None).cast("double"))
        .alias("baseline_std"),
    )
    scored = (
        events.join(F.broadcast(base), KEY_COLUMNS, "left")
        .join(F.broadcast(zscore_cfg), ["scenario"], "left")
        .join(F.broadcast(thresholds), ["scenario", "metric"], "left")
    )
    effective_std = F.greatest(F.coalesce(F.col("baseline_std"), F.lit(0.0)), F.col("min_std"))
    z = F.when(
        F.col("baseline_count") >= F.col("min_observations"),
        (F.col("value") - F.col("baseline_mean")) / effective_std,
    )
    scored = scored.withColumn("z_score", z)
    abs_z = F.abs(F.col("z_score"))
    scored = scored.withColumn(
        "z_severity",
        F.when(abs_z >= F.col("z_critical"), F.lit(Severity.CRITICAL.label))
        .when(abs_z >= F.col("z_high"), F.lit(Severity.HIGH.label))
        .when(abs_z >= F.col("z_medium"), F.lit(Severity.MEDIUM.label)),
    )
    violated = F.when(
        F.col("rule_max").isNotNull() & (F.col("value") > F.col("rule_max")), F.col("rule_max")
    ).when(F.col("rule_min").isNotNull() & (F.col("value") < F.col("rule_min")), F.col("rule_min"))
    return scored.withColumn("threshold_limit", violated)


def _now(df: DataFrame) -> Column:
    """Batch-context time when available (see streaming/jobs/batch_context.py)."""
    return F.col("ctx_batch_time") if "ctx_batch_time" in df.columns else F.current_timestamp()


def _anomaly_rows(
    df: DataFrame, detector: str, severity: Column, threshold: Column, message: Column
) -> DataFrame:
    return df.select(
        F.sha2(F.concat_ws("|", "event_id", F.lit(detector), "metric"), 256).alias("anomaly_id"),
        F.lit(detector).alias("detector"),
        severity.alias("severity"),
        severity_rank(severity).alias("severity_rank"),
        "scenario",
        "event_type",
        "source_id",
        "metric",
        "value",
        "event_id",
        "event_time",
        _now(df).alias("detected_at"),
        "baseline_mean",
        "baseline_std",
        "baseline_count",
        "z_score",
        threshold.cast("double").alias("threshold"),
        message.alias("message"),
        "region",
        "run_id",
        F.col("attributes")["injected_anomaly"].alias("injected_label"),
        F.to_date("event_time").alias("anomaly_date"),
    )


def threshold_anomalies(scored: DataFrame) -> DataFrame:
    flagged = scored.filter(F.col("threshold_limit").isNotNull())
    direction = F.when(F.col("value") > F.col("threshold_limit"), F.lit("above")).otherwise(
        F.lit("below")
    )
    message = F.format_string(
        "%s: %s=%.3f is %s the limit %.3f",
        F.col("rule_description"),
        F.col("metric"),
        F.col("value"),
        direction,
        F.col("threshold_limit"),
    )
    return _anomaly_rows(
        flagged, "threshold", F.col("rule_severity"), F.col("threshold_limit"), message
    )


def zscore_anomalies(scored: DataFrame) -> DataFrame:
    flagged = scored.filter(F.col("z_severity").isNotNull())
    message = F.format_string(
        "%s=%.3f deviates %.2f sigma from the rolling baseline (mean=%.3f, std=%.3f, n=%.0f)",
        F.col("metric"),
        F.col("value"),
        F.col("z_score"),
        F.col("baseline_mean"),
        F.col("baseline_std"),
        F.col("baseline_count"),
    )
    limit = F.col("z_medium")
    return _anomaly_rows(flagged, "zscore", F.col("z_severity"), limit, message)


def detect_anomalies(scored: DataFrame) -> DataFrame:
    return threshold_anomalies(scored).unionByName(zscore_anomalies(scored))


def batch_statistics(scored: DataFrame) -> DataFrame:
    """Per-key statistics of *normal* observations in the batch.

    Points flagged as anomalous are excluded so that injected spikes do not inflate the
    baseline they are compared against.
    """
    normal = scored.filter(F.col("z_severity").isNull() & F.col("threshold_limit").isNull())
    return normal.groupBy(*KEY_COLUMNS).agg(
        F.count(F.lit(1)).cast("double").alias("b_count"),
        F.avg("value").alias("b_mean"),
        (F.var_pop("value") * F.count(F.lit(1))).alias("b_m2"),
    )


def merge_baselines(
    baselines: DataFrame,
    batch_stats: DataFrame,
    zscore_cfg: DataFrame,
    now: Column | None = None,
) -> DataFrame:
    """Merge batch statistics into the rolling baselines (Chan + effective-count cap)."""
    old = baselines.select(
        *KEY_COLUMNS,
        F.col("count").alias("a_count"),
        F.col("mean").alias("a_mean"),
        F.col("m2").alias("a_m2"),
    )
    merged = old.join(batch_stats, KEY_COLUMNS, "full_outer").join(
        F.broadcast(zscore_cfg.select("scenario", "max_effective_count")), ["scenario"], "left"
    )
    na = F.coalesce(F.col("a_count"), F.lit(0.0))
    cap = F.coalesce(F.col("max_effective_count"), na)
    na_eff = F.least(na, cap)
    m2a_eff = F.when(na > 0, F.coalesce(F.col("a_m2"), F.lit(0.0)) * na_eff / na).otherwise(0.0)
    nb = F.coalesce(F.col("b_count"), F.lit(0.0))
    ma = F.coalesce(F.col("a_mean"), F.lit(0.0))
    mb = F.coalesce(F.col("b_mean"), F.lit(0.0))
    m2b = F.coalesce(F.col("b_m2"), F.lit(0.0))
    n = na_eff + nb
    delta = mb - ma
    return merged.select(
        *KEY_COLUMNS,
        n.alias("count"),
        F.when(n > 0, (ma * na_eff + mb * nb) / n).otherwise(F.lit(0.0)).alias("mean"),
        F.when(n > 0, m2a_eff + m2b + delta * delta * na_eff * nb / n)
        .otherwise(F.lit(0.0))
        .alias("m2"),
        (F.current_timestamp() if now is None else now).alias("updated_at"),
    )

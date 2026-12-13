"""Spark anomaly detector tests, cross-checked against the pure-Python core."""

from __future__ import annotations

import random
from datetime import datetime

import pytest

from streaming.anomaly_detection.core import AnomalyRules, RunningStats

pytestmark = pytest.mark.spark

RULES = AnomalyRules.from_dict(
    {
        "zscore": {
            "default": {
                "medium": 3.0,
                "high": 4.5,
                "critical": 6.0,
                "min_observations": 30,
                "max_effective_count": 200,
                "min_std": 0.0001,
            },
            "overrides": {"finance": {"medium": 4.0, "high": 6.0, "critical": 9.0}},
        },
        "thresholds": [
            {
                "scenario": "infra",
                "metric": "cpu_pct",
                "max": 95.0,
                "severity": "high",
                "description": "CPU saturation",
            }
        ],
    }
)
EMPTY_BASELINES = (
    "scenario string, source_id string, metric string, count double, "
    "mean double, m2 double, updated_at timestamp"
)


def _events(spark, rows):
    data = [
        (
            f"id-{i}",
            scenario,
            "evt",
            source,
            metric,
            float(value),
            datetime(2026, 1, 1, 12, 0, i % 60),
            "emea",
            "run",
            {"k": "v"},
        )
        for i, (scenario, source, metric, value) in enumerate(rows)
    ]
    return spark.createDataFrame(
        data,
        "event_id string, scenario string, event_type string, source_id string, "
        "metric string, value double, event_time timestamp, region string, "
        "run_id string, attributes map<string,string>",
    )


def _frames(spark):
    from streaming.anomaly_detection.spark_detector import threshold_frame, zscore_config_frame

    return zscore_config_frame(spark, RULES), threshold_frame(spark, RULES)


def test_threshold_detection_without_baseline(spark) -> None:
    from streaming.anomaly_detection.spark_detector import detect_anomalies, score_events

    zcfg, thresholds = _frames(spark)
    events = _events(spark, [("infra", "h1", "cpu_pct", 50.0), ("infra", "h1", "cpu_pct", 99.0)])
    baselines = spark.createDataFrame([], EMPTY_BASELINES)
    anomalies = detect_anomalies(score_events(events, baselines, zcfg, thresholds)).collect()
    assert len(anomalies) == 1
    a = anomalies[0]
    assert (a["detector"], a["severity"], a["severity_rank"]) == ("threshold", "high", 3)
    assert a["threshold"] == 95.0
    assert "CPU saturation" in a["message"]
    assert a["z_score"] is None  # baseline still warming up
    assert len(a["anomaly_id"]) == 64


def test_spark_baseline_merge_matches_python_core(spark) -> None:
    from streaming.anomaly_detection.spark_detector import (
        batch_statistics,
        merge_baselines,
        score_events,
    )

    rng = random.Random(5)
    zcfg, thresholds = _frames(spark)
    expected = RunningStats()
    baselines = spark.createDataFrame([], EMPTY_BASELINES)
    for _ in range(4):  # four micro-batches of 120 normal readings
        # bounded noise (|z| < 2): no point is flagged, so every value feeds the baseline
        values = [rng.uniform(17.0, 23.0) for _ in range(120)]
        scored = score_events(
            _events(spark, [("iot", "s1", "temperature_c", v) for v in values]),
            baselines,
            zcfg,
            thresholds,
        )
        baselines = merge_baselines(baselines, batch_statistics(scored), zcfg).localCheckpoint()
        expected = expected.merge(RunningStats.from_values(values), max_effective_count=200)
    row = baselines.collect()[0]
    assert row["count"] == pytest.approx(expected.count)
    assert row["mean"] == pytest.approx(expected.mean)
    assert row["m2"] == pytest.approx(expected.m2)


def test_zscore_detection_and_per_scenario_thresholds(spark) -> None:
    from streaming.anomaly_detection.spark_detector import detect_anomalies, score_events

    zcfg, thresholds = _frames(spark)
    # baseline: mean 100, std 10, 1000 observations -> m2 = var * (n - 1)
    baselines = spark.createDataFrame(
        [
            ("iot", "s1", "temperature_c", 1000.0, 100.0, 100.0 * 999, None),
            ("finance", "m1", "amount_usd", 1000.0, 100.0, 100.0 * 999, None),
            ("iot", "s2", "temperature_c", 10.0, 100.0, 100.0 * 9, None),
        ],
        EMPTY_BASELINES,
    )
    events = _events(
        spark,
        [
            ("iot", "s1", "temperature_c", 125.0),  # z = 2.5 -> normal
            ("iot", "s1", "temperature_c", 135.0),  # z = 3.5 -> medium
            ("iot", "s1", "temperature_c", 50.0),  # z = -5 -> high
            ("iot", "s1", "temperature_c", 170.0),  # z = 7 -> critical
            ("finance", "m1", "amount_usd", 135.0),  # z = 3.5 but finance needs 4 -> normal
            ("finance", "m1", "amount_usd", 150.0),  # z = 5 -> medium for finance
            ("iot", "s2", "temperature_c", 500.0),  # baseline warming up -> ignored
        ],
    )
    scored = score_events(events, baselines, zcfg, thresholds)
    found = {(r["scenario"], r["value"]): r for r in detect_anomalies(scored).collect()}
    assert {k: v["severity"] for k, v in found.items()} == {
        ("iot", 135.0): "medium",
        ("iot", 50.0): "high",
        ("iot", 170.0): "critical",
        ("finance", 150.0): "medium",
    }
    assert found[("iot", 50.0)]["z_score"] == pytest.approx(-5.0)
    assert found[("iot", 170.0)]["baseline_std"] == pytest.approx(10.0)


def test_anomalies_are_excluded_from_baseline_updates(spark) -> None:
    from streaming.anomaly_detection.spark_detector import (
        batch_statistics,
        merge_baselines,
        score_events,
    )

    zcfg, thresholds = _frames(spark)
    baselines = spark.createDataFrame(
        [("iot", "s1", "temperature_c", 100.0, 20.0, 1.0 * 99, None)], EMPTY_BASELINES
    )
    events = _events(
        spark, [("iot", "s1", "temperature_c", 20.0)] * 10 + [("iot", "s1", "temperature_c", 500.0)]
    )
    stats = batch_statistics(score_events(events, baselines, zcfg, thresholds)).collect()[0]
    assert stats["b_count"] == 10  # the spike is not learnt
    merged = merge_baselines(
        baselines, batch_statistics(score_events(events, baselines, zcfg, thresholds)), zcfg
    ).collect()[0]
    assert merged["mean"] == pytest.approx(20.0)


def test_persistent_level_shift_is_learnt(spark) -> None:
    """A source whose readings move to a new level must not stay anomalous forever."""
    from streaming.anomaly_detection.spark_detector import (
        batch_statistics,
        merge_baselines,
        score_events,
    )

    zcfg, thresholds = _frames(spark)
    baselines = spark.createDataFrame(
        [("iot", "s1", "temperature_c", 200.0, 20.0, 1.0 * 199, None)], EMPTY_BASELINES
    )
    shifted = [("iot", "s1", "temperature_c", 30.0 + (i % 5) * 0.1) for i in range(40)]
    for _ in range(12):
        scored = score_events(_events(spark, shifted), baselines, zcfg, thresholds)
        stats = batch_statistics(scored).collect()[0]
        assert stats["b_count"] == 40  # the persistent deviation updates the baseline
        baselines = merge_baselines(baselines, batch_statistics(scored), zcfg).localCheckpoint()
    assert baselines.collect()[0]["mean"] > 28.0  # converged most of the way to ~30.2
    final = score_events(_events(spark, shifted), baselines, zcfg, thresholds)
    assert final.filter("z_severity IS NOT NULL").count() == 0


def test_end_to_end_detection_on_generated_events(spark) -> None:
    """Generated traffic with injected anomalies: high recall, few false positives."""
    import json

    from producers.generators import GeneratorConfig, InfrastructureMetricsGenerator
    from streaming.anomaly_detection.spark_detector import (
        batch_statistics,
        detect_anomalies,
        merge_baselines,
        score_events,
    )

    gen = InfrastructureMetricsGenerator(GeneratorConfig(seed=21))
    zcfg, thresholds = _frames(spark)
    baselines = spark.createDataFrame([], EMPTY_BASELINES)
    warmup = [json.loads(gen.next_record().value) for _ in range(20_000)]
    rows = [(e["scenario"], e["source_id"], e["metric"], e["value"]) for e in warmup]
    scored = score_events(_events(spark, rows), baselines, zcfg, thresholds)
    baselines = merge_baselines(baselines, batch_statistics(scored), zcfg).localCheckpoint()

    # a different seed (another run / producer process) simulates the same fleet
    test_gen = InfrastructureMetricsGenerator(GeneratorConfig(seed=22, anomaly_ratio=0.02))
    events = [json.loads(test_gen.next_record().value) for _ in range(5000)]
    labels = {i: e["attributes"].get("injected_anomaly") == "true" for i, e in enumerate(events)}
    rows = [(e["scenario"], e["source_id"], e["metric"], e["value"]) for e in events]
    anomalies = detect_anomalies(score_events(_events(spark, rows), baselines, zcfg, thresholds))
    flagged = {int(r["event_id"].split("-")[1]) for r in anomalies.collect()}
    injected = {i for i, is_anomaly in labels.items() if is_anomaly}
    recall = len(flagged & injected) / len(injected)
    false_positive_rate = len(flagged - injected) / (len(labels) - len(injected))
    assert recall > 0.9
    assert false_positive_rate < 0.01

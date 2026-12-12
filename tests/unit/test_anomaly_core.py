from __future__ import annotations

import math
import random
import statistics

import pytest

from config.settings import get_settings
from streaming.anomaly_detection.core import (
    AnomalyRules,
    RunningStats,
    Severity,
    ThresholdRule,
    ZScoreConfig,
)


def test_welford_matches_statistics_module() -> None:
    rng = random.Random(1)
    values = [rng.gauss(50, 7) for _ in range(1000)]
    stats = RunningStats.from_values(values)
    assert stats.count == 1000
    assert stats.mean == pytest.approx(statistics.fmean(values))
    assert stats.std == pytest.approx(statistics.stdev(values))


def test_chan_merge_equals_single_pass() -> None:
    rng = random.Random(2)
    a = [rng.gauss(10, 2) for _ in range(300)]
    b = [rng.gauss(12, 3) for _ in range(150)]
    merged = RunningStats.from_values(a).merge(RunningStats.from_values(b))
    single = RunningStats.from_values(a + b)
    assert merged.count == single.count
    assert merged.mean == pytest.approx(single.mean)
    assert merged.m2 == pytest.approx(single.m2)


def test_merge_with_empty_sides() -> None:
    stats = RunningStats.from_values([1.0, 2.0, 3.0])
    assert RunningStats().merge(stats).mean == pytest.approx(2.0)
    assert stats.merge(RunningStats()).m2 == pytest.approx(stats.m2)
    assert RunningStats().merge(RunningStats()).count == 0


def test_decay_caps_effective_weight_and_keeps_variance() -> None:
    stats = RunningStats.from_values([float(i % 10) for i in range(5000)])
    decayed = stats.decayed(500)
    assert decayed.count == 500
    assert decayed.mean == pytest.approx(stats.mean)
    assert decayed.m2 / (decayed.count - 1) == pytest.approx(stats.variance, rel=0.01)


def test_rolling_baseline_tracks_a_level_shift() -> None:
    """With a cap the baseline adapts to a new regime; without one it lags far behind."""
    rng = random.Random(3)
    rolling, cumulative = RunningStats(), RunningStats()
    for value in [rng.gauss(10, 1) for _ in range(10_000)]:
        rolling.update(value)
        cumulative.update(value)
    for _ in range(20):  # 20 micro-batches of 50 events at the new level
        batch = RunningStats.from_values([rng.gauss(30, 1) for _ in range(50)])
        rolling = rolling.merge(batch, max_effective_count=500)
        cumulative = cumulative.merge(batch)
    assert rolling.mean > 25
    assert cumulative.mean < 13


def test_zscore_requires_warm_up() -> None:
    cfg = ZScoreConfig(min_observations=30)
    stats = RunningStats.from_values([1.0] * 10)
    assert stats.zscore(100.0, cfg) is None
    stats = RunningStats.from_values([float(i % 5) for i in range(100)])
    assert stats.zscore(stats.mean, cfg) == pytest.approx(0.0)


def test_zscore_uses_min_std_for_constant_series() -> None:
    cfg = ZScoreConfig(min_observations=5, min_std=0.5)
    stats = RunningStats.from_values([10.0] * 50)
    assert stats.zscore(11.0, cfg) == pytest.approx(2.0)


@pytest.mark.parametrize(
    ("z", "expected"),
    [
        (0.0, None),
        (2.99, None),
        (3.0, Severity.MEDIUM),
        (-4.6, Severity.HIGH),
        (6.0, Severity.CRITICAL),
        (-50, Severity.CRITICAL),
        (None, None),
        (math.nan, None),
    ],
)
def test_severity_classification(z: float | None, expected: Severity | None) -> None:
    assert ZScoreConfig(medium=3, high=4.5, critical=6).classify(z) == expected


def test_zscore_config_validation() -> None:
    with pytest.raises(ValueError):
        ZScoreConfig(medium=5, high=4, critical=6)
    with pytest.raises(ValueError):
        ZScoreConfig(min_observations=1)
    with pytest.raises(ValueError):
        ZScoreConfig(min_observations=100, max_effective_count=50)


def test_threshold_rules() -> None:
    rule = ThresholdRule("infra", "cpu_pct", Severity.HIGH, max=95.0)
    assert rule.violated_limit(96.0) == 95.0
    assert rule.violated_limit(95.0) is None
    both = ThresholdRule("iot", "temperature_c", Severity.CRITICAL, min=-30, max=60)
    assert both.violated_limit(-31) == -30
    with pytest.raises(ValueError):
        ThresholdRule("x", "y", Severity.LOW)
    with pytest.raises(ValueError):
        ThresholdRule("x", "y", Severity.LOW, min=5, max=1)


def test_rules_file_loads_with_overrides() -> None:
    rules = AnomalyRules.from_yaml(get_settings().anomaly.rules_path)
    assert rules.zscore_for("finance").medium == 4.0
    # overrides inherit unspecified defaults
    assert rules.zscore_for("finance").min_observations == rules.zscore_default.min_observations
    assert rules.zscore_for("iot") == rules.zscore_default
    assert rules.thresholds_for("infra", "cpu_pct")[0].max == 95.0


def test_rules_reject_duplicates() -> None:
    raw = {
        "thresholds": [
            {"scenario": "a", "metric": "m", "max": 1},
            {"scenario": "a", "metric": "m", "max": 2},
        ]
    }
    with pytest.raises(ValueError):
        AnomalyRules.from_dict(raw)

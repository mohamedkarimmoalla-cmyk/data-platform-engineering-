"""Engine-independent anomaly detection primitives.

This module has no Spark dependency. It defines the configuration model, severity
classification and the rolling-statistics algebra. The Spark implementation in
``spark_detector.py`` mirrors these formulas column-wise and the unit tests check that
both implementations agree.

Rolling baseline algorithm
--------------------------
Each (scenario, source_id, metric) keeps ``(count, mean, M2)``. A micro-batch's statistics
are merged with Chan et al.'s parallel variance formula. To make the baseline *rolling*,
the existing state's effective weight is capped at ``max_effective_count`` before
merging: once a source has more history than the cap, older observations are decayed
proportionally, so the baseline tracks roughly the most recent ``max_effective_count``
observations while preserving the variance estimate.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from enum import IntEnum
from pathlib import Path
from typing import Any

import yaml


class Severity(IntEnum):
    LOW = 1
    MEDIUM = 2
    HIGH = 3
    CRITICAL = 4

    @property
    def label(self) -> str:
        return self.name.lower()

    @classmethod
    def parse(cls, value: str) -> Severity:
        try:
            return cls[value.strip().upper()]
        except KeyError as exc:
            raise ValueError(f"Unknown severity {value!r}") from exc


@dataclass(frozen=True)
class ZScoreConfig:
    medium: float = 3.0
    high: float = 4.5
    critical: float = 6.0
    min_observations: int = 30
    max_effective_count: int = 500
    min_std: float = 1e-4

    def __post_init__(self) -> None:
        if not 0 < self.medium <= self.high <= self.critical:
            raise ValueError("z-score thresholds must satisfy 0 < medium <= high <= critical")
        if self.min_observations < 2:
            raise ValueError("min_observations must be >= 2")
        if self.max_effective_count < self.min_observations:
            raise ValueError("max_effective_count must be >= min_observations")
        if self.min_std <= 0:
            raise ValueError("min_std must be > 0")

    def classify(self, z_score: float | None) -> Severity | None:
        if z_score is None or math.isnan(z_score):
            return None
        magnitude = abs(z_score)
        if magnitude >= self.critical:
            return Severity.CRITICAL
        if magnitude >= self.high:
            return Severity.HIGH
        if magnitude >= self.medium:
            return Severity.MEDIUM
        return None


@dataclass(frozen=True)
class ThresholdRule:
    scenario: str
    metric: str
    severity: Severity
    min: float | None = None
    max: float | None = None
    description: str = ""

    def __post_init__(self) -> None:
        if self.min is None and self.max is None:
            raise ValueError(f"Threshold rule {self.scenario}/{self.metric} needs min or max")
        if self.min is not None and self.max is not None and self.min >= self.max:
            raise ValueError(f"Threshold rule {self.scenario}/{self.metric}: min >= max")

    def violated_limit(self, value: float) -> float | None:
        """Return the limit that ``value`` crosses, or None if within limits."""
        if self.max is not None and value > self.max:
            return self.max
        if self.min is not None and value < self.min:
            return self.min
        return None


@dataclass(frozen=True)
class AnomalyRules:
    zscore_default: ZScoreConfig
    zscore_overrides: dict[str, ZScoreConfig] = field(default_factory=dict)
    thresholds: tuple[ThresholdRule, ...] = ()

    def zscore_for(self, scenario: str) -> ZScoreConfig:
        return self.zscore_overrides.get(scenario, self.zscore_default)

    def thresholds_for(self, scenario: str, metric: str) -> list[ThresholdRule]:
        return [r for r in self.thresholds if r.scenario == scenario and r.metric == metric]

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> AnomalyRules:
        zscore_raw = raw.get("zscore", {}) or {}
        default_raw = zscore_raw.get("default", {}) or {}
        default = ZScoreConfig(**default_raw)
        overrides = {
            scenario: ZScoreConfig(**{**default_raw, **(values or {})})
            for scenario, values in (zscore_raw.get("overrides", {}) or {}).items()
        }
        thresholds = []
        for item in raw.get("thresholds", []) or []:
            thresholds.append(
                ThresholdRule(
                    scenario=item["scenario"],
                    metric=item["metric"],
                    severity=Severity.parse(item.get("severity", "high")),
                    min=item.get("min"),
                    max=item.get("max"),
                    description=item.get("description", ""),
                )
            )
        keys = [(t.scenario, t.metric) for t in thresholds]
        if len(keys) != len(set(keys)):
            raise ValueError("Duplicate (scenario, metric) threshold rules")
        return cls(default, overrides, tuple(thresholds))

    @classmethod
    def from_yaml(cls, path: str | Path) -> AnomalyRules:
        with open(path, encoding="utf-8") as handle:
            return cls.from_dict(yaml.safe_load(handle) or {})


@dataclass
class RunningStats:
    """Mergeable running mean/variance (Welford / Chan)."""

    count: float = 0.0
    mean: float = 0.0
    m2: float = 0.0

    @property
    def variance(self) -> float:
        return self.m2 / (self.count - 1) if self.count > 1 else 0.0

    @property
    def std(self) -> float:
        return math.sqrt(max(self.variance, 0.0))

    def update(self, value: float) -> None:
        self.count += 1
        delta = value - self.mean
        self.mean += delta / self.count
        self.m2 += delta * (value - self.mean)

    @classmethod
    def from_values(cls, values: list[float]) -> RunningStats:
        stats = cls()
        for value in values:
            stats.update(value)
        return stats

    def decayed(self, max_effective_count: float) -> RunningStats:
        """Cap the effective weight of this state (keeps mean and variance)."""
        if self.count <= max_effective_count or self.count == 0:
            return RunningStats(self.count, self.mean, self.m2)
        factor = max_effective_count / self.count
        return RunningStats(max_effective_count, self.mean, self.m2 * factor)

    def merge(self, other: RunningStats, max_effective_count: float | None = None) -> RunningStats:
        base = self.decayed(max_effective_count) if max_effective_count else self
        n = base.count + other.count
        if n == 0:
            return RunningStats()
        delta = other.mean - base.mean
        mean = (base.mean * base.count + other.mean * other.count) / n
        m2 = base.m2 + other.m2 + delta * delta * base.count * other.count / n
        return RunningStats(n, mean, m2)

    def zscore(self, value: float, config: ZScoreConfig) -> float | None:
        """z-score of ``value`` against this baseline, None while warming up."""
        if self.count < config.min_observations:
            return None
        return (value - self.mean) / max(self.std, config.min_std)

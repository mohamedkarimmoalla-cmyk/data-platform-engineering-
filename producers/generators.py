"""Synthetic event generators for the four demonstration scenarios.

The data is synthetic and exists to exercise the platform. It is NOT real production
data. Generators are deterministic for a given seed, which makes tests and recovery
experiments reproducible.

Every event follows the common envelope documented in ``docs/DATA_PIPELINE.md``::

    {
      "schema_version": 1,
      "event_id": "uuid",
      "scenario": "iot|app|finance|infra",
      "event_type": "...",
      "source_id": "...",
      "event_ts": "2026-01-01T12:00:00.123Z",   # event time (when it happened)
      "produced_ts": "2026-01-01T12:00:00.125Z", # when the producer emitted it
      "metric": "...", "value": 1.0, "unit": "...",
      "attributes": {"k": "v"},
      "run_id": "optional run tag"
    }

Each source has a stable per-source baseline so that per-source z-score detection is
meaningful. Injected anomalies carry ``attributes.injected_anomaly = "true"``; this
ground-truth label is used only for evaluation (detectors never read it).
"""

from __future__ import annotations

import json
import math
import random
import uuid
from abc import ABC, abstractmethod
from collections import deque
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

from config.settings import SCENARIOS

RecordKind = Literal["valid", "duplicate", "malformed"]


@dataclass(frozen=True)
class GeneratorConfig:
    """Behaviour knobs shared by every scenario generator."""

    late_ratio: float = 0.0
    min_lateness_s: float = 5.0
    max_lateness_s: float = 120.0
    duplicate_ratio: float = 0.0
    malformed_ratio: float = 0.0
    anomaly_ratio: float = 0.0
    run_id: str | None = None
    seed: int | None = None
    # Seed of the simulated source *population* (ids and per-source profiles). It is
    # independent of ``seed`` so every run and every producer process simulates the same
    # devices/services/merchants; otherwise a source would change its level between runs
    # and the anomaly detector would (correctly) flag the shift.
    population_seed: int = 7

    def __post_init__(self) -> None:
        for name in ("late_ratio", "duplicate_ratio", "malformed_ratio", "anomaly_ratio"):
            value = getattr(self, name)
            if not 0.0 <= value <= 1.0:
                raise ValueError(f"{name} must be within [0, 1], got {value}")
        if self.min_lateness_s < 0 or self.max_lateness_s < self.min_lateness_s:
            raise ValueError("lateness bounds must satisfy 0 <= min <= max")


@dataclass
class GeneratedRecord:
    """A record ready to be sent to Kafka."""

    key: str
    value: bytes
    kind: RecordKind
    event_id: str | None = None
    is_late: bool = False
    is_anomaly: bool = False


@dataclass
class _Reading:
    event_type: str
    source_id: str
    metric: str
    value: float
    unit: str
    attributes: dict[str, str] = field(default_factory=dict)
    anomaly: bool = False


def format_ts(moment: datetime) -> str:
    """ISO-8601 UTC timestamp with millisecond precision and a ``Z`` suffix."""
    moment = moment.astimezone(UTC)
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{moment.microsecond // 1000:03d}Z"


class ScenarioGenerator(ABC):
    """Base class: envelope construction, late/duplicate/malformed injection."""

    scenario: str = ""

    def __init__(self, config: GeneratorConfig | None = None) -> None:
        self.config = config or GeneratorConfig()
        self.rng = random.Random(self.config.seed)
        self.population = random.Random(f"{self.scenario}:{self.config.population_seed}")
        self._recent: deque[GeneratedRecord] = deque(maxlen=256)
        self._setup()

    # -- scenario specific -------------------------------------------------------------
    @abstractmethod
    def _setup(self) -> None:
        """Create the stable source population and per-source baselines."""

    @abstractmethod
    def _reading(self, anomaly: bool) -> _Reading:
        """Produce one measurement (an anomalous one when ``anomaly`` is True)."""

    # -- public API ----------------------------------------------------------------------
    def _uuid(self) -> str:
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def next_record(self, now: datetime | None = None) -> GeneratedRecord:
        now = now or datetime.now(UTC)
        cfg = self.config
        roll = self.rng.random()
        if self._recent and roll < cfg.duplicate_ratio:
            original = self.rng.choice(self._recent)
            return GeneratedRecord(
                key=original.key,
                value=original.value,
                kind="duplicate",
                event_id=original.event_id,
                is_late=original.is_late,
                is_anomaly=original.is_anomaly,
            )
        if roll < cfg.duplicate_ratio + cfg.malformed_ratio:
            return self._malformed(now)

        anomaly = self.rng.random() < cfg.anomaly_ratio
        reading = self._reading(anomaly)
        is_late = self.rng.random() < cfg.late_ratio
        event_time = now
        if is_late:
            event_time = now - timedelta(
                seconds=self.rng.uniform(cfg.min_lateness_s, cfg.max_lateness_s)
            )
        event = self._envelope(reading, event_time, now)
        record = GeneratedRecord(
            key=reading.source_id,
            value=json.dumps(event, separators=(",", ":")).encode(),
            kind="valid",
            event_id=event["event_id"],
            is_late=is_late,
            is_anomaly=reading.anomaly,
        )
        self._recent.append(record)
        return record

    def _envelope(self, reading: _Reading, event_time: datetime, now: datetime) -> dict[str, Any]:
        attributes = dict(reading.attributes)
        if reading.anomaly:
            attributes["injected_anomaly"] = "true"
        event: dict[str, Any] = {
            "schema_version": 1,
            "event_id": self._uuid(),
            "scenario": self.scenario,
            "event_type": reading.event_type,
            "source_id": reading.source_id,
            "event_ts": self._event_ts(reading, event_time),
            "produced_ts": format_ts(now),
            "metric": reading.metric,
            "value": round(reading.value, 4),
            "unit": reading.unit,
            "attributes": attributes,
        }
        if self.config.run_id:
            event["run_id"] = self.config.run_id
        return event

    def _event_ts(self, reading: _Reading, event_time: datetime) -> str:
        return format_ts(event_time)

    def _malformed(self, now: datetime) -> GeneratedRecord:
        """Produce one of several realistic malformation patterns."""
        reading = self._reading(False)
        event = self._envelope(reading, now, now)
        kind = self.rng.randrange(5)
        if kind == 0:  # truncated payload (network / buffer issue)
            raw = json.dumps(event)[: self.rng.randint(5, 40)]
        elif kind == 1:  # required field missing
            event.pop(self.rng.choice(["event_id", "event_ts", "source_id", "value"]))
            raw = json.dumps(event)
        elif kind == 2:  # wrong type for the measurement
            event["value"] = "N/A"
            raw = json.dumps(event)
        elif kind == 3:  # unparseable timestamp
            event["event_ts"] = "yesterday at noon"
            raw = json.dumps(event)
        else:  # unknown scenario (mis-routed producer)
            event["scenario"] = "unknown-system"
            raw = json.dumps(event)
        return GeneratedRecord(key=reading.source_id, value=raw.encode(), kind="malformed")


# ------------------------------------------------------------------------------- IoT
class IotSensorGenerator(ScenarioGenerator):
    scenario = "iot"
    SITES = (
        ("plant-tunis", "emea"),
        ("plant-lyon", "emea"),
        ("plant-dallas", "na"),
        ("plant-toronto", "na"),
        ("plant-pune", "apac"),
        ("plant-osaka", "apac"),
        ("plant-sao-paulo", "latam"),
        ("plant-hamburg", "emea"),
    )

    def _setup(self) -> None:
        self.sensors = []
        for i in range(200):
            site, region = self.SITES[i % len(self.SITES)]
            self.sensors.append(
                {
                    "id": f"sensor-{i:04d}",
                    "site": site,
                    "region": region,
                    "firmware": self.population.choice(["2.4.1", "2.5.0", "3.0.2"]),
                    # ~10% legacy sensors report Fahrenheit and epoch-millis timestamps.
                    "legacy": self.population.random() < 0.10,
                    "temp": self.population.gauss(21.0, 3.0),
                    "humidity": self.population.uniform(35.0, 60.0),
                    "pressure": self.population.gauss(1013.0, 4.0),
                }
            )

    def _reading(self, anomaly: bool) -> _Reading:
        s = self.rng.choice(self.sensors)
        attrs = {"site": s["site"], "region": s["region"], "firmware": s["firmware"]}
        kind = self.rng.choices(("temperature", "humidity", "pressure"), (0.5, 0.3, 0.2))[0]
        if kind == "temperature":
            celsius = self.rng.gauss(s["temp"], 0.8)
            if anomaly:
                celsius += self.rng.choice([1, -1]) * self.rng.uniform(12.0, 45.0)
            if s["legacy"]:
                return _Reading(
                    "temperature_reading",
                    s["id"],
                    "temperature_c",
                    celsius * 9 / 5 + 32,
                    "fahrenheit",
                    attrs,
                    anomaly,
                )
            return _Reading(
                "temperature_reading", s["id"], "temperature_c", celsius, "celsius", attrs, anomaly
            )
        if kind == "humidity":
            value = min(100.0, max(0.0, self.rng.gauss(s["humidity"], 2.0)))
            if anomaly:
                value = self.rng.choice([self.rng.uniform(0.0, 3.0), 100.0])
            return _Reading(
                "humidity_reading", s["id"], "humidity_pct", value, "percent", attrs, anomaly
            )
        value = self.rng.gauss(s["pressure"], 1.2)
        if anomaly:
            value += self.rng.choice([1, -1]) * self.rng.uniform(25.0, 60.0)
        return _Reading("pressure_reading", s["id"], "pressure_hpa", value, "hpa", attrs, anomaly)

    def _event_ts(self, reading: _Reading, event_time: datetime) -> str:
        # Legacy firmware reports epoch milliseconds instead of ISO-8601.
        if reading.unit == "fahrenheit":
            return str(int(event_time.timestamp() * 1000))
        return format_ts(event_time)


# ------------------------------------------------------------------------------- App
class AppActivityGenerator(ScenarioGenerator):
    scenario = "app"
    SERVICES = ("checkout", "catalog", "search", "auth", "payments", "profile", "cart", "reviews")
    ENDPOINTS = (
        "/api/v1/items",
        "/api/v1/orders",
        "/api/v1/users",
        "/api/v1/search",
        "/api/v1/session",
    )

    def _setup(self) -> None:
        self.services = []
        pop = self.population
        for i in range(40):
            name = self.SERVICES[i % len(self.SERVICES)]
            self.services.append(
                {
                    "id": f"{name}-svc-{i:02d}",
                    "region": self.population.choice(["emea", "na", "apac"]),
                    "version": f"1.{pop.randint(0, 9)}.{pop.randint(0, 20)}",
                    "mu": math.log(self.population.uniform(40.0, 220.0)),
                    "auth_mu": math.log(self.population.uniform(80.0, 160.0)),
                    "render_mu": math.log(self.population.uniform(150.0, 600.0)),
                }
            )

    def _reading(self, anomaly: bool) -> _Reading:
        s = self.rng.choice(self.services)
        attrs = {
            "region": s["region"],
            "app_version": s["version"],
            "user_id": f"user-{self.rng.randint(1, 50000):06d}",
        }
        kind = self.rng.choices(("api", "login", "page"), (0.6, 0.15, 0.25))[0]
        if kind == "api":
            value = self.rng.lognormvariate(s["mu"], 0.25)
            status = "200" if self.rng.random() > 0.01 else self.rng.choice(["404", "429"])
            if anomaly:
                value *= self.rng.uniform(20.0, 80.0)
                status = self.rng.choice(["500", "503", "504"])
            attrs |= {"endpoint": self.rng.choice(self.ENDPOINTS), "http_status": status}
            return _Reading("api_request", s["id"], "response_time_ms", value, "ms", attrs, anomaly)
        if kind == "login":
            value = self.rng.lognormvariate(s["auth_mu"], 0.2)
            success = self.rng.random() > 0.03
            if anomaly:
                value *= self.rng.uniform(15.0, 40.0)
                success = False
            attrs["success"] = str(success).lower()
            return _Reading("user_login", s["id"], "auth_duration_ms", value, "ms", attrs, anomaly)
        value = self.rng.lognormvariate(s["render_mu"], 0.2)
        if anomaly:
            value *= self.rng.uniform(10.0, 30.0)
        attrs["page"] = self.rng.choice(["home", "product", "cart", "account", "search"])
        return _Reading("page_view", s["id"], "render_time_ms", value, "ms", attrs, anomaly)


# ------------------------------------------------------------------------------- Finance
class FinancialTransactionGenerator(ScenarioGenerator):
    scenario = "finance"
    CATEGORIES = (
        ("grocery", 3.6),
        ("electronics", 5.2),
        ("travel", 5.8),
        ("restaurants", 3.4),
        ("fuel", 3.9),
        ("fashion", 4.4),
        ("subscriptions", 2.7),
        ("healthcare", 4.6),
    )

    def _setup(self) -> None:
        self.merchants = []
        for i in range(300):
            category, mu = self.CATEGORIES[i % len(self.CATEGORIES)]
            self.merchants.append(
                {
                    "id": f"merchant-{i:04d}",
                    "category": category,
                    "mu": mu + self.population.gauss(0.0, 0.15),
                    "country": self.population.choice(
                        ["TN", "FR", "DE", "US", "GB", "JP", "BR", "IN"]
                    ),
                }
            )

    def _reading(self, anomaly: bool) -> _Reading:
        m = self.rng.choice(self.merchants)
        refund = self.rng.random() < 0.04
        amount = self.rng.lognormvariate(m["mu"], 0.35)
        if anomaly:
            amount *= self.rng.uniform(25.0, 120.0)
        attrs = {
            "merchant_category": m["category"],
            "country": m["country"],
            "currency": "USD",
            "payment_method": self.rng.choice(["card", "card", "wallet", "bank_transfer"]),
            "account_id": f"acct-{self.rng.randint(1, 200000):07d}",
            "region": {"US": "na", "BR": "latam", "JP": "apac", "IN": "apac"}.get(
                m["country"], "emea"
            ),
        }
        event_type = "refund" if refund else "card_transaction"
        return _Reading(event_type, m["id"], "amount_usd", amount, "usd", attrs, anomaly)


# ------------------------------------------------------------------------------- Infra
class InfrastructureMetricsGenerator(ScenarioGenerator):
    scenario = "infra"

    def _setup(self) -> None:
        self.hosts = []
        for i in range(100):
            self.hosts.append(
                {
                    "id": f"host-{i:03d}",
                    "cluster": f"k8s-{['prod-a', 'prod-b', 'staging', 'batch'][i % 4]}",
                    "region": ["emea", "na", "apac"][i % 3],
                    "cpu": self.population.uniform(15.0, 55.0),
                    "mem": self.population.uniform(40.0, 70.0),
                    "disk": self.population.uniform(2.0, 12.0),
                    "net": self.population.uniform(50.0, 400.0),
                }
            )

    def _reading(self, anomaly: bool) -> _Reading:
        h = self.rng.choice(self.hosts)
        attrs = {"cluster": h["cluster"], "region": h["region"]}
        kind = self.rng.choice(("cpu", "mem", "disk", "net"))
        if kind == "cpu":
            value = min(100.0, max(0.0, self.rng.gauss(h["cpu"], 4.0)))
            if anomaly:
                value = self.rng.uniform(96.0, 100.0)
            return _Reading("cpu_utilization", h["id"], "cpu_pct", value, "percent", attrs, anomaly)
        if kind == "mem":
            value = min(100.0, max(0.0, self.rng.gauss(h["mem"], 2.5)))
            if anomaly:
                value = self.rng.uniform(97.5, 100.0)
            return _Reading(
                "memory_utilization", h["id"], "memory_pct", value, "percent", attrs, anomaly
            )
        if kind == "disk":
            value = max(0.1, self.rng.gauss(h["disk"], 1.0))
            if anomaly:
                value = self.rng.uniform(300.0, 1500.0)
            return _Reading("disk_latency", h["id"], "disk_latency_ms", value, "ms", attrs, anomaly)
        value = max(0.0, self.rng.gauss(h["net"], h["net"] * 0.08))
        if anomaly:
            value *= self.rng.uniform(6.0, 15.0)
        return _Reading(
            "network_throughput", h["id"], "network_mbps", value, "mbps", attrs, anomaly
        )


GENERATORS: dict[str, type[ScenarioGenerator]] = {
    "iot": IotSensorGenerator,
    "app": AppActivityGenerator,
    "finance": FinancialTransactionGenerator,
    "infra": InfrastructureMetricsGenerator,
}

DEFAULT_WEIGHTS: dict[str, float] = {"iot": 0.35, "app": 0.30, "finance": 0.15, "infra": 0.20}


class MixedWorkloadGenerator:
    """Interleaves several scenario generators according to traffic weights."""

    def __init__(
        self,
        scenarios: list[str] | None = None,
        config: GeneratorConfig | None = None,
        weights: dict[str, float] | None = None,
    ) -> None:
        scenarios = scenarios or list(SCENARIOS)
        unknown = set(scenarios) - set(GENERATORS)
        if unknown:
            raise ValueError(f"Unknown scenarios: {sorted(unknown)}")
        config = config or GeneratorConfig()
        weights = weights or DEFAULT_WEIGHTS
        self.rng = random.Random(config.seed)
        self.generators: list[ScenarioGenerator] = []
        for offset, name in enumerate(scenarios):
            seed = None if config.seed is None else config.seed * 31 + offset
            self.generators.append(GENERATORS[name](replace(config, seed=seed)))
        self.weights = [weights.get(name, 1.0) for name in scenarios]

    def next(self, now: datetime | None = None) -> tuple[str, GeneratedRecord]:
        generator = self.rng.choices(self.generators, self.weights)[0]
        return generator.scenario, generator.next_record(now)

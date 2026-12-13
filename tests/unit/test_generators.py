from __future__ import annotations

import json
from collections import Counter
from datetime import UTC, datetime

import pytest

from producers.generators import (
    GENERATORS,
    GeneratorConfig,
    IotSensorGenerator,
    MixedWorkloadGenerator,
    format_ts,
)

REQUIRED = {
    "schema_version",
    "event_id",
    "scenario",
    "event_type",
    "source_id",
    "event_ts",
    "produced_ts",
    "metric",
    "value",
    "unit",
    "attributes",
}
NOW = datetime(2026, 6, 1, 12, 0, 0, 123456, tzinfo=UTC)


def test_format_ts_is_iso_utc_millis() -> None:
    assert format_ts(NOW) == "2026-06-01T12:00:00.123Z"


@pytest.mark.parametrize("scenario", sorted(GENERATORS))
def test_valid_events_follow_the_envelope(scenario: str) -> None:
    generator = GENERATORS[scenario](GeneratorConfig(seed=1, run_id="r1"))
    for _ in range(500):
        record = generator.next_record(NOW)
        assert record.kind == "valid"
        event = json.loads(record.value)
        assert set(event) >= REQUIRED
        assert event["scenario"] == scenario
        assert event["run_id"] == "r1"
        assert record.key == event["source_id"]
        assert isinstance(event["value"], float | int)
        assert all(isinstance(v, str) for v in event["attributes"].values())


def test_generators_are_deterministic_for_a_seed() -> None:
    a = MixedWorkloadGenerator(config=GeneratorConfig(seed=42))
    b = MixedWorkloadGenerator(config=GeneratorConfig(seed=42))
    for _ in range(200):
        assert a.next(NOW)[1].value == b.next(NOW)[1].value


def test_event_ids_are_unique() -> None:
    gen = MixedWorkloadGenerator(config=GeneratorConfig(seed=3))
    ids = [gen.next(NOW)[1].event_id for _ in range(5000)]
    assert len(set(ids)) == len(ids)


def test_injection_ratios_are_respected() -> None:
    cfg = GeneratorConfig(
        seed=7, late_ratio=0.1, duplicate_ratio=0.05, malformed_ratio=0.02, anomaly_ratio=0.03
    )
    gen = MixedWorkloadGenerator(config=cfg)
    records = [gen.next(NOW)[1] for _ in range(20000)]
    kinds = Counter(r.kind for r in records)
    assert 0.04 < kinds["duplicate"] / len(records) < 0.06
    assert 0.012 < kinds["malformed"] / len(records) < 0.028
    valid = [r for r in records if r.kind == "valid"]
    assert 0.08 < sum(r.is_late for r in valid) / len(valid) < 0.12
    assert 0.02 < sum(r.is_anomaly for r in valid) / len(valid) < 0.04


def test_duplicates_repeat_a_previous_payload_exactly() -> None:
    gen = IotSensorGenerator(GeneratorConfig(seed=5, duplicate_ratio=0.2))
    seen: dict[str, bytes] = {}
    duplicates = 0
    for _ in range(2000):
        record = gen.next_record(NOW)
        if record.kind == "duplicate":
            duplicates += 1
            assert seen[record.event_id] == record.value
        elif record.kind == "valid":
            seen[record.event_id] = record.value
    assert duplicates > 0


def test_late_events_are_backdated_within_bounds() -> None:
    gen = IotSensorGenerator(
        GeneratorConfig(seed=9, late_ratio=1.0, min_lateness_s=5, max_lateness_s=60)
    )
    for _ in range(300):
        record = gen.next_record(NOW)
        event = json.loads(record.value)
        ts = event["event_ts"]
        event_time = (
            datetime.fromtimestamp(int(ts) / 1000, tz=UTC)
            if ts.isdigit()
            else datetime.fromisoformat(ts.replace("Z", "+00:00"))
        )
        lateness = (NOW - event_time).total_seconds()
        assert 4.99 <= lateness <= 60.01


def test_malformed_records_are_actually_invalid() -> None:
    gen = IotSensorGenerator(GeneratorConfig(seed=11, malformed_ratio=1.0))
    reasons = Counter()
    for _ in range(500):
        record = gen.next_record(NOW)
        assert record.kind == "malformed"
        try:
            event = json.loads(record.value)
        except json.JSONDecodeError:
            reasons["truncated"] += 1
            continue
        if not {"event_id", "event_ts", "source_id", "value"} <= set(event):
            reasons["missing"] += 1
        elif event["value"] == "N/A":
            reasons["type"] += 1
        elif event["event_ts"] == "yesterday at noon":
            reasons["ts"] += 1
        else:
            assert event["scenario"] == "unknown-system"
            reasons["scenario"] += 1
    assert len(reasons) == 5


def test_legacy_iot_sensors_use_fahrenheit_and_epoch_millis() -> None:
    gen = IotSensorGenerator(GeneratorConfig(seed=2))
    legacy = [json.loads(gen.next_record(NOW).value) for _ in range(3000)]
    fahrenheit = [e for e in legacy if e["unit"] == "fahrenheit"]
    assert fahrenheit, "expected some legacy sensors"
    assert all(e["event_ts"].isdigit() for e in fahrenheit)
    assert all(50 < e["value"] < 90 for e in fahrenheit)  # ~10-32 °C in °F


def test_anomalies_are_labelled_for_evaluation_only() -> None:
    gen = MixedWorkloadGenerator(config=GeneratorConfig(seed=4, anomaly_ratio=1.0))
    for _ in range(200):
        _, record = gen.next(NOW)
        assert record.is_anomaly
        assert json.loads(record.value)["attributes"]["injected_anomaly"] == "true"


def test_config_validation() -> None:
    with pytest.raises(ValueError):
        GeneratorConfig(late_ratio=1.5)
    with pytest.raises(ValueError):
        GeneratorConfig(min_lateness_s=10, max_lateness_s=5)
    with pytest.raises(ValueError):
        MixedWorkloadGenerator(scenarios=["iot", "nope"])


@pytest.mark.parametrize("scenario", sorted(GENERATORS))
def test_source_population_is_stable_across_seeds(scenario: str) -> None:
    """Different runs / producer processes simulate the same sources with the same
    profiles; only the readings differ (otherwise sources would shift level between runs)."""
    first = GENERATORS[scenario](GeneratorConfig(seed=1))
    second = GENERATORS[scenario](GeneratorConfig(seed=2))
    population = {
        name: value
        for name, value in vars(first).items()
        if name not in {"config", "rng", "population", "_recent"}
    }
    assert population
    for name, value in population.items():
        assert vars(second)[name] == value, name

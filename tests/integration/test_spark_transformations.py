"""Spark tests for parsing, validation, normalisation and de-duplication."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from tests.conftest import kafka_rows, make_event

pytestmark = pytest.mark.spark


@pytest.fixture()
def pipeline():
    from streaming.transformations.normalization import normalize_events
    from streaming.transformations.parsing import decode_kafka_records, parse_events
    from streaming.transformations.validation import with_validation

    def run(spark, payloads, **kwargs):
        decoded = decode_kafka_records(kafka_rows(spark, payloads, **kwargs))
        validated = with_validation(parse_events(decoded), max_future_skew_seconds=300)
        return validated, normalize_events

    return run


def _errors(validated) -> list[list[str]]:
    return [sorted(r["validation_errors"]) for r in validated.orderBy("offset").collect()]


def test_valid_event_passes_validation(spark, pipeline) -> None:
    validated, _ = pipeline(spark, [make_event()])
    row = validated.collect()[0]
    assert row["validation_errors"] == []
    assert row["event_time"] == datetime(2026, 1, 1, 12, 0, 0)


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        ('{"event_id": "x", "scen', ["malformed_json"]),
        (make_event(value="N/A"), ["malformed_json"]),
        (make_event(event_id=None), ["missing_event_id"]),
        (make_event(event_id="  "), ["missing_event_id"]),
        (make_event(source_id=None), ["missing_source_id"]),
        (make_event(event_type=None), ["missing_event_type"]),
        (make_event(scenario="unknown-system"), ["unknown_scenario"]),
        (make_event(scenario=None), ["missing_scenario"]),
        (make_event(event_ts=None), ["missing_event_ts"]),
        (make_event(event_ts="yesterday at noon"), ["invalid_event_ts"]),
        (make_event(event_ts="2999-01-01T00:00:00Z"), ["future_event_ts"]),
        (make_event(value=None), ["missing_value"]),
        (make_event(schema_version=2), ["unsupported_schema_version"]),
    ],
)
def test_invalid_events_are_flagged(spark, pipeline, payload, expected) -> None:
    validated, _ = pipeline(spark, [payload])
    errors = _errors(validated)[0]
    for item in expected:
        assert item in errors
    if expected != ["malformed_json"]:
        assert "malformed_json" not in errors


def test_nan_value_is_rejected(spark, pipeline) -> None:
    raw = json.dumps(make_event()).replace("21.5", "NaN")
    validated, _ = pipeline(spark, [raw])
    assert "non_finite_value" in _errors(validated)[0]


def test_epoch_millis_event_time_is_supported(spark, pipeline) -> None:
    epoch_ms = int(datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC).timestamp() * 1000)
    validated, _ = pipeline(spark, [make_event(event_ts=str(epoch_ms))])
    row = validated.collect()[0]
    assert row["validation_errors"] == []
    assert row["event_time"] == datetime(2026, 1, 1, 12, 0, 0)


def test_quarantine_projection(spark, pipeline) -> None:
    from streaming.transformations.validation import invalid_events, valid_events

    validated, _ = pipeline(spark, [make_event(), "{oops", make_event(event_id=None)])
    assert valid_events(validated).count() == 1
    quarantined = invalid_events(validated).orderBy("offset").collect()
    assert quarantined[0]["raw_value"] == "{oops"
    assert quarantined[1]["validation_errors"] == ["missing_event_id"]
    assert quarantined[0]["quarantine_date"] is not None


def test_normalization_converts_units_and_attaches_times(spark, pipeline) -> None:
    from streaming.transformations.normalization import SILVER_COLUMNS
    from streaming.transformations.validation import valid_events

    payloads = [
        make_event(
            unit="Fahrenheit", value=212.0, scenario=" IoT ", event_type="TEMPERATURE_READING"
        ),
        make_event(event_id="late-1", event_ts="2026-01-01T11:58:00.000Z", attributes={}),
    ]
    validated, normalize = pipeline(
        spark, payloads, kafka_ts=datetime(2026, 1, 1, 12, 0, 1, tzinfo=UTC)
    )
    rows = {r["event_id"]: r for r in normalize(valid_events(validated), 10).collect()}
    converted = rows["00000000-0000-4000-8000-000000000001"]
    assert converted["value"] == pytest.approx(100.0)
    assert converted["unit"] == "celsius"
    assert converted["scenario"] == "iot"
    assert converted["event_type"] == "temperature_reading"
    assert converted["region"] == "emea"
    assert converted["ingestion_lag_ms"] == 1000
    assert converted["is_late"] == 0
    assert converted["produced_time"] == datetime(2026, 1, 1, 12, 0, 0, 50000)
    late = rows["late-1"]
    assert late["is_late"] == 1
    assert late["ingestion_lag_ms"] == 121_000
    assert late["region"] == "unknown"
    assert list(normalize(valid_events(validated), 10).columns) == SILVER_COLUMNS


def test_deduplication_keeps_one_row_per_event_id(spark, pipeline) -> None:
    from streaming.transformations.normalization import deduplicate_events
    from streaming.transformations.validation import valid_events

    payloads = [make_event(), make_event(), make_event(event_id="other")]
    validated, normalize = pipeline(spark, payloads)
    deduped = deduplicate_events(normalize(valid_events(validated), 10), "10 minutes")
    assert sorted(r["event_id"] for r in deduped.collect()) == [
        "00000000-0000-4000-8000-000000000001",
        "other",
    ]


def test_bronze_keeps_raw_payload_and_metadata(spark) -> None:
    from streaming.transformations.parsing import decode_kafka_records, to_bronze

    bronze = to_bronze(decode_kafka_records(kafka_rows(spark, ["{not json"]))).collect()[0]
    assert bronze["raw_value"] == "{not json"
    assert bronze["topic"] == "events.iot"
    assert bronze["offset"] == 0
    assert str(bronze["ingest_date"]) == "2026-01-01"


def test_payload_is_parsed_once_per_record(spark, pipeline) -> None:
    """Regression: ``select("payload.*")`` let the optimizer inline ``from_json`` into every
    field access (28 parses per record in the Silver plan, the dominant executor cost)."""
    from streaming.transformations.validation import valid_events

    validated, normalize = pipeline(spark, [make_event(), "{not json", "null", ""])
    silver = normalize(valid_events(validated), 10)
    plan = silver._jdf.queryExecution().optimizedPlan().toString()
    assert plan.count("from_json") == 1
    assert validated.count() == 4  # the generator never drops or multiplies records

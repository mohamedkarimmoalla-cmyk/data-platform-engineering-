"""Delta Lake integration: table creation, schema enforcement, idempotent writes."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from tests.conftest import kafka_rows, make_event

pytestmark = pytest.mark.spark


@pytest.fixture()
def lake(tmp_path: Path):
    from config.settings import LakehouseSettings

    return LakehouseSettings(root=tmp_path)


def test_tables_are_created_with_schema_partitions_and_properties(spark, lake) -> None:
    from delta.tables import DeltaTable

    from storage.delta_tables import TABLES, ensure_tables

    ensure_tables(spark, lake, list(TABLES))
    ensure_tables(spark, lake, list(TABLES))  # idempotent
    detail = DeltaTable.forPath(spark, lake.silver_events).detail().collect()[0]
    assert detail["partitionColumns"] == ["event_date", "scenario"]
    bronze = DeltaTable.forPath(spark, lake.bronze_events).detail().collect()[0]
    assert bronze["properties"]["delta.appendOnly"] == "true"


def test_schema_enforcement_rejects_incompatible_writes(spark, lake) -> None:
    from storage.delta_tables import ensure_tables

    ensure_tables(spark, lake, ["gold_anomaly_summary"])
    bad = spark.createDataFrame([("x", 1)], "unexpected string, other int")
    with pytest.raises(Exception, match="(?i)schema"):
        bad.write.format("delta").mode("append").save(lake.gold_anomaly_summary)


def test_bronze_is_append_only(spark, lake) -> None:
    from storage.delta_tables import ensure_tables

    ensure_tables(spark, lake, ["bronze_events"])
    with pytest.raises(Exception, match="(?i)append"):
        spark.sql(f"DELETE FROM delta.`{lake.bronze_events}`")


def test_silver_writer_is_idempotent_per_batch(spark, lake, tmp_path: Path) -> None:
    """Replaying a micro-batch id (crash after commit, before checkpoint) adds no rows."""
    from storage.delta_tables import ensure_tables, stable_txn_app_id
    from streaming.jobs.silver_writer import SilverBatchWriter
    from streaming.transformations.normalization import normalize_events
    from streaming.transformations.parsing import decode_kafka_records, parse_events
    from streaming.transformations.validation import valid_events, with_validation

    ensure_tables(spark, lake, ["silver_events"])
    events = [
        make_event(event_id=f"id-{i}", produced_ts="2026-01-01T12:00:00.000Z") for i in range(25)
    ]
    batch = normalize_events(
        valid_events(
            with_validation(parse_events(decode_kafka_records(kafka_rows(spark, events))), 300)
        ),
        10,
    )
    app_id = stable_txn_app_id(str(tmp_path / "chk"), "silver_events")
    assert stable_txn_app_id(str(tmp_path / "chk"), "silver_events") == app_id
    writer = SilverBatchWriter(lake.silver_events, app_id, tmp_path / "commits.jsonl")

    writer(batch, 0)
    writer(batch, 0)  # replay of the same batch id
    assert spark.read.format("delta").load(lake.silver_events).count() == 25
    writer(batch, 1)  # a genuinely new batch is written
    table = spark.read.format("delta").load(lake.silver_events)
    assert table.count() == 50
    assert sorted(r["batch_id"] for r in table.select("batch_id").distinct().collect()) == [0, 1]

    writer.flush(timeout=60)
    commits = [json.loads(line) for line in (tmp_path / "commits.jsonl").read_text().splitlines()]
    assert commits[0]["rows"] == 25
    assert sum(commits[0]["latency_hist"].values()) == 25


def test_raw_writer_splits_bronze_and_quarantine_idempotently(spark, lake, tmp_path) -> None:
    from storage.delta_tables import ensure_tables
    from streaming.jobs.raw_writer import RawBatchWriter
    from streaming.transformations.parsing import decode_kafka_records

    ensure_tables(spark, lake, ["bronze_events", "silver_quarantine"])
    decoded = decode_kafka_records(kafka_rows(spark, [make_event(), "{broken", make_event()]))
    writer = RawBatchWriter(lake.bronze_events, lake.silver_quarantine, "app-1", 300)
    writer(decoded, 7)
    writer(decoded, 7)
    assert spark.read.format("delta").load(lake.bronze_events).count() == 3
    quarantine = spark.read.format("delta").load(lake.silver_quarantine).collect()
    assert len(quarantine) == 1
    assert "malformed_json" in quarantine[0]["validation_errors"]


def test_time_travel_and_history(spark, lake) -> None:
    from delta.tables import DeltaTable

    from storage.delta_tables import ensure_tables

    ensure_tables(spark, lake, ["gold_baselines"])
    rows = [("iot", "s1", "m", 1.0, 2.0, 0.0, None)]
    schema = (
        "scenario string, source_id string, metric string, count double, mean double, "
        "m2 double, updated_at timestamp"
    )
    spark.createDataFrame(rows, schema).write.format("delta").mode("overwrite").save(
        lake.gold_baselines
    )
    spark.createDataFrame([("iot", "s1", "m", 2.0, 3.0, 0.5, None)], schema).write.format(
        "delta"
    ).mode("overwrite").save(lake.gold_baselines)
    history = DeltaTable.forPath(spark, lake.gold_baselines).history().collect()
    assert len(history) == 3  # create + 2 overwrites
    v1 = spark.read.format("delta").option("versionAsOf", 1).load(lake.gold_baselines)
    assert v1.collect()[0]["mean"] == 2.0


def test_optimize_and_vacuum(spark, lake) -> None:
    from storage.delta_tables import ensure_tables, optimize_and_vacuum

    ensure_tables(spark, lake, ["bronze_events", "gold_anomaly_summary"])
    result = optimize_and_vacuum(spark, lake, ["bronze_events", "gold_anomaly_summary"])
    assert result == {"bronze_events": "ok", "gold_anomaly_summary": "ok"}

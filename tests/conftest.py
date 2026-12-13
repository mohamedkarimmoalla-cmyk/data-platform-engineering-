"""Shared pytest fixtures.

Spark fixtures are skipped automatically when no JVM is available (e.g. a Windows
laptop without Java); run the full suite inside the platform container:

    docker compose --profile test run --rm tests
"""

from __future__ import annotations

import json
import os
import shutil
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def _java_available() -> bool:
    return bool(os.environ.get("JAVA_HOME") or shutil.which("java"))


@pytest.fixture(scope="session")
def spark() -> Iterator[object]:
    if not _java_available():
        pytest.skip("Java is not available - run Spark tests in the platform container")
    pyspark = pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    tmp = Path(os.environ.get("SPARK_TEST_TMP", "/tmp/reti-spark-tests"))
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True, exist_ok=True)
    from streaming.jobs.runtime import PROCESS_FREE_LOCAL_FS_CONF, process_free_local_fs_available

    builder = SparkSession.builder
    if process_free_local_fs_available():  # exercise the same filesystem as production
        for key, value in PROCESS_FREE_LOCAL_FS_CONF.items():
            builder = builder.config(key, value)
    session = (
        builder.master("local[2]")
        .appName("reti-tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.databricks.delta.snapshotPartitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str(tmp / "warehouse"))
        .config("spark.driver.memory", "1g")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    assert pyspark.__version__.startswith("3.5")
    yield session
    session.stop()


def make_event(**overrides: object) -> dict[str, object]:
    """A valid event payload; override any field (use ``None`` to drop it)."""
    event: dict[str, object] = {
        "schema_version": 1,
        "event_id": "00000000-0000-4000-8000-000000000001",
        "scenario": "iot",
        "event_type": "temperature_reading",
        "source_id": "sensor-0001",
        "event_ts": "2026-01-01T12:00:00.000Z",
        "produced_ts": "2026-01-01T12:00:00.050Z",
        "metric": "temperature_c",
        "value": 21.5,
        "unit": "celsius",
        "attributes": {"site": "plant-tunis", "region": "emea"},
    }
    for key, value in overrides.items():
        if value is None:
            event.pop(key, None)
        else:
            event[key] = value
    return event


def kafka_rows(
    spark: object,
    payloads: list[str | dict[str, object]],
    kafka_ts: datetime | None = None,
    topic: str = "events.iot",
) -> object:
    """Build a DataFrame shaped like the Kafka source (binary key/value + metadata)."""
    from pyspark.sql.types import (
        BinaryType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    schema = StructType(
        [
            StructField("key", BinaryType()),
            StructField("value", BinaryType()),
            StructField("topic", StringType()),
            StructField("partition", IntegerType()),
            StructField("offset", LongType()),
            StructField("timestamp", TimestampType()),
        ]
    )
    ts = kafka_ts or datetime(2026, 1, 1, 12, 0, 1, tzinfo=UTC)
    rows = []
    for offset, payload in enumerate(payloads):
        text = payload if isinstance(payload, str) else json.dumps(payload)
        rows.append((b"k", text.encode(), topic, 0, offset, ts))
    return spark.createDataFrame(rows, schema)  # type: ignore[attr-defined]

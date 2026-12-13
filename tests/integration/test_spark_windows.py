"""Window aggregation and watermark tests (batch + real streaming execution)."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import pytest

pytestmark = pytest.mark.spark

T0 = datetime(2026, 1, 1, 12, 0, 0)


def _silver_rows(spark, events):
    from pyspark.sql import functions as F

    rows = [
        (
            f"e{i}",
            "iot",
            "temperature_reading",
            "temperature_c",
            f"s{i % 3}",
            float(v),
            datetime.fromisoformat(ts),
            late,
        )
        for i, (ts, v, late) in enumerate(events)
    ]
    return spark.createDataFrame(
        rows,
        "event_id string, scenario string, event_type string, metric string, "
        "source_id string, value double, event_time timestamp, is_late int",
    ).withColumn("event_date", F.to_date("event_time"))


def test_window_spec_labels() -> None:
    from streaming.windows.aggregations import WindowSpec, build_window_specs

    specs = build_window_specs(["10 seconds", "1 minute", "1 hour"], [("5 minutes", "1 minute")])
    assert [s.label for s in specs] == [
        "tumbling_10s",
        "tumbling_1m",
        "tumbling_1h",
        "sliding_5m_every_1m",
    ]
    assert WindowSpec("5 minutes", "1 minute").slide_seconds == 60
    with pytest.raises(ValueError):
        build_window_specs(["1 minute", "60 seconds"], [])


def test_tumbling_window_aggregates(spark) -> None:
    from streaming.windows.aggregations import WindowSpec, windowed_aggregates

    df = _silver_rows(
        spark,
        [
            ("2026-01-01T12:00:01", 10, 0),
            ("2026-01-01T12:00:05", 20, 1),
            ("2026-01-01T12:00:09", 30, 0),
            ("2026-01-01T12:00:12", 100, 0),
        ],
    )
    out = {
        r["window_start"]: r
        for r in windowed_aggregates(df, WindowSpec("10 seconds"), "30 seconds").collect()
    }
    first = out[T0]
    assert first["window_spec"] == "tumbling_10s"
    assert first["event_count"] == 3
    assert first["late_event_count"] == 1
    assert first["value_avg"] == pytest.approx(20.0)
    assert (first["value_min"], first["value_max"]) == (10.0, 30.0)
    assert first["value_stddev"] == pytest.approx(10.0)
    assert first["source_count"] == 3
    assert out[datetime(2026, 1, 1, 12, 0, 10)]["event_count"] == 1


def test_sliding_window_counts_each_event_in_overlapping_windows(spark) -> None:
    from streaming.windows.aggregations import WindowSpec, windowed_aggregates

    df = _silver_rows(spark, [("2026-01-01T12:00:30", 1, 0)])
    rows = windowed_aggregates(df, WindowSpec("2 minutes", "1 minute"), "1 minute").collect()
    assert len(rows) == 2  # [11:59, 12:01) and [12:00, 12:02)
    assert all(r["event_count"] == 1 and r["slide_seconds"] == 60 for r in rows)


def _write_batch(directory: Path, name: str, events: list[tuple[str, str, float]]) -> None:
    with open(directory / f"{name}.json", "w", encoding="utf-8") as handle:
        for event_id, ts, value in events:
            handle.write(
                json.dumps(
                    {
                        "event_id": event_id,
                        "scenario": "iot",
                        "event_type": "t",
                        "metric": "m",
                        "source_id": "s",
                        "value": value,
                        "event_time": ts,
                        "is_late": 0,
                    }
                )
                + "\n"
            )


def test_streaming_watermark_finalises_windows_and_drops_too_late_events(
    spark, tmp_path: Path
) -> None:
    """Real Structured Streaming run: three micro-batches through a file source.

    batch 1: events at 12:00:01-12:00:05            -> watermark = 12:00:05 - 10s
    batch 2: event at 12:00:30 (advances watermark to 12:00:20, closes [12:00:00,12:00:10))
             + late event 12:00:08 (arrives before the watermark passes it: counted)
    batch 3: very late event 12:00:02 (watermark already 12:00:20: dropped)
    """
    from streaming.windows.aggregations import WindowSpec, windowed_aggregates

    source, sink = tmp_path / "in", tmp_path / "out"
    source.mkdir()
    schema = (
        "event_id string, scenario string, event_type string, metric string, "
        "source_id string, value double, event_time timestamp, is_late int"
    )
    stream = spark.readStream.schema(schema).option("maxFilesPerTrigger", 1).json(str(source))
    agg = windowed_aggregates(stream, WindowSpec("10 seconds"), "10 seconds")

    def run_batch() -> None:
        query = (
            agg.writeStream.format("delta")
            .outputMode("append")
            .option("checkpointLocation", str(tmp_path / "chk"))
            .trigger(availableNow=True)
            .start(str(sink))
        )
        query.awaitTermination(120)

    _write_batch(
        source, "b1", [("a", "2026-01-01T12:00:01", 1.0), ("b", "2026-01-01T12:00:05", 2.0)]
    )
    run_batch()
    _write_batch(
        source, "b2", [("c", "2026-01-01T12:00:30", 3.0), ("d", "2026-01-01T12:00:08", 4.0)]
    )
    run_batch()
    _write_batch(
        source, "b3", [("e", "2026-01-01T12:00:02", 100.0), ("f", "2026-01-01T12:00:45", 5.0)]
    )
    run_batch()
    _write_batch(source, "b4", [("g", "2026-01-01T12:01:30", 6.0)])
    run_batch()

    result = {r["window_start"]: r for r in spark.read.format("delta").load(str(sink)).collect()}
    first = result[T0]
    assert first["event_count"] == 3  # a, b and the in-watermark late event d
    assert first["value_max"] == 4.0  # the too-late event e (100.0) was dropped
    # [12:00:30, 12:00:40) is finalised once the watermark passes 12:00:40
    assert result[datetime(2026, 1, 1, 12, 0, 30)]["event_count"] == 1
    # the window of the newest event is still open (watermark 12:01:20 < 12:01:40)
    assert datetime(2026, 1, 1, 12, 1, 30) not in result


def test_all_window_specs_run_in_one_streaming_query(spark, tmp_path: Path) -> None:
    """The Gold job computes every window specification in a single streaming query."""
    from streaming.windows.aggregations import WindowSpec, all_window_aggregates

    source, sink = tmp_path / "in", tmp_path / "out"
    source.mkdir()
    schema = (
        "event_id string, scenario string, event_type string, metric string, "
        "source_id string, value double, event_time timestamp, is_late int"
    )
    stream = spark.readStream.schema(schema).option("maxFilesPerTrigger", 1).json(str(source))
    specs = [WindowSpec("10 seconds"), WindowSpec("1 minute"), WindowSpec("1 minute", "30 seconds")]
    agg = all_window_aggregates(stream, specs, "5 seconds")

    def run_batch() -> None:
        query = (
            agg.writeStream.format("delta")
            .outputMode("append")
            .option("checkpointLocation", str(tmp_path / "chk"))
            .trigger(availableNow=True)
            .start(str(sink))
        )
        query.awaitTermination(120)

    _write_batch(
        source, "b1", [("a", "2026-01-01T12:00:01", 1.0), ("b", "2026-01-01T12:00:15", 2.0)]
    )
    run_batch()
    _write_batch(source, "b2", [("c", "2026-01-01T12:03:00", 3.0)])  # closes all 12:00 windows
    run_batch()
    _write_batch(source, "b3", [("d", "2026-01-01T12:03:01", 4.0)])  # no-data/eviction batch
    run_batch()

    rows = spark.read.format("delta").load(str(sink)).collect()
    by_spec: dict[str, dict[datetime, int]] = {}
    for r in rows:
        by_spec.setdefault(r["window_spec"], {})[r["window_start"]] = r["event_count"]
    assert by_spec["tumbling_10s"][T0] == 1
    assert by_spec["tumbling_10s"][datetime(2026, 1, 1, 12, 0, 10)] == 1
    assert by_spec["tumbling_1m"][T0] == 2
    # sliding 1m/30s: 12:00:01 and 12:00:15 both fall in [11:59:30,12:00:30) and [12:00,12:01)
    assert by_spec["sliding_1m_every_30s"][datetime(2026, 1, 1, 11, 59, 30)] == 2
    assert by_spec["sliding_1m_every_30s"][T0] == 2

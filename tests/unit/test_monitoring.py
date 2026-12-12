from __future__ import annotations

import json
import time
from pathlib import Path

import pytest

from monitoring.health import HealthCheck, evaluate_lag, evaluate_query, overall_status
from monitoring.kafka_monitor import compute_lag, parse_offsets, processed_offsets_from_progress
from monitoring.latency import latency_histogram, merge_histograms, percentile, summarize
from monitoring.metrics_store import (
    append_jsonl,
    read_json,
    read_jsonl_all,
    read_jsonl_tail,
    write_json_atomic,
)


# --------------------------------------------------------------------------- latency
def test_percentiles_use_upper_bucket_edge() -> None:
    hist = {0: 50, 1: 45, 9: 4, 99: 1}  # 10 ms buckets
    assert percentile(hist, 50, 10) == 10.0
    assert percentile(hist, 95, 10) == 20.0
    assert percentile(hist, 99, 10) == 100.0
    assert percentile(hist, 100, 10) == 1000.0
    assert percentile({}, 50, 10) is None
    with pytest.raises(ValueError):
        percentile(hist, 0, 10)


def test_histograms_merge_exactly() -> None:
    merged = merge_histograms([{"1": 2, "3": 1}, {1: 3}, {"4": 0}])
    assert merged == {1: 5, 3: 1}
    stats = summarize(merged, 10)
    assert stats["count"] == 6
    assert stats["p50_ms"] == 20.0
    assert stats["max_ms"] == 40.0


@pytest.mark.parametrize("produced_ms", [1_000_000, 1_000_003, 1_000_009])
@pytest.mark.parametrize("commit_ms", [1_001_234, 1_001_240, 1_001_249])
def test_latency_histogram_never_understates(produced_ms: int, commit_ms: int) -> None:
    histogram = latency_histogram({produced_ms // 10: 1}, commit_ms, 10)
    true_bucket = (commit_ms - produced_ms) // 10
    (bucket,) = histogram
    assert true_bucket <= bucket <= true_bucket + 1


def test_latency_histogram_merges_buckets_and_clamps_clock_skew() -> None:
    histogram = latency_histogram({100: 2, 101: 3, 500: 1}, commit_ms=1_015, bucket_ms=10)
    assert histogram == {1: 2, 0: 3 + 1}  # 1015-1000 -> 1, 1015-1010 -> 0, future -> 0


# --------------------------------------------------------------------------- metrics store
def test_atomic_json_roundtrip(tmp_path: Path) -> None:
    path = tmp_path / "a" / "b.json"
    write_json_atomic(path, {"x": 1})
    assert read_json(path) == {"x": 1}
    assert read_json(tmp_path / "missing.json") is None
    assert not list(path.parent.glob("*.tmp"))


def test_jsonl_tail_and_rotation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "log.jsonl"
    append_jsonl(path, ({"i": i} for i in range(5000)))
    tail = read_jsonl_tail(path, 10)
    assert [r["i"] for r in tail] == list(range(4990, 5000))
    with open(path, "a", encoding="utf-8") as handle:
        handle.write('{"torn": ')  # simulated partial write is skipped
    assert read_jsonl_tail(path, 3)[-1] == {"i": 4999}
    monkeypatch.setattr("monitoring.metrics_store.MAX_JSONL_BYTES", 10)
    append_jsonl(path, [{"i": "after-rotation"}])
    assert (tmp_path / "log.jsonl.1").exists()
    assert read_jsonl_all(path)[-1] == {"i": "after-rotation"}


# --------------------------------------------------------------------------- kafka lag
def test_lag_computation() -> None:
    log_end = {"events.iot": {"0": 100, "1": 50}, "events.app": {"0": 10}}
    processed = parse_offsets(json.dumps({"events.iot": {"0": 90, "1": 50}}))
    lag = compute_lag(log_end, processed)
    assert lag == {"total": 20, "per_topic": {"events.iot": 10, "events.app": 10}}


def test_processed_offsets_from_listener_progress() -> None:
    progress = {
        "sources": [
            {
                "description": "KafkaV2[Subscribe[events.iot]]",
                "end_offset": {"events.iot": {"0": 7, "1": 9}},
            },
            {"description": "DeltaSource[/data/x]", "end_offset": {"sourceVersion": 1}},
        ]
    }
    assert processed_offsets_from_progress(progress) == {"events.iot": {"0": 7, "1": 9}}
    assert processed_offsets_from_progress(None) == {}
    assert parse_offsets("not json") == {}


# --------------------------------------------------------------------------- health
def _snapshot(status: str, age: float, trigger_ms: int = 900) -> dict:
    return {
        "status": status,
        "updated_at_epoch": time.time() - age,
        "last_progress": {
            "batch_id": 3,
            "processed_rows_per_second": 100.0,
            "duration_ms": {"triggerExecution": trigger_ms},
        },
    }


def test_query_health_states() -> None:
    assert evaluate_query("q", None, 60).status == "unknown"
    assert evaluate_query("q", _snapshot("active", 5), 60).status == "ok"
    assert evaluate_query("q", _snapshot("active", 120), 60).status == "critical"
    assert evaluate_query("q", _snapshot("active", 5, 45_000), 60).status == "warning"
    assert evaluate_query("q", _snapshot("idle", 999), 60).status == "idle"
    failed = {"status": "failed", "exception": "boom", "updated_at_epoch": time.time()}
    assert evaluate_query("q", failed, 60) == HealthCheck("q", "critical", "boom")


def test_lag_health_and_overall_status() -> None:
    assert evaluate_lag(None, 100).status == "unknown"
    assert evaluate_lag(50, 100).status == "ok"
    assert evaluate_lag(150, 100).status == "warning"
    assert evaluate_lag(500, 100).status == "critical"
    ok, idle = HealthCheck("a", "ok", ""), HealthCheck("b", "idle", "")
    assert overall_status([ok, idle]) == "ok"
    assert overall_status([idle]) == "idle"
    assert overall_status([ok, HealthCheck("c", "warning", "")]) == "warning"
    assert overall_status([HealthCheck("c", "critical", ""), ok]) == "critical"

"""Data access for the monitoring dashboard.

Every number shown in the dashboard comes from one of these functions, which read the
platform's real state: listener snapshots, the Silver commit log, the Delta tables,
Kafka and the Spark master REST endpoint. Functions return ``None``/empty frames when a
source is unavailable so the UI can render an explicit "unavailable" state.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime, timedelta
from typing import Any

import pandas as pd
import requests

from config.settings import Settings
from monitoring import lakehouse_reader as lake
from monitoring.kafka_monitor import compute_lag, log_end_offsets, processed_offsets_from_progress
from monitoring.latency import merge_histograms, summarize
from monitoring.metrics_store import read_json, read_jsonl_tail


def query_snapshots(settings: Settings) -> dict[str, dict[str, Any]]:
    directory = settings.lakehouse.metrics_root / "queries"
    snapshots = {}
    for path in sorted(directory.glob("*.latest.json")):
        data = read_json(path)
        if data:
            snapshots[path.name.removesuffix(".latest.json")] = data
    return snapshots


def query_history(settings: Settings, name: str, minutes: int = 15) -> pd.DataFrame:
    records = read_jsonl_tail(settings.lakehouse.metrics_root / "queries" / f"{name}.jsonl", 3000)
    if not records:
        return pd.DataFrame()
    frame = pd.DataFrame(
        [
            {
                "time": pd.to_datetime(r["timestamp"], utc=True),
                "input_rows_per_second": r.get("input_rows_per_second") or 0.0,
                "processed_rows_per_second": r.get("processed_rows_per_second") or 0.0,
                "num_input_rows": r.get("num_input_rows", 0),
                "trigger_ms": (r.get("duration_ms") or {}).get("triggerExecution"),
                "dropped_by_watermark": r.get("state_rows_dropped_by_watermark", 0),
            }
            for r in records
        ]
    )
    cutoff = pd.Timestamp.now(tz="UTC") - pd.Timedelta(minutes=minutes)
    return frame[frame["time"] >= cutoff]


def silver_commits(settings: Settings, minutes: int = 15) -> list[dict[str, Any]]:
    """Silver batch commits in the window; replays of a batch keep the first commit."""
    records = read_jsonl_tail(settings.lakehouse.metrics_root / "silver_commits.jsonl", 5000)
    cutoff_ms = (time.time() - minutes * 60) * 1000
    first: dict[int, dict[str, Any]] = {}
    for record in records:
        if record.get("commit_ms", 0) < cutoff_ms:
            continue
        batch = record["batch_id"]
        if batch not in first or record["commit_ms"] < first[batch]["commit_ms"]:
            first[batch] = record
    return sorted(first.values(), key=lambda r: r["commit_ms"])


def latency_summary(commits: list[dict[str, Any]], bucket_ms: int) -> dict[str, Any]:
    histogram = merge_histograms(c.get("latency_hist", {}) for c in commits)
    return summarize(histogram, bucket_ms)


def latency_timeline(commits: list[dict[str, Any]], bucket_ms: int) -> pd.DataFrame:
    """p50/p95/p99 per 10-second interval of commit time."""
    if not commits:
        return pd.DataFrame()
    groups: dict[int, list[dict[str, Any]]] = {}
    for commit in commits:
        groups.setdefault(commit["commit_ms"] // 10_000, []).append(commit)
    rows = []
    for key, items in sorted(groups.items()):
        stats = latency_summary(items, bucket_ms)
        rows.append(
            {
                "time": pd.to_datetime(key * 10_000, unit="ms", utc=True),
                "p50": stats["p50_ms"],
                "p95": stats["p95_ms"],
                "p99": stats["p99_ms"],
                "events": stats["count"],
            }
        )
    return pd.DataFrame(rows)


def kafka_lag(settings: Settings, snapshots: dict[str, dict[str, Any]]) -> dict[str, Any] | None:
    try:
        ends = log_end_offsets(settings.kafka.bootstrap_servers, settings.kafka.topics, timeout=3.0)
    except Exception:
        return None
    result: dict[str, Any] = {"log_end_total": sum(sum(p.values()) for p in ends.values())}
    for name in ("bronze_ingest", "silver_events"):
        progress = (snapshots.get(name) or {}).get("last_progress")
        result[name] = compute_lag(ends, processed_offsets_from_progress(progress))
    return result


def producer_stats(settings: Settings, fresh_seconds: float = 30.0) -> list[dict[str, Any]]:
    directory = settings.lakehouse.metrics_root / "producers"
    stats = []
    now = datetime.now(UTC)
    for path in sorted(directory.glob("*.json")):
        data = read_json(path)
        if not data:
            continue
        updated = pd.to_datetime(data.get("updated_at"), utc=True)
        data["fresh"] = bool(
            updated is not pd.NaT
            and (now - updated).total_seconds() < fresh_seconds
            and data.get("status") == "running"
        )
        stats.append(data)
    return stats


def spark_cluster(settings: Settings) -> dict[str, Any] | None:
    try:
        response = requests.get(f"{settings.monitoring.spark_master_ui}/json/", timeout=3)
        response.raise_for_status()
        data = response.json()
    except Exception:
        return None
    return {
        "status": data.get("status"),
        "workers_alive": sum(1 for w in data.get("workers", []) if w.get("state") == "ALIVE"),
        "cores": data.get("cores"),
        "cores_used": data.get("coresused"),
        "memory_mb": data.get("memory"),
        "memory_used_mb": data.get("memoryused"),
        "active_apps": [a.get("name") for a in data.get("activeapps", [])],
    }


def table_totals(settings: Settings) -> dict[str, dict[str, Any] | None]:
    lh = settings.lakehouse
    return {
        "bronze": lake.table_info(lh.bronze_events),
        "silver": lake.table_info(lh.silver_events),
        "quarantine": lake.table_info(lh.silver_quarantine),
        "gold_windows": lake.table_info(lh.gold_window_aggregates),
        "anomalies": lake.table_info(lh.gold_anomalies),
    }


def gold_windows(settings: Settings, window_spec: str, minutes: int) -> pd.DataFrame:
    since = datetime.now(UTC) - timedelta(minutes=minutes)
    return lake.read_recent(
        settings.lakehouse.gold_window_aggregates,
        "window_date",
        "window_start",
        since,
        columns=[
            "window_spec",
            "window_start",
            "scenario",
            "event_type",
            "metric",
            "event_count",
            "late_event_count",
            "value_avg",
            "value_p95",
            "source_count",
        ],
        extra_filters=[("window_spec", "=", window_spec)],
    )


def recent_anomalies(settings: Settings, minutes: int = 60) -> pd.DataFrame:
    since = datetime.now(UTC) - timedelta(minutes=minutes)
    frame = lake.read_recent(
        settings.lakehouse.gold_anomalies,
        "anomaly_date",
        "event_time",
        since,
        columns=[
            "detected_at",
            "event_time",
            "severity",
            "severity_rank",
            "detector",
            "scenario",
            "source_id",
            "metric",
            "value",
            "z_score",
            "message",
            "injected_label",
        ],
    )
    if frame.empty:
        return frame
    return frame.sort_values("event_time", ascending=False).reset_index(drop=True)

"""Reproducible end-to-end load test.

What is measured (nothing is estimated or extrapolated):

* **Producer throughput** - events acknowledged by Kafka (acks=all) per second.
* **Pipeline throughput** - events committed to the Silver Delta table per second during
  the steady-state window (after warm-up), from the Silver commit log.
* **End-to-end latency** - per event ``Silver commit time - producer timestamp``
  (exact to 10 ms buckets, never understated), P50 / P95 / P99 / max.
* **Consumer lag** - Kafka log-end offsets minus offsets processed by the Silver query,
  sampled every 2 s.
* **Error rate** - producer delivery failures / events sent.
* **CPU / memory** per container (Docker Engine API, when the socket is mounted).

Usage (from the repository root, with the platform running and the demo producer
stopped so only benchmark traffic is measured)::

    docker compose stop producer
    docker compose --profile bench run --rm benchmark \
        python -m benchmarks.run_benchmark --rate 8700 --duration 180 --warmup 60
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import platform
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from benchmarks.report import render_markdown
from benchmarks.resources import ResourceSampler
from config.logging_setup import configure_logging
from config.settings import get_settings
from monitoring.kafka_monitor import compute_lag, log_end_offsets, processed_offsets_from_progress
from monitoring.latency import merge_histograms, summarize
from monitoring.metrics_store import read_json, read_jsonl_all
from producers.generators import GeneratorConfig, MixedWorkloadGenerator

logger = logging.getLogger("benchmark")
RESULTS_DIR = Path(__file__).resolve().parent / "results"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="End-to-end streaming benchmark")
    parser.add_argument("--rate", type=float, required=True, help="target events/second")
    parser.add_argument("--duration", type=float, default=180, help="load duration (s)")
    parser.add_argument(
        "--warmup", type=float, default=60, help="seconds excluded from steady-state statistics"
    )
    parser.add_argument(
        "--workers", type=int, default=0, help="producer processes (0 = one per 3000 ev/s)"
    )
    parser.add_argument("--scenarios", default="iot,app,finance,infra")
    parser.add_argument("--drain-timeout", type=float, default=300)
    parser.add_argument("--label", default=None)
    parser.add_argument("--target-rate", type=float, default=8700.0)
    parser.add_argument("--target-p95-ms", type=float, default=3800.0)
    return parser.parse_args(argv)


def host_specs() -> dict[str, Any]:
    cpu_model = "unknown"
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                cpu_model = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass
    mem_gb = None
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal"):
                mem_gb = round(int(line.split()[1]) / 1024 / 1024, 1)
    except OSError:
        pass
    return {
        "cpu_model": cpu_model,
        "logical_cpus_visible": os.cpu_count(),
        "memory_gb_visible": mem_gb,
        "python": platform.python_version(),
    }


def average_event_size(scenarios: list[str], samples: int = 2000) -> float:
    generator = MixedWorkloadGenerator(scenarios, GeneratorConfig(seed=1, run_id="bench"))
    return sum(len(generator.next()[1].value) for _ in range(samples)) / samples


class LagSampler(threading.Thread):
    def __init__(self, interval: float = 2.0) -> None:
        super().__init__(daemon=True)
        self.interval = interval
        self.samples: list[dict[str, Any]] = []
        self.stop_event = threading.Event()
        self.settings = get_settings()

    def sample(self) -> dict[str, Any] | None:
        try:
            ends = log_end_offsets(
                self.settings.kafka.bootstrap_servers, self.settings.kafka.topics, timeout=3
            )
        except Exception:
            return None
        queries = self.settings.lakehouse.metrics_root / "queries"
        result: dict[str, Any] = {
            "t": time.time(),
            "log_end": sum(sum(p.values()) for p in ends.values()),
        }
        for name in ("silver_events", "bronze_ingest"):
            snapshot = read_json(queries / f"{name}.latest.json") or {}
            processed = processed_offsets_from_progress(snapshot.get("last_progress"))
            result[f"{name}_lag"] = compute_lag(ends, processed)["total"]
        return result

    def run(self) -> None:
        while not self.stop_event.is_set():
            sample = self.sample()
            if sample:
                self.samples.append(sample)
            self.stop_event.wait(self.interval)


def silver_commits_between(start_ms: float, end_ms: float) -> list[dict[str, Any]]:
    path = get_settings().lakehouse.metrics_root / "silver_commits.jsonl"
    first: dict[int, dict[str, Any]] = {}
    for record in read_jsonl_all(path):
        if not start_ms <= record["commit_ms"] <= end_ms:
            continue
        batch = record["batch_id"]
        if batch not in first or record["commit_ms"] < first[batch]["commit_ms"]:
            first[batch] = record  # a replayed batch keeps its first (real) commit
    return sorted(first.values(), key=lambda r: r["commit_ms"])


def run_producer(
    args: argparse.Namespace, run_id: str, workers: int, summary_path: Path
) -> dict[str, Any]:
    command = [
        sys.executable,
        "-m",
        "producers.run",
        "--rate",
        str(args.rate),
        "--duration",
        str(args.duration),
        "--workers",
        str(workers),
        "--scenarios",
        args.scenarios,
        "--run-id",
        run_id,
        "--name",
        f"bench-{run_id}",
        "--summary-file",
        str(summary_path),
    ]
    logger.info("starting load", extra={"command": " ".join(command)})
    subprocess.run(command, check=False)
    return read_json(summary_path) or {}


def main(argv: list[str] | None = None) -> int:
    configure_logging("benchmark")
    args = parse_args(argv)
    settings = get_settings()
    workers = args.workers or max(1, int(args.rate // 3000) + 1)
    run_id = args.label or f"bench-{int(args.rate)}eps-{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    out_dir = RESULTS_DIR / run_id
    out_dir.mkdir(parents=True, exist_ok=True)

    lag = LagSampler()
    resources = ResourceSampler()
    resources.start()
    lag.start()
    time.sleep(4)
    baseline_lag = lag.samples[-1]["silver_events_lag"] if lag.samples else None

    load_start = time.time()
    producer = run_producer(args, run_id, workers, out_dir / "producer_summary.json")
    load_end = time.time()

    drain_deadline = time.time() + args.drain_timeout
    drained_at = None
    while time.time() < drain_deadline:
        time.sleep(2)
        if (
            lag.samples
            and lag.samples[-1]["t"] > load_end
            and lag.samples[-1]["silver_events_lag"] == 0
        ):
            drained_at = lag.samples[-1]["t"]
            break
    time.sleep(3)  # let the final commit records land
    lag.stop_event.set()
    resources.stop()

    steady_start = load_start + args.warmup
    steady = silver_commits_between(steady_start * 1000, load_end * 1000)
    all_run = silver_commits_between(load_start * 1000, (drained_at or time.time()) * 1000)
    bucket = settings.monitoring.latency_bucket_ms
    steady_hist = merge_histograms(c["latency_hist"] for c in steady)
    full_hist = merge_histograms(c["latency_hist"] for c in all_run)
    steady_seconds = max(load_end - steady_start, 1e-6)
    steady_rows = sum(c["rows"] for c in steady)
    lag_in_window = [s for s in lag.samples if steady_start <= s["t"] <= load_end]
    batch_seconds = [(c["commit_ms"] - c["batch_start_ms"]) / 1000 for c in steady]

    sent = producer.get("sent", 0)
    result = {
        "run_id": run_id,
        "timestamp_utc": datetime.now(UTC).isoformat(timespec="seconds"),
        "workload": {
            "target_rate_eps": args.rate,
            "duration_s": args.duration,
            "warmup_s": args.warmup,
            "scenarios": args.scenarios.split(","),
            "producer_workers": workers,
            "avg_event_size_bytes": round(average_event_size(args.scenarios.split(",")), 1),
            "late_duplicate_malformed_ratios": [0, 0, 0],
        },
        "configuration": {
            "spark_master": settings.streaming.spark_master,
            "ingest_trigger": settings.streaming.ingest_trigger,
            "bronze_trigger": settings.streaming.bronze_trigger,
            "shuffle_partitions": settings.streaming.shuffle_partitions,
            "ingest_cores_max": settings.streaming.ingest_cores_max,
            "kafka_partitions_per_topic": settings.kafka.partitions,
            "kafka_acks": settings.kafka.acks,
            "dedup_watermark": settings.streaming.dedup_watermark,
        },
        "host": {**host_specs(), **resources.host},
        "producer": {
            "sent": sent,
            "delivered": producer.get("delivered"),
            "failed": producer.get("failed"),
            "achieved_rate_eps": producer.get("achieved_rate"),
            "error_rate": round((producer.get("failed", 0) or 0) / sent, 6) if sent else None,
        },
        "pipeline": {
            "steady_state_window_s": round(steady_seconds, 1),
            "steady_state_rows": steady_rows,
            "steady_state_throughput_eps": round(steady_rows / steady_seconds, 1),
            "steady_state_batches": len(steady),
            "batch_duration_s_avg": round(sum(batch_seconds) / len(batch_seconds), 2)
            if batch_seconds
            else None,
            "batch_duration_s_max": round(max(batch_seconds), 2) if batch_seconds else None,
            "rows_committed_whole_run": sum(c["rows"] for c in all_run),
            "drained": drained_at is not None,
            "drain_seconds_after_load": round(drained_at - load_end, 1) if drained_at else None,
        },
        "latency_ms": {
            "steady_state": summarize(steady_hist, bucket),
            "whole_run": summarize(full_hist, bucket),
        },
        "consumer_lag_events": {
            "before_run": baseline_lag,
            "steady_state_max": max((s["silver_events_lag"] for s in lag_in_window), default=None),
            "steady_state_avg": round(
                sum(s["silver_events_lag"] for s in lag_in_window) / len(lag_in_window)
            )
            if lag_in_window
            else None,
            "bronze_steady_state_max": max(
                (s["bronze_ingest_lag"] for s in lag_in_window), default=None
            ),
        },
        "resources": resources.summary(steady_start, load_end)
        if resources.available
        else "unavailable (docker socket not mounted)",
    }
    p95 = result["latency_ms"]["steady_state"]["p95_ms"]
    result["targets"] = {
        "throughput_target_eps": args.target_rate,
        "p95_target_ms": args.target_p95_ms,
        "throughput_met": result["pipeline"]["steady_state_throughput_eps"]
        >= args.target_rate * 0.98
        and args.rate >= args.target_rate,
        "p95_met": p95 is not None and p95 <= args.target_p95_ms,
    }
    (out_dir / "result.json").write_text(json.dumps(result, indent=2))
    (out_dir / "lag_samples.json").write_text(json.dumps(lag.samples))
    (out_dir / "REPORT.md").write_text(render_markdown(result))
    print(json.dumps(result, indent=2))
    logger.info("benchmark finished", extra={"output": str(out_dir)})
    return 0


if __name__ == "__main__":
    sys.exit(main())

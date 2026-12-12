"""Command-line event producer.

Examples::

    # steady demo traffic, all scenarios
    python -m producers.run --rate 500

    # fixed-size deterministic run (used by recovery tests)
    python -m producers.run --rate 2000 --max-events 20000 --seed 7 --run-id rec-1

    # high-throughput load generation with 4 processes
    python -m producers.run --rate 9000 --workers 4 --duration 120
"""

from __future__ import annotations

import argparse
import contextlib
import json
import logging
import multiprocessing as mp
import os
import signal
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from config.logging_setup import configure_logging
from config.settings import SCENARIOS, get_settings
from monitoring.metrics_store import write_json_atomic
from producers.generators import GeneratorConfig, MixedWorkloadGenerator
from producers.kafka_producer import EventProducer, RateLimiter

logger = logging.getLogger("producer")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Synthetic event producer")
    parser.add_argument(
        "--scenarios",
        default=",".join(SCENARIOS),
        help="comma separated subset of: " + ",".join(SCENARIOS),
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=500.0,
        help="target events/second across all workers (0 = unlimited)",
    )
    parser.add_argument(
        "--duration", type=float, default=0.0, help="seconds to run (0 = until stopped)"
    )
    parser.add_argument(
        "--max-events", type=int, default=0, help="stop after this many records (0 = unlimited)"
    )
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument("--late-ratio", type=float, default=0.0)
    parser.add_argument("--max-lateness", type=float, default=120.0)
    parser.add_argument("--duplicate-ratio", type=float, default=0.0)
    parser.add_argument("--malformed-ratio", type=float, default=0.0)
    parser.add_argument("--anomaly-ratio", type=float, default=0.0)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--run-id", default=None, help="tag stored in every event")
    parser.add_argument("--name", default="producer")
    parser.add_argument("--stats-interval", type=float, default=5.0)
    parser.add_argument(
        "--summary-file", default=None, help="write the final summary JSON to this path"
    )
    args = parser.parse_args(argv)
    scenarios = [s.strip() for s in args.scenarios.split(",") if s.strip()]
    if not scenarios or set(scenarios) - set(SCENARIOS):
        parser.error(f"--scenarios must be a subset of {SCENARIOS}")
    if args.workers < 1:
        parser.error("--workers must be >= 1")
    args.scenario_list = scenarios
    return args


def _stats_path(name: str, worker: int) -> Path:
    return get_settings().lakehouse.metrics_root / "producers" / f"{name}-w{worker}.json"


def run_worker(args: argparse.Namespace, worker: int, stop: Any) -> dict[str, Any]:
    """Produce events until stopped; returns a summary of what was sent."""
    configure_logging(f"producer-{args.name}-w{worker}")
    settings = get_settings()
    rate = args.rate / args.workers
    max_events = (
        args.max_events // args.workers + (1 if worker < args.max_events % args.workers else 0)
        if args.max_events
        else 0
    )
    seed = None if args.seed is None else args.seed * 1000 + worker
    generator = MixedWorkloadGenerator(
        args.scenario_list,
        GeneratorConfig(
            late_ratio=args.late_ratio,
            max_lateness_s=args.max_lateness,
            duplicate_ratio=args.duplicate_ratio,
            malformed_ratio=args.malformed_ratio,
            anomaly_ratio=args.anomaly_ratio,
            run_id=args.run_id,
            seed=seed,
        ),
    )
    producer = EventProducer(settings.kafka, client_id=f"{args.name}-w{worker}")
    limiter = RateLimiter(rate)
    counts = {"valid": 0, "duplicate": 0, "malformed": 0, "late": 0, "anomalies": 0}
    per_scenario = dict.fromkeys(args.scenario_list, 0)
    started = time.monotonic()
    started_at = datetime.now(UTC).isoformat()
    next_stats = started + args.stats_interval
    window_start, window_count = started, 0
    current_rate = 0.0
    sent = 0

    def publish_stats(status: str) -> None:
        payload = {
            "name": args.name,
            "worker": worker,
            "pid": os.getpid(),
            "status": status,
            "scenarios": args.scenario_list,
            "target_rate": rate,
            "current_rate": current_rate,
            "sent": sent,
            **counts,
            "per_scenario": per_scenario,
            **producer.stats.as_dict(),
            "started_at": started_at,
            "updated_at": datetime.now(UTC).isoformat(),
            "run_id": args.run_id,
        }
        # OSError: metrics volume not mounted (e.g. running on a laptop host)
        with contextlib.suppress(OSError):
            write_json_atomic(_stats_path(args.name, worker), payload)

    logger.info("producer started", extra={"rate": rate, "scenarios": args.scenario_list})
    try:
        while not stop.is_set():
            now_mono = time.monotonic()
            if args.duration and now_mono - started >= args.duration:
                break
            batch = limiter.acquire(max_batch=500)
            if max_events:
                batch = min(batch, max_events - sent)
                if batch <= 0:
                    break
            for _ in range(batch):
                scenario, record = generator.next()
                producer.send(settings.kafka.topic_for(scenario), record.value, record.key)
                counts[record.kind] += 1
                per_scenario[scenario] += 1
                counts["late"] += record.is_late and record.kind == "valid"
                counts["anomalies"] += record.is_anomaly and record.kind == "valid"
            sent += batch
            window_count += batch
            producer.poll(0)
            if now_mono >= next_stats:
                current_rate = window_count / max(now_mono - window_start, 1e-6)
                window_start, window_count = now_mono, 0
                next_stats = now_mono + args.stats_interval
                publish_stats("running")
    finally:
        remaining = producer.flush(60)
        elapsed = time.monotonic() - started
        current_rate = 0.0
        publish_stats("stopped")
    summary = {
        "worker": worker,
        "sent": sent,
        **counts,
        "per_scenario": per_scenario,
        "elapsed_s": round(elapsed, 3),
        "achieved_rate": round(sent / max(elapsed, 1e-6), 1),
        "undelivered_after_flush": remaining,
        **producer.stats.as_dict(),
    }
    logger.info("producer finished", extra=summary)
    return summary


def _worker_entry(args: argparse.Namespace, worker: int, stop: Any, results: Any) -> None:
    signal.signal(signal.SIGINT, signal.SIG_IGN)  # the parent coordinates shutdown
    results.put(run_worker(args, worker, stop))


def merge_summaries(summaries: list[dict[str, Any]]) -> dict[str, Any]:
    total: dict[str, Any] = {"workers": len(summaries), "per_scenario": {}}
    for summary in summaries:
        for key, value in summary.items():
            if key == "per_scenario":
                for scenario, count in value.items():
                    total["per_scenario"][scenario] = total["per_scenario"].get(scenario, 0) + count
            elif isinstance(value, int | float) and key not in {
                "worker",
                "elapsed_s",
                "achieved_rate",
            }:
                total[key] = total.get(key, 0) + value
    total["elapsed_s"] = max((s["elapsed_s"] for s in summaries), default=0.0)
    total["achieved_rate"] = round(total.get("sent", 0) / max(total["elapsed_s"], 1e-6), 1)
    return total


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    configure_logging(f"producer-{args.name}")
    ctx = mp.get_context("spawn")
    stop = ctx.Event()

    def _shutdown(signum: int, _frame: Any) -> None:
        logger.info("shutdown signal received; flushing", extra={"signal": signum})
        stop.set()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    if args.workers == 1:
        summaries = [run_worker(args, 0, stop)]
    else:
        results = ctx.Queue()
        procs = [
            ctx.Process(target=_worker_entry, args=(args, i, stop, results), daemon=False)
            for i in range(args.workers)
        ]
        for proc in procs:
            proc.start()
        summaries = [results.get() for _ in procs]
        for proc in procs:
            proc.join()

    summary = merge_summaries(summaries)
    summary["run_id"] = args.run_id
    print(json.dumps({"producer_summary": summary}), flush=True)
    if args.summary_file:
        write_json_atomic(args.summary_file, summary)
    return 1 if summary.get("failed") or summary.get("undelivered_after_flush") else 0


if __name__ == "__main__":
    sys.exit(main())

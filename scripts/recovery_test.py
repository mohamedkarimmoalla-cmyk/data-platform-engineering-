"""Fault-injection test: crash the streaming pipeline under load, then verify the data.

Run inside the ``benchmark`` Compose service (it mounts the Docker socket)::

    docker compose --profile bench run --rm benchmark python -m scripts.recovery_test

Scenario (all faults are hard kills, i.e. SIGKILL - no graceful shutdown):

1. start a producer with a unique ``run_id`` and duplicate + malformed injection;
2. ``t+kill_ingest_at``: SIGKILL the ingest driver (``stream-ingest``) - in-flight
   micro-batches die between Kafka read, Delta write and checkpoint commit - and start it
   again (restart policy / operator);
3. ``t+kill_worker_at``: SIGKILL the Spark worker (all executors and their in-memory
   state store / shuffle data are lost) and start it again;
4. wait until the producer finished and Bronze and Silver consumed everything;
5. verify with ``scripts.verify_run``: no duplicate and no missing event in Silver, every
   Kafka record exactly once in Bronze.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import docker
from config.logging_setup import configure_logging
from config.settings import get_settings
from monitoring.kafka_monitor import compute_lag, log_end_offsets, processed_offsets_from_progress
from monitoring.metrics_store import read_json
from scripts.verify_run import verify

PROJECT = "reti"


def container(client: Any, service: str) -> Any:
    found = client.containers.list(
        all=True,
        filters={
            "label": [
                f"com.docker.compose.project={PROJECT}",
                f"com.docker.compose.service={service}",
            ]
        },
    )
    if not found:
        raise RuntimeError(f"service {service} not found")
    return found[0]


def hard_kill_and_restart(client: Any, service: str, log: Any) -> None:
    target = container(client, service)
    log.info("SIGKILL", extra={"service": service})
    target.kill(signal="SIGKILL")
    time.sleep(3)
    target.reload()
    if target.status != "running":
        target.start()
    log.info("restarted", extra={"service": service})


def lags() -> dict[str, int | None]:
    settings = get_settings()
    ends = log_end_offsets(settings.kafka.bootstrap_servers, settings.kafka.topics, timeout=5)
    result: dict[str, int | None] = {}
    for name in ("bronze_ingest", "silver_events"):
        snapshot = read_json(settings.lakehouse.metrics_root / "queries" / f"{name}.latest.json")
        processed = processed_offsets_from_progress((snapshot or {}).get("last_progress"))
        result[name] = compute_lag(ends, processed)["total"] if processed else None
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="crash/recovery verification")
    parser.add_argument("--rate", type=float, default=2000)
    parser.add_argument("--duration", type=float, default=120)
    parser.add_argument("--kill-ingest-at", type=float, default=35)
    parser.add_argument("--kill-worker-at", type=float, default=75)
    parser.add_argument("--drain-timeout", type=float, default=600)
    parser.add_argument("--exclusive-topics", action="store_true")
    parser.add_argument("--output", type=Path, default=Path("benchmarks/results/recovery"))
    args = parser.parse_args(argv)
    log = configure_logging("recovery-test")
    client = docker.from_env(timeout=30)
    run_id = f"recovery-{int(time.time())}"
    args.output.mkdir(parents=True, exist_ok=True)
    summary_file = args.output / "producer_summary.json"

    producer = subprocess.Popen(
        [
            sys.executable, "-m", "producers.run",
            "--rate", str(args.rate), "--duration", str(args.duration), "--workers", "1",
            "--duplicate-ratio", "0.02", "--malformed-ratio", "0.01", "--late-ratio", "0.02",
            "--run-id", run_id, "--name", run_id, "--summary-file", str(summary_file),
        ]
    )  # fmt: skip
    started = time.time()
    timeline: list[dict[str, Any]] = [{"t": 0.0, "event": "producer started", "run_id": run_id}]
    faults = sorted([(args.kill_ingest_at, "stream-ingest"), (args.kill_worker_at, "spark-worker")])
    for at, service in faults:
        time.sleep(max(0.0, started + at - time.time()))
        hard_kill_and_restart(client, service, log)
        timeline.append({"t": round(time.time() - started, 1), "event": f"SIGKILL {service}"})
    producer.wait()
    timeline.append({"t": round(time.time() - started, 1), "event": "producer finished"})

    deadline = time.time() + args.drain_timeout
    drained = False
    while time.time() < deadline:
        current = lags()
        if current["bronze_ingest"] == 0 and current["silver_events"] == 0:
            drained = True
            break
        time.sleep(5)
    timeline.append({"t": round(time.time() - started, 1), "event": f"drained={drained}"})
    time.sleep(5)

    summary = json.loads(summary_file.read_text())
    result = verify(run_id, summary, args.exclusive_topics)
    result["timeline"] = timeline
    result["drained"] = drained
    result["passed"] = result["passed"] and drained
    (args.output / "result.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())

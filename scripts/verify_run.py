"""Verify delivery guarantees for one producer run (used by the recovery tests).

Checks, read directly from the Delta tables (delta-rs) and Kafka:

* **Bronze completeness and uniqueness**: every Kafka record of the run's topics is in
  Bronze exactly once - ``count == distinct(topic, partition, offset) == Kafka records``
  (only meaningful on topics that contain nothing but this run's traffic, e.g. after a
  fresh start, which is how the recovery test runs; otherwise reported, not asserted).
* **Silver exactly-once per event**: for the run's ``run_id`` every valid event is in
  Silver exactly once - ``count == distinct(event_id) == valid events produced`` (the
  producer's duplicates were removed by de-duplication, malformed records quarantined).
* **Quarantine**: malformed records of the run that carry a parseable run id.

Usage::

    python -m scripts.verify_run --run-id <id> --summary-file <producer_summary.json>
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

import pyarrow.compute as pc
import pyarrow.dataset as ds
from deltalake import DeltaTable

from config.settings import get_settings
from monitoring.kafka_monitor import log_end_offsets


def _dataset(path: str) -> ds.Dataset:
    return DeltaTable(path).to_pyarrow_dataset()


def silver_counts(silver_path: str, run_id: str) -> dict[str, int]:
    table = _dataset(silver_path).to_table(
        columns=["event_id"], filter=ds.field("run_id") == run_id
    )
    rows = table.num_rows
    distinct = len(pc.unique(table["event_id"])) if rows else 0
    return {"rows": rows, "distinct_event_ids": distinct, "duplicates": rows - distinct}


def bronze_counts(bronze_path: str) -> dict[str, int]:
    table = _dataset(bronze_path).to_table(columns=["topic", "partition", "offset"])
    keys = pc.binary_join_element_wise(
        table["topic"],
        pc.cast(table["partition"], "string"),
        pc.cast(table["offset"], "string"),
        ":",
    )
    distinct = len(pc.unique(keys)) if table.num_rows else 0
    return {"rows": table.num_rows, "distinct_offsets": distinct}


def quarantine_count(quarantine_path: str) -> int:
    return _dataset(quarantine_path).count_rows()


def verify(run_id: str, summary: dict[str, Any], exclusive_topics: bool) -> dict[str, Any]:
    settings = get_settings()
    lake = settings.lakehouse
    ends = log_end_offsets(settings.kafka.bootstrap_servers, settings.kafka.topics, timeout=10)
    kafka_records = sum(sum(p.values()) for p in ends.values())
    silver = silver_counts(lake.silver_events, run_id)
    bronze = bronze_counts(lake.bronze_events)
    valid = int(summary.get("valid", 0))
    checks = {
        "silver_no_duplicates": silver["duplicates"] == 0,
        "silver_complete": silver["distinct_event_ids"] == valid,
        "bronze_no_duplicates": bronze["rows"] == bronze["distinct_offsets"],
    }
    if exclusive_topics:
        checks["bronze_complete"] = bronze["rows"] == kafka_records
    return {
        "run_id": run_id,
        "producer": {
            k: summary.get(k)
            for k in ("sent", "delivered", "failed", "valid", "duplicate", "malformed")
        },
        "kafka_records": kafka_records,
        "bronze": bronze,
        "silver": silver,
        "quarantine_rows_total": quarantine_count(lake.silver_quarantine),
        "checks": checks,
        "passed": all(checks.values()),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--summary-file", required=True, type=Path)
    parser.add_argument(
        "--exclusive-topics",
        action="store_true",
        help="topics contain only this run's records: also assert Bronze == Kafka",
    )
    args = parser.parse_args(argv)
    summary = json.loads(args.summary_file.read_text())
    result = verify(args.run_id, summary, args.exclusive_topics)
    print(json.dumps(result, indent=2))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())

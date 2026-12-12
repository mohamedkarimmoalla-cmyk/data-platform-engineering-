"""Container health check for streaming drivers.

A query is healthy when its listener snapshot reports ``active``/``idle``/``started`` and
was refreshed recently. Exit code 0 = healthy, 1 = unhealthy (Docker HEALTHCHECK).
"""

from __future__ import annotations

import argparse
import sys
import time

from config.settings import get_settings
from monitoring.metrics_store import read_json

HEALTHY_STATES = {"active", "idle", "started"}


def query_health(name: str, max_age_seconds: float, now: float | None = None) -> tuple[bool, str]:
    settings = get_settings()
    snapshot = read_json(settings.lakehouse.metrics_root / "queries" / f"{name}.latest.json")
    if snapshot is None:
        return False, "no status recorded yet"
    status = snapshot.get("status")
    if status not in HEALTHY_STATES:
        return False, f"status={status}"
    age = (now or time.time()) - float(snapshot.get("updated_at_epoch", 0))
    # Idle queries emit no progress; their snapshot is refreshed only on state changes.
    if status == "active" and age > max_age_seconds:
        return False, f"no progress for {age:.0f}s"
    return True, f"status={status} age={age:.0f}s"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--queries", required=True, help="comma separated query names")
    parser.add_argument(
        "--max-age", type=float, default=float(get_settings().monitoring.stale_progress_seconds)
    )
    args = parser.parse_args(argv)
    healthy = True
    for name in [q.strip() for q in args.queries.split(",") if q.strip()]:
        ok, detail = query_health(name, args.max_age)
        print(f"{name}: {'OK' if ok else 'FAIL'} ({detail})")
        healthy &= ok
    return 0 if healthy else 1


if __name__ == "__main__":
    sys.exit(main())

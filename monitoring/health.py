"""Pipeline health evaluation (pure functions, unit-tested)."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Literal

Status = Literal["ok", "warning", "critical", "idle", "unknown"]


@dataclass(frozen=True)
class HealthCheck:
    component: str
    status: Status
    detail: str


def evaluate_query(  # noqa: PLR0911 - one return per health state
    name: str, snapshot: dict[str, Any] | None, stale_after_s: float, now: float | None = None
) -> HealthCheck:
    now = now or time.time()
    if not snapshot:
        return HealthCheck(name, "unknown", "no status recorded")
    status = snapshot.get("status")
    if status == "failed":
        return HealthCheck(name, "critical", (snapshot.get("exception") or "failed")[:200])
    if status == "terminated":
        return HealthCheck(name, "critical", "query stopped")
    if status == "idle":
        return HealthCheck(name, "idle", "no new input")
    age = now - float(snapshot.get("updated_at_epoch", 0))
    if age > stale_after_s:
        return HealthCheck(name, "critical", f"no progress for {age:.0f}s")
    progress = snapshot.get("last_progress") or {}
    duration = (progress.get("duration_ms") or {}).get("triggerExecution")
    if duration and duration > 30_000:
        return HealthCheck(name, "warning", f"slow micro-batch ({duration / 1000:.1f}s)")
    return HealthCheck(
        name,
        "ok",
        f"batch {progress.get('batch_id', '-')}, "
        f"{progress.get('processed_rows_per_second', 0):.0f} rows/s",
    )


def evaluate_lag(total_lag: int | None, warning_threshold: int) -> HealthCheck:
    if total_lag is None:
        return HealthCheck("kafka_consumer_lag", "unknown", "lag unavailable")
    if total_lag > warning_threshold * 4:
        return HealthCheck("kafka_consumer_lag", "critical", f"{total_lag:,} events behind")
    if total_lag > warning_threshold:
        return HealthCheck("kafka_consumer_lag", "warning", f"{total_lag:,} events behind")
    return HealthCheck("kafka_consumer_lag", "ok", f"{total_lag:,} events behind")


def overall_status(checks: list[HealthCheck]) -> Status:
    statuses = {c.status for c in checks}
    for level in ("critical", "warning"):
        if level in statuses:
            return level  # type: ignore[return-value]
    if statuses and statuses <= {"idle", "unknown"}:
        return "idle"
    return "ok"

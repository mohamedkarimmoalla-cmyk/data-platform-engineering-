"""Streaming query listener persisting progress metrics for monitoring.

For every query it writes:

* ``/data/metrics/queries/<name>.latest.json`` - latest status snapshot (atomic)
* ``/data/metrics/queries/<name>.jsonl``       - progress history (append-only)
"""

from __future__ import annotations

import json
import logging
import time
from pathlib import Path
from typing import Any

from pyspark.sql.streaming import StreamingQueryListener

from monitoring.metrics_store import append_jsonl, read_json, write_json_atomic

logger = logging.getLogger(__name__)


def summarize_progress(progress: dict[str, Any]) -> dict[str, Any]:
    """Keep the fields the dashboard and benchmarks need from a StreamingQueryProgress."""
    sources = []
    for source in progress.get("sources", []):
        sources.append(
            {
                "description": source.get("description"),
                "start_offset": source.get("startOffset"),
                "end_offset": source.get("endOffset"),
                "latest_offset": source.get("latestOffset"),
                "num_input_rows": source.get("numInputRows"),
                "input_rows_per_second": source.get("inputRowsPerSecond"),
                "processed_rows_per_second": source.get("processedRowsPerSecond"),
                "metrics": source.get("metrics", {}),
            }
        )
    state = progress.get("stateOperators", [])
    return {
        "name": progress.get("name"),
        "id": progress.get("id"),
        "run_id": progress.get("runId"),
        "batch_id": progress.get("batchId"),
        "timestamp": progress.get("timestamp"),
        "num_input_rows": progress.get("numInputRows", 0),
        "input_rows_per_second": progress.get("inputRowsPerSecond", 0.0),
        "processed_rows_per_second": progress.get("processedRowsPerSecond", 0.0),
        "batch_duration_ms": progress.get("batchDuration"),
        "duration_ms": progress.get("durationMs", {}),
        "event_time": progress.get("eventTime", {}),
        "state_rows_total": sum(op.get("numRowsTotal", 0) for op in state),
        "state_rows_dropped_by_watermark": sum(
            op.get("numRowsDroppedByWatermark", 0) for op in state
        ),
        "state_memory_bytes": sum(op.get("memoryUsedBytes", 0) for op in state),
        "sources": sources,
        "sink": (progress.get("sink") or {}).get("description"),
    }


class ProgressFileListener(StreamingQueryListener):
    def __init__(self, metrics_root: str | Path) -> None:
        super().__init__()
        self.directory = Path(metrics_root) / "queries"
        self.directory.mkdir(parents=True, exist_ok=True)
        self._names: dict[str, str] = {}

    def _name(self, query_id: str, name: str | None = None) -> str:
        if name:
            self._names[query_id] = name
        return self._names.get(query_id, query_id)

    def _update_latest(self, name: str, **fields: Any) -> None:
        path = self.directory / f"{name}.latest.json"
        current = read_json(path) or {}
        current.update(fields)
        current["updated_at_epoch"] = time.time()
        write_json_atomic(path, current)

    def onQueryStarted(self, event: Any) -> None:  # noqa: N802 - Spark API
        name = self._name(str(event.id), event.name)
        try:
            self._update_latest(
                name,
                status="started",
                query_id=str(event.id),
                run_id=str(event.runId),
                started_at_epoch=time.time(),
            )
        except Exception:
            logger.exception("listener failed on start")

    def onQueryProgress(self, event: Any) -> None:  # noqa: N802
        try:
            progress = json.loads(event.progress.json)
            summary = summarize_progress(progress)
            name = self._name(summary["id"], summary["name"])
            summary["recorded_at_epoch"] = time.time()
            append_jsonl(self.directory / f"{name}.jsonl", [summary])
            self._update_latest(
                name,
                status="active",
                last_progress=summary,
                last_progress_epoch=summary["recorded_at_epoch"],
            )
        except Exception:
            logger.exception("listener failed on progress")

    def onQueryIdle(self, event: Any) -> None:  # noqa: N802
        try:
            name = self._name(str(event.id))
            self._update_latest(name, status="idle", last_idle_epoch=time.time())
        except Exception:
            logger.exception("listener failed on idle")

    def onQueryTerminated(self, event: Any) -> None:  # noqa: N802
        try:
            name = self._name(str(event.id))
            self._update_latest(
                name,
                status="failed" if event.exception else "terminated",
                exception=(event.exception or "")[:2000],
                terminated_at_epoch=time.time(),
            )
        except Exception:
            logger.exception("listener failed on termination")

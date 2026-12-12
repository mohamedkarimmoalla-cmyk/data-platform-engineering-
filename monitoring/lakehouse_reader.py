"""Lightweight read access to the Delta tables for the dashboard and benchmarks.

Uses ``deltalake`` (delta-rs) instead of Spark: no JVM, sub-second reads, and row
counts come straight from the Delta transaction log (file-level ``numRecords`` stats),
so "total events" never requires scanning data files.
"""

from __future__ import annotations

import logging
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd

logger = logging.getLogger(__name__)


def _delta_table(path: str) -> Any | None:
    from deltalake import DeltaTable
    from deltalake.exceptions import TableNotFoundError

    if not (Path(path) / "_delta_log").exists():
        return None
    try:
        return DeltaTable(path)
    except TableNotFoundError:
        return None


def table_row_count(path: str) -> int | None:
    """Total rows from the transaction log statistics (no data scan)."""
    table = _delta_table(path)
    if table is None:
        return None
    actions = table.get_add_actions(flatten=True).to_pandas()
    if actions.empty:
        return 0
    return int(actions["num_records"].fillna(0).sum())


def table_info(path: str) -> dict[str, Any] | None:
    table = _delta_table(path)
    if table is None:
        return None
    actions = table.get_add_actions(flatten=True).to_pandas()
    history = table.history(1)
    last = history[0] if history else {}
    return {
        "version": table.version(),
        "files": len(actions),
        "rows": int(actions["num_records"].fillna(0).sum()) if not actions.empty else 0,
        "size_bytes": int(actions["size_bytes"].sum()) if not actions.empty else 0,
        "partition_columns": table.metadata().partition_columns,
        "last_operation": last.get("operation"),
        "last_commit_ms": last.get("timestamp"),
    }


def _date_partitions(days: int, today: date | None = None) -> list[str]:
    today = today or datetime.now(UTC).date()
    return [(today - timedelta(days=offset)).isoformat() for offset in range(days)]


def read_recent(
    path: str,
    date_column: str,
    timestamp_column: str,
    since: datetime,
    columns: list[str] | None = None,
    extra_filters: list[tuple[str, str, Any]] | None = None,
) -> pd.DataFrame:
    """Read rows newer than ``since`` using partition pruning on ``date_column``."""
    table = _delta_table(path)
    if table is None:
        return pd.DataFrame(columns=columns or [])
    days = max(1, (datetime.now(UTC).date() - since.date()).days + 1)
    # Partition pruning: delta-rs only opens files of the selected date partitions.
    partitions = [(date_column, "in", _date_partitions(days))]
    try:
        frame = table.to_pandas(
            partitions=partitions, columns=columns, filters=extra_filters or None
        )
    except Exception as exc:  # empty / concurrently-compacted tables
        logger.warning("delta read failed", extra={"path": path, "error": str(exc)[:200]})
        return pd.DataFrame(columns=columns or [])
    if frame.empty:
        return frame
    stamps = pd.to_datetime(frame[timestamp_column], utc=True)
    return frame[stamps >= pd.Timestamp(since)].reset_index(drop=True)


def read_table(path: str, columns: list[str] | None = None) -> pd.DataFrame:
    table = _delta_table(path)
    if table is None:
        return pd.DataFrame(columns=columns or [])
    return table.to_pandas(columns=columns)

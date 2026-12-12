"""Small file-based metrics store shared by producers, streaming jobs and the dashboard.

Metrics are written to the shared ``/data/metrics`` volume:

* ``write_json_atomic``  - latest-state snapshots (write to temp file + atomic rename)
* ``append_jsonl``       - append-only event logs (query progress, batch commits)
* ``read_jsonl_tail``    - efficient read of the last N lines of a JSONL log
"""

from __future__ import annotations

import json
import os
import tempfile
from collections.abc import Iterable
from pathlib import Path
from typing import Any

MAX_JSONL_BYTES = 64 * 1024 * 1024


def write_json_atomic(path: str | Path, payload: dict[str, Any]) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, default=str)
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


def read_json(path: str | Path) -> dict[str, Any] | None:
    try:
        with open(path, encoding="utf-8") as handle:
            return json.load(handle)
    except (FileNotFoundError, json.JSONDecodeError):
        return None


def append_jsonl(path: str | Path, records: Iterable[dict[str, Any]]) -> None:
    """Append records; rotate the file to ``<name>.1`` once it exceeds MAX_JSONL_BYTES."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        if path.stat().st_size > MAX_JSONL_BYTES:
            os.replace(path, path.with_suffix(path.suffix + ".1"))
    except FileNotFoundError:
        pass
    lines = "".join(json.dumps(r, default=str) + "\n" for r in records)
    with open(path, "a", encoding="utf-8") as handle:
        handle.write(lines)


def read_jsonl_tail(path: str | Path, max_lines: int = 1000) -> list[dict[str, Any]]:
    """Return up to ``max_lines`` most recent parseable records of a JSONL file."""
    path = Path(path)
    if not path.exists():
        return []
    block = 64 * 1024
    with open(path, "rb") as handle:
        handle.seek(0, os.SEEK_END)
        size = handle.tell()
        data = b""
        position = size
        while position > 0 and data.count(b"\n") <= max_lines:
            step = min(block, position)
            position -= step
            handle.seek(position)
            data = handle.read(step) + data
    records = []
    for line in data.splitlines()[-max_lines:]:
        try:
            records.append(json.loads(line))
        except json.JSONDecodeError:
            continue  # partial first line of the window, or a torn write
    return records


def read_jsonl_all(path: str | Path) -> list[dict[str, Any]]:
    """Read every record of a JSONL file plus its rotated predecessor (if any)."""
    path = Path(path)
    records: list[dict[str, Any]] = []
    for candidate in (path.with_suffix(path.suffix + ".1"), path):
        if not candidate.exists():
            continue
        with open(candidate, encoding="utf-8") as handle:
            for line in handle:
                try:
                    records.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
    return records

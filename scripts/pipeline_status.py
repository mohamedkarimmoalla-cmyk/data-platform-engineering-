"""Print a compact status of every streaming query (from listener snapshots).

Usage: docker compose exec stream-ingest python -m scripts.pipeline_status
"""

from __future__ import annotations

import sys
import time

from config.settings import get_settings
from monitoring.metrics_store import read_json


def main() -> int:
    directory = get_settings().lakehouse.metrics_root / "queries"
    files = sorted(directory.glob("*.latest.json"))
    if not files:
        print("no query status recorded yet")
        return 1
    print(
        f"{'query':32} {'status':8} {'batch':>6} {'rows':>8} {'rows/s':>9} "
        f"{'trigger_ms':>10} {'dropped_wm':>10} {'age_s':>6}"
    )
    now = time.time()
    for path in files:
        snapshot = read_json(path) or {}
        progress = snapshot.get("last_progress") or {}
        print(
            f"{path.name.removesuffix('.latest.json'):32} {snapshot.get('status', '?'):8} "
            f"{progress.get('batch_id', '-')!s:>6} {progress.get('num_input_rows', 0):>8} "
            f"{round(progress.get('processed_rows_per_second') or 0):>9} "
            f"{(progress.get('duration_ms') or {}).get('triggerExecution', '-')!s:>10} "
            f"{progress.get('state_rows_dropped_by_watermark', 0):>10} "
            f"{now - float(snapshot.get('updated_at_epoch', now)):>6.0f}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())

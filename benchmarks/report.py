"""Markdown rendering of benchmark results (and a summary table across runs)."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any


def _ms(value: float | None) -> str:
    return "n/a" if value is None else f"{value / 1000:.2f} s"


def render_markdown(r: dict[str, Any]) -> str:
    lat = r["latency_ms"]["steady_state"]
    whole = r["latency_ms"]["whole_run"]
    pipe, prod, lag = r["pipeline"], r["producer"], r["consumer_lag_events"]
    targets = r["targets"]
    lines = [
        f"# Benchmark `{r['run_id']}`",
        "",
        f"Run at {r['timestamp_utc']}. All values are measured by `benchmarks/run_benchmark.py`.",
        "",
        "## Result vs targets",
        "",
        "| Metric | Target | Measured | Met |",
        "|---|---|---|---|",
        f"| Sustained throughput (Silver commits) | {targets['throughput_target_eps']:,.0f} ev/s "
        f"| {pipe['steady_state_throughput_eps']:,.0f} ev/s "
        f"| {'yes' if targets['throughput_met'] else 'no'} |",
        f"| P95 end-to-end latency | {_ms(targets['p95_target_ms'])} | {_ms(lat['p95_ms'])} "
        f"| {'yes' if targets['p95_met'] else 'no'} |",
        "",
        "## Latency (producer timestamp → committed in Silver Delta table)",
        "",
        "| Window | Events | P50 | P95 | P99 | Max |",
        "|---|---|---|---|---|---|",
        f"| Steady state | {lat['count']:,} | {_ms(lat['p50_ms'])} | {_ms(lat['p95_ms'])} "
        f"| {_ms(lat['p99_ms'])} | {_ms(lat['max_ms'])} |",
        f"| Whole run (incl. warm-up & drain) | {whole['count']:,} | {_ms(whole['p50_ms'])} "
        f"| {_ms(whole['p95_ms'])} | {_ms(whole['p99_ms'])} | {_ms(whole['max_ms'])} |",
        "",
        "## Throughput, lag and errors",
        "",
        f"- Producer: {prod['sent']:,} events sent, {prod['delivered']:,} acknowledged, "
        f"{prod['failed']} failed (error rate {prod['error_rate']}), "
        f"achieved {prod['achieved_rate_eps']:,} ev/s",
        f"- Silver: {pipe['steady_state_rows']:,} rows in {pipe['steady_state_window_s']} s "
        f"steady state over {pipe['steady_state_batches']} micro-batches "
        f"(avg {pipe['batch_duration_s_avg']} s, max {pipe['batch_duration_s_max']} s per batch)",
        f"- Drained after load: {pipe['drained']} "
        f"({pipe['drain_seconds_after_load']} s after the producer stopped)",
        f"- Consumer lag (Silver): max {lag['steady_state_max']}, avg {lag['steady_state_avg']} "
        f"events; Bronze max {lag['bronze_steady_state_max']}",
        "",
        "## Workload & configuration",
        "",
        "```json",
        json.dumps(
            {"workload": r["workload"], "configuration": r["configuration"], "host": r["host"]},
            indent=2,
        ),
        "```",
        "",
        "## Resources (steady state)",
        "",
    ]
    resources = r["resources"]
    if isinstance(resources, dict):
        lines += ["| Service | CPU avg | CPU max | Mem avg | Mem max |", "|---|---|---|---|---|"]
        for service, v in resources.items():
            lines.append(
                f"| {service} | {v['cpu_avg_pct']}% | {v['cpu_max_pct']}% "
                f"| {v['mem_avg_mb']} MB | {v['mem_max_mb']} MB |"
            )
    else:
        lines.append(str(resources))
    return "\n".join(lines) + "\n"


def summary_table(results_dir: Path) -> str:
    rows = [
        "| Run | Target rate | Sustained ev/s | P50 | P95 | P99 | Max lag | Errors |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for path in sorted(results_dir.glob("*/result.json")):
        r = json.loads(path.read_text())
        if "latency_ms" not in r:  # e.g. recovery-test results share the directory
            continue
        lat = r["latency_ms"]["steady_state"]
        rows.append(
            f"| {r['run_id']} | {r['workload']['target_rate_eps']:,.0f} "
            f"| {r['pipeline']['steady_state_throughput_eps']:,.0f} | {_ms(lat['p50_ms'])} "
            f"| {_ms(lat['p95_ms'])} | {_ms(lat['p99_ms'])} "
            f"| {r['consumer_lag_events']['steady_state_max']} | {r['producer']['failed']} |"
        )
    return "\n".join(rows) + "\n"


if __name__ == "__main__":
    print(
        summary_table(
            Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent / "results"
        )
    )

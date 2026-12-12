"""Real-Time Event Intelligence - monitoring & alerting dashboard (Streamlit).

All indicators are read from the running platform (see monitoring/dashboard_data.py).
When a source is unavailable or the pipeline is idle, the UI says so explicitly instead
of showing placeholder numbers.
"""

from __future__ import annotations

import time

import pandas as pd
import plotly.express as px
import streamlit as st

from config.settings import SCENARIOS, get_settings
from monitoring import dashboard_data as data
from monitoring.health import HealthCheck, evaluate_lag, evaluate_query, overall_status

# Validated categorical palette (fixed order, one hue per scenario - never cycled).
SCENARIO_COLORS = dict(zip(SCENARIOS, ["#257de0", "#f47230", "#00b894", "#f2a600"], strict=True))
# Reserved status colors; always shown together with a text label.
STATUS_COLORS = {
    "ok": "#0aac23",
    "idle": "#9c9c9c",
    "unknown": "#9c9c9c",
    "warning": "#fbb315",
    "critical": "#dc3c3d",
}
SEVERITY_COLORS = {"low": "#9c9c9c", "medium": "#fbb315", "high": "#f18a59", "critical": "#dc3c3d"}
STATUS_ICONS = {"ok": "✅", "idle": "⏸️", "unknown": "❔", "warning": "⚠️", "critical": "🛑"}

settings = get_settings()
st.set_page_config(page_title="Real-Time Event Intelligence", page_icon="📡", layout="wide")


def _fmt_int(value: float | None) -> str:
    return "—" if value is None else f"{value:,.0f}"


def _fmt_ms(value: float | None) -> str:
    if value is None:
        return "—"
    return f"{value / 1000:.2f} s" if value >= 1000 else f"{value:.0f} ms"


def _style(fig, height: int = 300):
    fig.update_layout(
        height=height,
        margin={"l": 10, "r": 10, "t": 30, "b": 10},
        legend={"orientation": "h", "y": -0.2},
        hovermode="x unified",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    fig.update_xaxes(showgrid=False)
    fig.update_yaxes(gridcolor="rgba(128,128,128,0.15)", rangemode="tozero")
    fig.update_traces(line={"width": 2}, selector={"type": "scatter"})
    return fig


@st.cache_data(ttl=10, show_spinner=False)
def _cached_tables() -> dict:
    return data.table_totals(settings)


@st.cache_data(ttl=10, show_spinner=False)
def _cached_gold(spec: str, minutes: int) -> pd.DataFrame:
    return data.gold_windows(settings, spec, minutes)


@st.cache_data(ttl=5, show_spinner=False)
def _cached_anomalies(minutes: int) -> pd.DataFrame:
    return data.recent_anomalies(settings, minutes)


refresh = st.sidebar.slider(
    "Auto-refresh (seconds)", 2, 60, settings.monitoring.dashboard_refresh_seconds
)
history_minutes = st.sidebar.select_slider("History window (minutes)", [5, 15, 30, 60, 180], 15)
st.sidebar.caption(
    "All values are live reads from Kafka, Spark listener metrics and the "
    "Delta Lake tables. Nothing is simulated in the dashboard."
)


@st.fragment(run_every=refresh)
def render() -> None:
    now = time.time()
    snapshots = data.query_snapshots(settings)
    checks: list[HealthCheck] = [
        evaluate_query(name, snap, settings.monitoring.stale_progress_seconds, now)
        for name, snap in sorted(snapshots.items())
    ]
    lag = data.kafka_lag(settings, snapshots)
    silver_lag = (lag or {}).get("silver_events", {}).get("total") if lag else None
    checks.append(evaluate_lag(silver_lag, settings.monitoring.lag_warning_events))
    cluster = data.spark_cluster(settings)
    producers = data.producer_stats(settings)
    overall = overall_status(checks)

    head_l, head_r = st.columns([4, 1])
    head_l.title("📡 Real-Time Event Intelligence")
    head_l.caption(
        "Kafka → Spark Structured Streaming → Delta Lake (Bronze/Silver/Gold) → "
        "anomaly detection"
    )
    head_r.markdown(
        f"<div style='text-align:right;padding-top:1.6rem;font-size:1.2rem'>"
        f"{STATUS_ICONS[overall]} <b style='color:{STATUS_COLORS[overall]}'>"
        f"Pipeline {overall.upper()}</b></div>",
        unsafe_allow_html=True,
    )

    bronze = snapshots.get("bronze_ingest") or {}
    silver = snapshots.get("silver_events") or {}
    bronze_fresh = (
        bronze.get("status") == "active"
        and now - bronze.get("last_progress_epoch", 0) < settings.monitoring.stale_progress_seconds
    )
    silver_fresh = (
        silver.get("status") == "active"
        and now - silver.get("last_progress_epoch", 0) < settings.monitoring.stale_progress_seconds
    )
    if not snapshots:
        st.warning(
            "No streaming query has reported status yet. Start the pipeline with "
            "`docker compose up -d` and wait for the ingest driver to come up."
        )
    elif not bronze_fresh:
        st.info(
            "⏸️ Ingestion is **idle**: no micro-batch progress in the last "
            f"{settings.monitoring.stale_progress_seconds}s (no new events in Kafka, or the "
            "driver is down). Rates below show '—' instead of stale numbers."
        )

    tables = _cached_tables()
    commits_5m = data.silver_commits(settings, minutes=5)
    latency = data.latency_summary(commits_5m, settings.monitoring.latency_bucket_ms)
    anomalies = _cached_anomalies(60)

    k = st.columns(7)
    in_rate = (bronze.get("last_progress") or {}).get("input_rows_per_second")
    proc_rate = (silver.get("last_progress") or {}).get("processed_rows_per_second")
    k[0].metric(
        "Incoming events/s",
        _fmt_int(in_rate) if bronze_fresh else "—",
        help="Bronze query input rate (latest micro-batch)",
    )
    k[1].metric(
        "Processed events/s",
        _fmt_int(proc_rate) if silver_fresh else "—",
        help="Silver query processing rate (latest micro-batch)",
    )
    k[2].metric("Total ingested (Bronze)", _fmt_int((tables.get("bronze") or {}).get("rows")))
    k[3].metric("Total processed (Silver)", _fmt_int((tables.get("silver") or {}).get("rows")))
    k[4].metric("Quarantined", _fmt_int((tables.get("quarantine") or {}).get("rows")))
    k[5].metric("Anomalies (1h)", _fmt_int(len(anomalies)) if anomalies is not None else "—")
    k[6].metric(
        "Consumer lag (Silver)",
        _fmt_int(silver_lag),
        help="Kafka log-end offsets minus offsets committed by the Silver query",
    )

    st.subheader("End-to-end latency (producer → queryable in Silver Delta table)")
    lat_cols = st.columns(4)
    lat_cols[0].metric("P50 (last 5 min)", _fmt_ms(latency["p50_ms"]))
    lat_cols[1].metric("P95 (last 5 min)", _fmt_ms(latency["p95_ms"]))
    lat_cols[2].metric("P99 (last 5 min)", _fmt_ms(latency["p99_ms"]))
    lat_cols[3].metric("Events measured", _fmt_int(latency["count"]))

    left, right = st.columns(2)
    timeline = data.latency_timeline(
        data.silver_commits(settings, history_minutes), settings.monitoring.latency_bucket_ms
    )
    with left:
        if timeline.empty:
            st.caption("No Silver commits in the selected window - latency unavailable.")
        else:
            long = timeline.melt("time", ["p50", "p95", "p99"], "percentile", "latency_ms")
            fig = px.line(
                long,
                x="time",
                y="latency_ms",
                color="percentile",
                color_discrete_sequence=["#257de0", "#f47230", "#00b894"],
                title="Latency percentiles per 10 s (ms)",
            )
            st.plotly_chart(_style(fig), use_container_width=True)
    with right:
        history = data.query_history(settings, "bronze_ingest", history_minutes)
        if history.empty:
            st.caption("No ingestion progress recorded in the selected window.")
        else:
            long = history.melt(
                "time",
                ["input_rows_per_second", "processed_rows_per_second"],
                "rate",
                "events_per_second",
            )
            long["rate"] = long["rate"].map(
                {"input_rows_per_second": "input", "processed_rows_per_second": "processed"}
            )
            fig = px.line(
                long,
                x="time",
                y="events_per_second",
                color="rate",
                color_discrete_sequence=["#257de0", "#f47230"],
                title="Ingestion throughput (events/s)",
            )
            st.plotly_chart(_style(fig), use_container_width=True)

    st.subheader("Event analytics (Gold layer, event-time windows)")
    left, right = st.columns(2)
    gold_10s = _cached_gold("tumbling_10s", history_minutes)
    with left:
        if gold_10s.empty:
            st.caption(
                "No finalised 10-second windows yet (windows are emitted once the "
                f"watermark of {settings.streaming.gold_watermark} passes their end)."
            )
        else:
            trend = gold_10s.groupby(["window_start", "scenario"], as_index=False)[
                "event_count"
            ].sum()
            fig = px.line(
                trend,
                x="window_start",
                y="event_count",
                color="scenario",
                color_discrete_map=SCENARIO_COLORS,
                title="Events per 10-second window by scenario",
            )
            st.plotly_chart(_style(fig), use_container_width=True)
    with right:
        gold_1m = _cached_gold("tumbling_1m", max(history_minutes, 60))
        if gold_1m.empty:
            st.caption("No finalised 1-minute windows yet.")
        else:
            dist = gold_1m.groupby(["scenario", "event_type"], as_index=False)["event_count"].sum()
            fig = px.bar(
                dist.sort_values("event_count"),
                x="event_count",
                y="event_type",
                color="scenario",
                orientation="h",
                color_discrete_map=SCENARIO_COLORS,
                title="Event distribution by category (1-minute windows)",
            )
            fig.update_traces(marker_line_width=2, marker_line_color="white")
            st.plotly_chart(_style(fig, 340), use_container_width=True)

    hourly = _cached_gold("tumbling_5m", 180)
    if not hourly.empty:
        trend = hourly.groupby(["window_start", "scenario"], as_index=False)["event_count"].sum()
        fig = px.area(
            trend,
            x="window_start",
            y="event_count",
            color="scenario",
            color_discrete_map=SCENARIO_COLORS,
            title="Historical trend - events per 5-minute window (last 3 h)",
        )
        st.plotly_chart(_style(fig, 260), use_container_width=True)

    st.subheader("Anomalies & alerts")
    left, right = st.columns([1, 2])
    with left:
        if anomalies.empty:
            st.caption("No anomalies detected in the last hour.")
        else:
            counts = anomalies.groupby(["severity", "detector"], as_index=False).size()
            fig = px.bar(
                counts,
                x="severity",
                y="size",
                color="detector",
                category_orders={"severity": ["medium", "high", "critical"]},
                color_discrete_sequence=["#257de0", "#f47230"],
                title="Anomalies (last hour) by severity",
                barmode="group",
            )
            st.plotly_chart(_style(fig), use_container_width=True)
    with right:
        if not anomalies.empty:
            alerts = anomalies[anomalies["severity_rank"] >= 3].head(25).copy()
            alerts["severity"] = alerts["severity"].map(
                lambda s: f"{STATUS_ICONS['critical' if s == 'critical' else 'warning']} {s}"
            )
            st.markdown("**Recent high/critical alerts**")
            st.dataframe(
                alerts[
                    [
                        "event_time",
                        "severity",
                        "detector",
                        "scenario",
                        "source_id",
                        "metric",
                        "value",
                        "z_score",
                        "message",
                    ]
                ],
                hide_index=True,
                use_container_width=True,
                height=300,
            )

    st.subheader("Pipeline health & services")
    left, right = st.columns(2)
    with left:
        service_rows = [
            {
                "component": "kafka",
                "status": "ok" if lag is not None else "critical",
                "detail": (f"{lag['log_end_total']:,} records in log" if lag else "unreachable"),
            },
            {
                "component": "spark_cluster",
                "status": "ok" if cluster and cluster.get("workers_alive") else "critical",
                "detail": (
                    f"{cluster['workers_alive']} worker(s), {cluster['cores_used']}/"
                    f"{cluster['cores']} cores, apps: {', '.join(cluster['active_apps'])}"
                    if cluster
                    else "master unreachable"
                ),
            },
        ]
        for producer in producers:
            service_rows.append(
                {
                    "component": f"producer:{producer['name']}-w{producer['worker']}",
                    "status": "ok" if producer["fresh"] else "idle",
                    "detail": f"{producer.get('current_rate', 0):,.0f} ev/s, sent "
                    f"{producer.get('sent', 0):,}, failed {producer.get('failed', 0)}",
                }
            )
        service_rows += [
            {"component": c.component, "status": c.status, "detail": c.detail} for c in checks
        ]
        frame = pd.DataFrame(service_rows)
        frame["status"] = frame["status"].map(lambda s: f"{STATUS_ICONS.get(s, '')} {s}")
        st.dataframe(frame, hide_index=True, use_container_width=True)
    with right:
        rows = []
        for name, info in tables.items():
            if info:
                rows.append(
                    {
                        "table": name,
                        "rows": info["rows"],
                        "files": info["files"],
                        "version": info["version"],
                        "size_mb": round(info["size_bytes"] / 1e6, 1),
                        "last_operation": info["last_operation"],
                    }
                )
        if rows:
            st.dataframe(pd.DataFrame(rows), hide_index=True, use_container_width=True)
        else:
            st.caption("Delta tables not created yet.")
    st.caption(
        f"Refreshed {time.strftime('%H:%M:%S', time.gmtime(now))} UTC · " f"every {refresh}s"
    )


render()

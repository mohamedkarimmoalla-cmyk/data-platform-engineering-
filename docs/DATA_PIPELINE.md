# Data pipeline

Field-level description of every stage, from a generated event to the Gold tables.

## 1. Event contract (schema version 1)

Every producer emits the same JSON envelope, keyed by `source_id`, so all events of a source
land in the same partition and keep their order:

```json
{
  "schema_version": 1,
  "event_id": "6f1c1e9a-1f0b-4b7a-9d55-2f5b8a3c1e42",
  "scenario": "iot",
  "event_type": "temperature_reading",
  "source_id": "sensor-0042",
  "event_ts": "2026-12-13T10:15:02.118Z",
  "produced_ts": "2026-12-13T10:15:02.120Z",
  "metric": "temperature_c",
  "value": 21.4375,
  "unit": "celsius",
  "attributes": {"region": "emea", "site": "plant-3", "firmware": "2.5.0"},
  "run_id": "bench-8700eps"
}
```

| Field | Notes |
|---|---|
| `event_id` | UUID; the de-duplication key |
| `scenario` | `iot`, `app`, `finance`, `infra`; also selects the topic `events.<scenario>` |
| `event_ts` | Event time. ISO-8601 UTC, or epoch milliseconds (legacy IoT firmware) |
| `produced_ts` | Producer send time, used for end-to-end latency |
| `metric` / `value` / `unit` | One measurement per event; legacy IoT sensors report Fahrenheit |
| `attributes` | Free-form string map (`region`, device, merchant, endpoint, ...) |
| `run_id` | Optional tag used by benchmarks and recovery tests |

### Scenarios

| Scenario | Topic | Sources | Metrics |
|---|---|---|---|
| IoT sensors | `events.iot` | 200 sensors, 10% legacy (Fahrenheit, epoch-millis timestamps) | `temperature_c`, `humidity_pct`, `pressure_hpa` |
| Application activity | `events.app` | 40 services | `response_time_ms`, `auth_duration_ms`, `render_time_ms` (log-normal) |
| Financial transactions | `events.finance` | 300 merchants | `amount_usd` (heavy-tailed) |
| Infrastructure metrics | `events.infra` | 100 hosts | `cpu_pct`, `memory_pct`, `disk_latency_ms`, `network_mbps` |

The simulated *source population* (ids and per-source behaviour) comes from a fixed seed,
so every run and every producer process simulates the same sources. Only the readings vary.

### Injected data-quality problems (all configurable)

| Problem | Producer option | Handling |
|---|---|---|
| Late events (event time 5-120 s in the past) | `--late-ratio` | `is_late` flag in Silver; counted in Gold windows still open; dropped from Gold once the watermark passed their window |
| Duplicates (exact re-send of a recent event) | `--duplicate-ratio` | Removed by Silver de-duplication |
| Malformed records: truncated JSON, missing fields, `"N/A"` values, bad timestamps, unknown scenario | `--malformed-ratio` | Routed to Quarantine with the list of validation errors |
| Anomalies (spikes, drops, threshold violations), labelled `attributes.injected_anomaly="true"` | `--anomaly-ratio` | Detected by the anomaly detectors; the label is only used for evaluation |

## 2. Kafka

* Four topics, `events.{iot,app,finance,infra}`, each with 6 partitions (`KAFKA_PARTITIONS`), replication factor 1 (single broker), 24 h retention.
* `message.timestamp.type=LogAppendTime`: the record timestamp is the broker's **ingestion time**.
* Producer settings (`producers/kafka_producer.py`):
  * `acks=all` with `enable.idempotence=true`, so broker-side retries cannot create duplicates;
  * `lz4` compression and `linger.ms=25` for batching;
  * bounded retries within `delivery.timeout.ms`;
  * back-pressure handling: on a full local queue the producer polls and retries, up to `max_block_seconds`, instead of dropping events.
* The rate limiter targets an exact events/s; catch-up after a stall is capped at 1 s, so stalls do not turn into bursts.
* `producers.run --workers N` spawns N processes, each a separate client with its own rate share. Graceful shutdown on SIGTERM/SIGINT flushes outstanding deliveries.

## 3. Bronze (raw archive)

`RawBatchWriter`, run every 15 s:

1. Kafka columns are decoded: key, value (as a string), topic, partition, offset, and the Kafka timestamp (ingestion time).
2. **Bronze** append: `kafka_key, raw_value, topic, partition, offset, kafka_timestamp, ingested_at, ingest_date`. The table is `delta.appendOnly`, so updates and deletes are rejected.
3. The same cached batch is parsed and validated. Invalid records are appended to **Quarantine**: `raw_value, validation_errors[], topic, partition, offset, kafka_timestamp, quarantined_at, quarantine_date`.

Both appends use `txnAppId=<stable id>-bronze|-quarantine` and `txnVersion=batch_id`.

## 4. Silver (clean events)

The `silver_events` query, trigger 1 s:

| Step | Implementation |
|---|---|
| Parse | `from_json` with an enforced schema, `PERMISSIVE` mode and a `_corrupt_record` column. Parsed through `inline(array(...))`, so each record is parsed **once**. `select("payload.*")` would let the optimizer re-run `from_json` for every field: 28 parses per record, which was measured as the dominant executor cost. |
| Validate | Each record gets `validation_errors` (empty means valid): `malformed_json`, `unsupported_schema_version`, `missing_event_id`, `missing_scenario`, `unknown_scenario`, `missing_event_type`, `missing_source_id`, `missing_event_ts`, `invalid_event_ts`, `future_event_ts` (more than 5 min after ingestion), `missing_value`, `non_finite_value`. |
| Normalise | Lowercase and trim identifiers; Fahrenheit to Celsius; `region` from attributes; parse event time (ISO or epoch millis); `produced_time`, `ingestion_time`; `ingestion_lag_ms`; `is_late` (event time more than 10 s before ingestion). |
| De-duplicate | `withWatermark("ingestion_time", "2 minutes").dropDuplicatesWithinWatermark(["event_id"])`. The state is keyed by `event_id`, and keys expire after 2 minutes of ingestion time. |
| Write | `SilverBatchWriter`: adds `batch_id`/`processing_time` from the batch context, appends with `txnAppId`/`txnVersion`, and records the batch's latency histogram. |

Silver is partitioned by `event_date, scenario`.

### Latency measurement (no estimation)

For every Silver micro-batch the writer:

1. caches the batch and commits it to Delta;
2. records `commit_ms`, the wall-clock time at which the commit returned and the data became queryable;
3. in a background thread, computes `count(*)` per 10 ms bucket of `produced_time` from the cache;
4. converts each bucket to the latency of its **upper bound** (`commit_ms − bucket_start`).

The histogram is never below the true latency, and at most one bucket (10 ms) above it. It
is appended to `metrics/silver_commits.jsonl`. The dashboard and the benchmark merge these
histograms to compute P50/P95/P99 over any time range.

## 5. Gold (analytics)

### Window aggregates

One streaming query over the Silver Delta stream computes, per
`(window, scenario, event_type, metric)`:
`event_count, source_count (approx. distinct), late_event_count, value_sum, value_avg, value_min, value_max, value_stddev, value_p95 (approx.)`.

| Spec | Window | Slide |
|---|---|---|
| `tumbling_10s` | 10 s | 10 s |
| `tumbling_1m` | 1 min | 1 min |
| `tumbling_5m` | 5 min | 5 min |
| `sliding_5m_every_1m` | 5 min | 1 min |

The window specs are configured with `STREAMING_TUMBLING_WINDOWS` and `STREAMING_SLIDING_WINDOWS`.

**Watermark and output mode.** The watermark is `max(event_time) − 30 s`. The query runs in
append mode, so a window is written once the watermark passes the window end and is never
updated. Events for an already-finalised window are dropped from Gold; they remain in Silver
with `is_late = 1`. This behaviour is covered by a real streaming test
(`tests/integration/test_spark_windows.py`).

### Anomalies

See the [README section on anomaly detection](../README.md#16-anomaly-detection-algorithms).
The anomaly outputs are:

* `gold/anomalies`: one row per (event, detector), with severity, z-score, baseline, threshold, a human-readable message and the evaluation label. `anomaly_id = sha2(event_id|detector|metric)`.
* `gold/source_baselines`: rolling `count, mean, m2` per `(scenario, source_id, metric)`, rewritten every anomaly batch.
* `gold/anomaly_summary`: anomalies per minute by scenario, detector and severity.

## 6. Schema enforcement and evolution

* Every table is created up front with an explicit schema. Writes with extra or mismatched columns fail, because `spark.databricks.delta.schema.autoMerge.enabled=false`.
* Parsing enforces the payload schema. Values of the wrong type become `NULL` and are reported by validation, so they cannot corrupt typed columns.
* `schema_version` is validated. A new payload version is added to `SUPPORTED_SCHEMA_VERSIONS` together with a migration in normalisation. Unsupported versions are quarantined, never dropped silently.
* Additive table evolution is explicit, for example `ALTER TABLE delta.`/data/delta/silver/events` ADD COLUMNS (...)` followed by the code change. The schema-enforcement behaviour is covered by `tests/integration/test_delta_storage.py`.

## 7. Example queries

```python
# Inside any platform container: docker compose run --rm tools python
from deltalake import DeltaTable
silver = DeltaTable("/data/delta/silver/events").to_pandas(
    columns=["scenario", "metric", "value", "event_time"],
    partitions=[("event_date", "=", "2026-12-13")],
)
silver.groupby(["scenario", "metric"])["value"].describe()

gold = DeltaTable("/data/delta/gold/window_aggregates").to_pandas()
gold[gold.window_spec == "tumbling_1m"].sort_values("window_start").tail()
```

```sql
-- Spark SQL (spark-sql or a notebook with the Delta extensions)
SELECT window_start, scenario, metric, event_count, value_avg, value_p95
FROM delta.`/data/delta/gold/window_aggregates`
WHERE window_spec = 'tumbling_1m' AND window_date = current_date()
ORDER BY window_start DESC;

-- Time travel
SELECT count(*) FROM delta.`/data/delta/silver/events` VERSION AS OF 100;
```

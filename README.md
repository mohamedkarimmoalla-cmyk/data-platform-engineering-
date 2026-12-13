# Real-Time Event Intelligence Platform

Real-Time Big Data Streaming Platform built with Apache Kafka, Spark Structured Streaming,
Delta Lake, Python, and Docker.

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.8-231F20?logo=apachekafka&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Spark%20Structured%20Streaming-3.5-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.2-00ADD4)
![Docker](https://img.shields.io/badge/Docker%20Compose-2496ED?logo=docker&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-1.40-FF4B4B?logo=streamlit&logoColor=white)
![pytest](https://img.shields.io/badge/tested%20with-pytest-0A9EDC?logo=pytest&logoColor=white)
![Ruff](https://img.shields.io/badge/lint-ruff-D7FF64)

The platform ingests four realistic event streams (IoT sensors, application activity,
financial transactions and infrastructure metrics) through Kafka. It processes them with
Spark Structured Streaming in event time, stores them in a Bronze/Silver/Gold Delta
lakehouse with idempotent, replay-safe writes, detects anomalies with rolling statistical
baselines, and monitors everything in a live dashboard. Delivery guarantees are verified
by killing the pipeline under load. Performance figures come from a reproducible
benchmark: none are estimated.

### At a glance

| | Measured on one laptop (12 logical CPUs shared by every service) |
|---|---|
| Ingest throughput | **8,071 ev/s** sustained into Silver, driven at 8,692 ev/s, 0 delivery errors |
| End-to-end latency | **P95 7.47 s** at 5,000 ev/s (producer send → queryable in Delta) |
| Full platform (analytics + anomalies) | stable at **2,000 ev/s**, P95 13.0 s |
| Crash recovery | driver and worker **SIGKILL** under load: 240,001 Kafka records → 240,001 Bronze rows, 0 duplicate and 0 missing Silver events |
| Tests | 128 tests (85 unit, 42 Spark/Kafka/Delta integration, 1 fault-injection), Ruff clean |

Targets of 8,700 ev/s and P95 3.8 s were **not** fully reached on this hardware; see
[section 26](#26-benchmark-results-measured).

| Language / format | Used for |
|---|---|
| **Python** | producers, PySpark streaming jobs, anomaly detection, dashboard, benchmarks, tests |
| **Java** | process-free Hadoop local filesystem for Spark (`docker/localfs`) |
| **Dockerfile / YAML** | multi-stage image, Docker Compose deployment |
| **SQL** (Spark SQL) | batch context, Delta maintenance |

---

## Contents

1. [Project introduction](#1-project-introduction)
2. [Business problem](#2-business-problem)
3. [Technical objectives](#3-technical-objectives)
4. [Technology stack](#4-technology-stack)
5. [Architecture diagram](#5-architecture-diagram)
6. [Components](#6-components)
7. [Data flow](#7-data-flow)
8. [Event schemas](#8-event-schemas)
9. [Kafka configuration](#9-kafka-configuration)
10. [Producer implementation](#10-producer-implementation)
11. [Spark Structured Streaming architecture](#11-spark-structured-streaming-architecture)
12. [Event-time processing](#12-event-time-processing)
13. [Windowing and watermarks](#13-windowing-and-watermarks)
14. [Bronze / Silver / Gold architecture](#14-bronze--silver--gold-architecture)
15. [Delta Lake implementation](#15-delta-lake-implementation)
16. [Anomaly detection algorithms](#16-anomaly-detection-algorithms)
17. [Fault tolerance](#17-fault-tolerance)
18. [Recovery guarantees](#18-recovery-guarantees)
19. [Monitoring architecture](#19-monitoring-architecture)
20. [Dashboard features](#20-dashboard-features)
21. [Docker deployment](#21-docker-deployment)
22. [Local installation](#22-local-installation)
23. [Environment variables](#23-environment-variables)
24. [Testing](#24-testing)
25. [Load testing](#25-load-testing)
26. [Benchmark results (measured)](#26-benchmark-results-measured)
27. [Troubleshooting](#27-troubleshooting)
28. [Known limitations](#28-known-limitations)
29. [Future improvements](#29-future-improvements)
30. [Repository structure](#30-repository-structure)

Further documentation: [Architecture](docs/ARCHITECTURE.md) ·
[Data pipeline](docs/DATA_PIPELINE.md) · [Fault tolerance](docs/FAULT_TOLERANCE.md) ·
[Deployment](docs/DEPLOYMENT.md) · [Benchmarking](docs/BENCHMARKING.md) ·
[Troubleshooting](docs/TROUBLESHOOTING.md)

---

## 1. Project introduction

This repository is a complete, runnable streaming data platform. One `docker compose up`
starts:

* a Kafka cluster;
* a Spark cluster;
* two Spark Structured Streaming applications;
* a demo event producer;
* a monitoring dashboard.

Every layer is tested: unit tests, Spark/Delta/Kafka integration tests, and a
fault-injection test that SIGKILLs the driver and the Spark worker while data flows, then
checks the result to the last record.

## 2. Business problem

Operational teams receive continuous event streams from many systems: devices, customer-
facing applications, payment flows and servers. They need to:

* see what is happening **now**: rates, distributions, latencies;
* be alerted when a source behaves **abnormally** compared with its own history;
* keep a **trustworthy history**: no lost events, no double counting, even when components crash or events arrive late, duplicated or malformed;
* be able to **replay and audit**: what exactly was received, and why a record was rejected.

The platform addresses these with one pipeline:

* a raw immutable archive (Bronze);
* a cleaned, de-duplicated event store (Silver);
* event-time aggregates and anomaly alerts (Gold);
* a dashboard over all of them.

## 3. Technical objectives

| Objective | How it is met |
|---|---|
| Real-time ingestion of heterogeneous streams | 4 Kafka topics, keyed by source; Spark Kafka source |
| Correct results under disorder | Event-time windows with watermarks; late-event flagging |
| Data quality | Schema enforcement, 12 validation rules, quarantine with reasons, de-duplication |
| Effectively exactly-once storage | Checkpoint WAL + idempotent Delta transactions (`txnAppId`/`txnVersion`) |
| Anomaly detection | Threshold rules + rolling per-source z-score baselines with severities |
| Observability | Per-query progress, exact latency histograms, Kafka lag, health checks, dashboard |
| Measured performance | Benchmark harness with steady-state windows, hardware specs and resource usage |
| Verified recovery | Automated SIGKILL fault injection with record-level verification |
| Reproducibility | Pinned versions, one image, health-checked startup ordering |

Target figures (8,700 events/s sustained, P95 end-to-end latency 3.8 s) were treated as
goals to **validate**, not as numbers to report. The measured results, including where the
targets were **not** met on the reference laptop, are in
[section 26](#26-benchmark-results-measured).

## 4. Technology stack

| Layer | Technology |
|---|---|
| Messaging | Apache Kafka 3.8.1 (KRaft, no ZooKeeper) |
| Stream processing | Apache Spark 3.5.3 Structured Streaming (PySpark), standalone cluster |
| Storage | Delta Lake 3.2.1 (delta-spark); delta-rs 0.22 for lightweight readers |
| Producers | Python 3.11, confluent-kafka 2.6 (librdkafka) |
| Dashboard | Streamlit 1.40, Plotly 5.24, pandas |
| Configuration | pydantic-settings (typed, validated environment variables) |
| Packaging | Docker, Docker Compose (one image for all services) |
| Quality | pytest 8 (unit, integration, recovery), Ruff (lint and format) |
| JVM | OpenJDK 17 |

## 5. Architecture diagram

```mermaid
flowchart LR
    subgraph P[Producers]
        p1[IoT] & p2[App] & p3[Finance] & p4[Infra]
    end
    subgraph K[Kafka - KRaft]
        t[(events.iot / app / finance / infra<br/>6 partitions each, LogAppendTime)]
    end
    subgraph I[stream-ingest]
        b[bronze_ingest<br/>15 s]
        s[silver_events<br/>parse - validate - normalise - dedup<br/>1 s]
    end
    subgraph A[stream-analytics]
        g[gold_window_aggregates<br/>10 s, 1 m, 5 m tumbling + 5 m/1 m sliding]
        an[anomaly_detection<br/>threshold + z-score]
        su[gold_anomaly_summary]
    end
    subgraph L[Delta Lake]
        BR[(Bronze<br/>events_raw)]
        Q[(Silver<br/>quarantine)]
        SV[(Silver<br/>events)]
        GW[(Gold<br/>window_aggregates)]
        GA[(Gold<br/>anomalies)]
        GB[(Gold<br/>source_baselines)]
        GS[(Gold<br/>anomaly_summary)]
    end
    D[Streamlit dashboard]
    P --> t --> b & s
    b --> BR & Q
    s --> SV --> g & an
    g --> GW
    an --> GA --> su --> GS
    an <--> GB
    L --> D
    I & A -. progress / latency metrics .-> D
    t -. log-end offsets .-> D
```

The service-level diagram and design decisions are in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## 6. Components

| Path | Component |
|---|---|
| `producers/` | Scenario generators, Kafka producer wrapper (delivery accounting, back-pressure), topic provisioning, multi-process CLI |
| `streaming/schemas/` | Spark schemas of the payload and of every table |
| `streaming/transformations/` | Kafka decoding, single-pass JSON parsing, validation rules, normalisation, de-duplication |
| `streaming/windows/` | Event-time window aggregations (all specs in one query), anomaly summary |
| `streaming/anomaly_detection/` | Pure-Python reference (`core.py`) and Spark implementation of the detectors |
| `streaming/jobs/` | The two driver applications, `foreachBatch` writers, batch context, runtime (Spark session, lifecycle, listener) |
| `storage/` | Delta table definitions, creation, idempotency ids, OPTIMIZE/VACUUM |
| `monitoring/` | Progress listener, metric files, latency histograms, Kafka lag, health rules, dashboard data access |
| `dashboard/` | Streamlit application |
| `benchmarks/` | Load-test harness, resource sampler, report rendering, committed results |
| `scripts/` | Pipeline status, crash-recovery fault injection, run verification |
| `docker/` | Image definition, process-free Hadoop local filesystem (Java) |
| `config/` | Settings, anomaly rules, FAIR scheduler pools, logging |
| `tests/` | Unit, integration (Spark, Delta, Kafka) and recovery tests |

## 7. Data flow

```mermaid
sequenceDiagram
    autonumber
    participant Pr as Producer
    participant K as Kafka
    participant Br as bronze_ingest
    participant Si as silver_events
    participant Go as Gold queries
    participant Da as Dashboard
    Pr->>K: JSON event (key = source_id, acks=all, idempotent)
    K-->>K: append with LogAppendTime (ingestion time)
    Br->>K: read offsets (every 15 s)
    Br->>Br: write Bronze (raw) + Quarantine (invalid) - idempotent
    Si->>K: read offsets (every 1 s)
    Si->>Si: parse once, validate, normalise, dedup (event_id)
    Si->>Si: append Silver (txnVersion = batch_id), record latency histogram
    Go->>Si: read Silver as a Delta stream
    Go->>Go: windows with watermark, anomaly scoring, baseline update
    Da->>Da: read Delta tables, progress files, Kafka offsets (auto-refresh)
```

Step by step:

1. **Produce.** Producers send a JSON event per measurement to `events.<scenario>`, keyed by source.
2. **Archive.** Bronze keeps every record exactly as received, with its Kafka coordinates.
3. **Clean.** Silver keeps valid, normalised events once each. Rejected records go to Quarantine with their errors.
4. **Aggregate.** Gold computes windowed metrics per scenario, event type and metric in event time.
5. **Detect.** Every Silver event is scored. Anomalies are stored and summarised per minute.
6. **Observe.** The dashboard combines Delta tables, query progress and Kafka offsets.

## 8. Event schemas

All producers share one envelope (schema version 1):

```json
{
  "schema_version": 1,
  "event_id": "6f1c1e9a-1f0b-4b7a-9d55-2f5b8a3c1e42",
  "scenario": "finance",
  "event_type": "card_payment",
  "source_id": "merchant-0117",
  "event_ts": "2026-12-13T10:15:02.118Z",
  "produced_ts": "2026-12-13T10:15:02.120Z",
  "metric": "amount_usd",
  "value": 84.19,
  "unit": "usd",
  "attributes": {"region": "emea", "category": "grocery", "country": "FR"},
  "run_id": "bench-8700eps"
}
```

| Table | Key columns |
|---|---|
| `bronze/events_raw` | `kafka_key, raw_value, topic, partition, offset, kafka_timestamp, ingested_at, ingest_date` |
| `silver/events` | `event_id, schema_version, scenario, event_type, source_id, metric, value, unit, region, attributes, run_id, event_time, produced_time, ingestion_time, processing_time, ingestion_lag_ms, is_late, topic, partition, offset, batch_id, event_date` |
| `silver/events_quarantine` | `raw_value, validation_errors[], topic, partition, offset, kafka_timestamp, quarantined_at, quarantine_date` |
| `gold/window_aggregates` | `window_spec, window_start, window_end, window_seconds, slide_seconds, scenario, event_type, metric, event_count, source_count, late_event_count, value_sum/avg/min/max/stddev/p95, window_date` |
| `gold/anomalies` | `anomaly_id, detector, severity, severity_rank, scenario, event_type, source_id, metric, value, event_id, event_time, detected_at, baseline_mean, baseline_std, baseline_count, z_score, threshold, message, region, run_id, injected_label, anomaly_date` |
| `gold/source_baselines` | `scenario, source_id, metric, count, mean, m2, updated_at` |
| `gold/anomaly_summary` | `window_start, window_end, scenario, detector, severity, anomaly_count, source_count, max_abs_z, window_date` |

Field-level details, scenarios and the injected data-quality problems are in
[docs/DATA_PIPELINE.md](docs/DATA_PIPELINE.md).

## 9. Kafka configuration

| Setting | Value | Reason |
|---|---|---|
| Mode | KRaft, single combined broker + controller | No ZooKeeper; minimal local footprint |
| Topics | `events.iot`, `events.app`, `events.finance`, `events.infra` | One topic per domain: independent retention and scaling |
| Partitions | 6 per topic (`KAFKA_PARTITIONS`) | 24-way read parallelism |
| `message.timestamp.type` | `LogAppendTime` | The record timestamp is the broker's ingestion time, independent of producer clocks |
| Retention | 24 h (`KAFKA_RETENTION_HOURS`) | Replay window after outages |
| Auto topic creation | disabled | Topics are provisioned explicitly by `kafka-init` (idempotent) |
| Listeners | `kafka:9092` (containers), `localhost:9094` (host) | |
| Producer | `acks=all`, idempotence, `lz4`, `linger.ms=25`, 256 KB batches | Durability without broker-side duplicates; efficient batching |

## 10. Producer implementation

`python -m producers.run` runs one or more producer processes:

* **Generators** (`producers/generators.py`) model realistic sources:
  * IoT: 200 sensors, 10% of them legacy firmware sending Fahrenheit and epoch-millisecond timestamps;
  * application: 40 services with log-normal latencies;
  * finance: 300 merchants with heavy-tailed amounts;
  * infrastructure: 100 hosts.

  Each source has a stable profile, from a fixed population seed. Readings vary with `--seed`.
* **Injection** of late events (5–120 s old), exact duplicates, five kinds of malformed records and labelled anomalies, each with its own ratio.
* **`EventProducer`** wraps confluent-kafka:
  * delivery callbacks count `delivered` and `failed`;
  * a full local queue triggers back-pressure: poll and retry for up to 30 s, never a silent drop;
  * a final flush reports undelivered records.
* **Rate control**: a token-style limiter targets exact events/s, catching up after a stall by at most one second.
* **Scaling**: `--workers N` spawns N processes, splitting the rate.
* **Graceful shutdown**: SIGINT/SIGTERM stop generation, flush, and print a JSON summary (`sent`, `delivered`, `failed`, per kind, per scenario, achieved rate).

```bash
docker compose run --rm tools python -m producers.run --rate 3000 --duration 300 --workers 2 \
    --late-ratio 0.05 --duplicate-ratio 0.02 --malformed-ratio 0.01 --anomaly-ratio 0.005
```

## 11. Spark Structured Streaming architecture

* **Standalone cluster.** One master and one worker (10 cores, 3 GB). Two applications get fixed core shares: ingest 6, analytics 4.
* **Ingest application**, two queries in FAIR scheduler pools:
  * `bronze_ingest` (15 s) writes raw records and quarantine;
  * `silver_events` (1 s), the latency-critical path, writes clean events.
* **Analytics application**: `gold_window_aggregates` (30 s), `anomaly_detection` (20 s), `gold_anomaly_summary` (30 s), plus OPTIMIZE/VACUUM maintenance.
* **Kafka source**: `startingOffsets=earliest`, `failOnDataLoss=true`, `maxOffsetsPerTrigger=200000`.
* **Lifecycle** (`StreamLifecycle`): SIGTERM stops the queries gracefully. If any query dies, the others stop and the process exits non-zero, so Compose restarts it and the queries resume from their checkpoints.
* **Listener**: a `StreamingQueryListener` writes every progress event (rates, durations, offsets, watermark, state metrics) to `metrics/queries/`.

Performance engineering that made this work on a laptop is listed in
[TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md#performance-pitfalls-found-and-fixed-kept-here-as-a-checklist).
It includes the single-pass JSON parse, codegen-stable batch values, the process-free Hadoop
filesystem and the single-query Gold job.

## 12. Event-time processing

Each Silver record carries four timestamps:

| Column | Meaning |
|---|---|
| `event_time` | When it happened (payload; ISO-8601 or epoch millis) |
| `produced_time` | When the producer sent it |
| `ingestion_time` | When Kafka appended it (LogAppendTime) |
| `processing_time` | When the Spark micro-batch processed it |

* **Aggregations use event time.** A reading taken at 10:00:05 counts in the 10:00:00 window even if it arrives at 10:00:40 (as long as the watermark allows).
* **De-duplication uses ingestion time.** Re-sends of the same event reach the broker within seconds. A 2-minute ingestion-time horizon bounds the state, and it never drops late events.
* **`ingestion_lag_ms`** (ingestion minus event time) and **`is_late`** (lag over 10 s) quantify disorder per event.
* **End-to-end latency** is the Silver commit time minus `produced_time`.

## 13. Windowing and watermarks

| Spec | Type | Duration | Slide |
|---|---|---|---|
| `tumbling_10s` | tumbling | 10 s | – |
| `tumbling_1m` | tumbling | 1 min | – |
| `tumbling_5m` | tumbling | 5 min | – |
| `sliding_5m_every_1m` | sliding | 5 min | 1 min |

* **Watermark:** `max(event_time) − 30 s` (`STREAMING_GOLD_WATERMARK`).
* **Output mode:** append. A window is written exactly once, when the watermark passes its end, and is never updated.
* **Late but within the watermark:** counted in the right window, and visible in `late_event_count`.
* **Later than the watermark:** dropped from Gold. The event stays in Silver with `is_late = 1`.

Example with the 10 s window and a 30 s watermark:

```
max event time seen   watermark   window [10:00:00, 10:00:10)
10:00:12              09:59:42    open: events for it are still accepted
10:00:45              10:00:15    closed and emitted; a 10:00:03 event arriving now is dropped from Gold
```

All specs run in **one** streaming query (a union of aggregations sharing one watermark).
A real streaming test checks the watermark semantics across four micro-batches.

## 14. Bronze / Silver / Gold architecture

| Layer | Table | Content | Write pattern |
|---|---|---|---|
| Bronze | `bronze/events_raw` | Every Kafka record unchanged + Kafka metadata | Append-only (table property), partitioned by `ingest_date` |
| Silver | `silver/events` | Valid, normalised, de-duplicated events | Idempotent append, partitioned by `event_date, scenario` |
| Silver | `silver/events_quarantine` | Invalid records + validation errors | Idempotent append, partitioned by `quarantine_date` |
| Gold | `gold/window_aggregates` | Event-time window metrics | Streaming append, partitioned by `window_date, window_spec` |
| Gold | `gold/anomalies` | Anomaly alerts | Idempotent append, partitioned by `anomaly_date` |
| Gold | `gold/source_baselines` | Rolling statistics per source | Idempotent overwrite per batch |
| Gold | `gold/anomaly_summary` | Anomalies per minute | Streaming append |

Bronze makes everything replayable: Silver and Gold can be rebuilt from it.
Quarantine makes data quality auditable.

## 15. Delta Lake implementation

* **ACID appends.** Every micro-batch is one atomic Delta commit. Readers never see partial batches.
* **Idempotency.** `foreachBatch` writes carry `txnAppId` (a stable id stored with the checkpoint) and `txnVersion=batch_id`, so Delta skips a replayed batch.
* **Schema enforcement.** Tables are created with explicit schemas, auto-merge is off, and mismatched writes fail. Evolution is explicit (see [DATA_PIPELINE.md](docs/DATA_PIPELINE.md#6-schema-enforcement-and-evolution)).
* **Partitioning** by date (plus scenario or window spec), for pruning in the dashboard and in queries.
* **Table properties.** `delta.appendOnly` on Bronze; 7-day log and file retention; checkpoint every 100 commits. Baselines keep files for 1 hour, because they are rewritten every batch.
* **Maintenance.** `OPTIMIZE` (compaction of small streaming files) and `VACUUM` every 15 min.
* **Time travel and history** are available on every table, and tested.
* **Session settings for streaming.** `snapshotPartitions=2` (small, frequently committed tables), checksum files off, `maxPlanStringLength` capped.

## 16. Anomaly detection algorithms

Two detector families score every Silver event, configured in `config/anomaly_rules.yaml`:

**1. Threshold rules.** Static physical or business limits per `(scenario, metric)`. For
example: IoT temperature outside −30…60 °C (critical), CPU over 95% (high), transaction
over $10,000 (high), response time over 5 s (high).

**2. Rolling z-score.** One baseline per `(scenario, source_id, metric)`:

* The baseline keeps a count, mean and sum of squares (M2), merged batch by batch with Chan's parallel algorithm.
* Older history is decayed by capping the effective count (`max_effective_count`, 500), so the baseline follows slow change.
* Score: `z = (value − mean) / max(std, min_std)`, computed only once the baseline has at least 30 observations.
* Severities: `|z| ≥ 3` is **medium**, `≥ 4.5` **high**, `≥ 6` **critical**. Thresholds are wider for heavy-tailed domains: finance 4/6/9, app latencies 3.5/5/8.
* Flagged points are **not** learned: a spike must not inflate the baseline it is judged against.
* **Exception: a level shift.** If at least half of a source's points in a batch deviate, the source has a new normal. Those points are learned, so the source does not stay "anomalous" forever.

Every anomaly row carries the value, baseline mean and std, z-score or limit, severity and a
readable message. The anomaly id is deterministic (`sha2(event_id|detector|metric)`).
Injected test anomalies carry a label used only for evaluation. On generated
infrastructure traffic with 2% injected anomalies, the detector reaches **recall > 0.9 with
a false-positive rate < 1%** (`tests/integration/test_spark_anomaly.py`).

## 17. Fault tolerance

| Failure | Handling |
|---|---|
| Driver crash | Compose restarts it; queries resume from checkpoints; in-flight batches re-run; idempotent writes skip what was committed |
| Query exception | The other queries stop; the process exits non-zero and restarts |
| Executor or worker loss | Spark reschedules tasks; state is reloaded from checkpoint files |
| Kafka unavailable | Producer retries within `delivery.timeout.ms` (failures are counted); the Spark source retries |
| Retention expired before consumption | `failOnDataLoss=true`: fail loudly, never silently skip |
| Bad data | Never fails the stream; quarantined with reasons |

## 18. Recovery guarantees

| Layer | Guarantee (effective, in the Delta tables) |
|---|---|
| Bronze | Each Kafka record exactly once |
| Silver | Each valid `event_id` exactly once (duplicates within the 2-minute ingestion horizon) |
| Quarantine | Each invalid record exactly once |
| Gold windows | Each window exactly once, emitted when final |
| Anomalies | Each (event, detector) exactly once |

**Verified by fault injection.** `scripts/recovery_test.py` ran 2,000 ev/s with
duplicates, malformed and late events. It SIGKILLed the ingest driver and then the Spark
worker mid-batch. After recovery:

* **Kafka:** 240,001 records.
* **Bronze:** 240,001 rows, 240,001 distinct offsets.
* **Silver:** 232,864 rows, exactly the producer's 232,864 valid events, with 0 duplicates after removing 4,806 injected ones.
* **Quarantine:** 2,331 rows, exactly the number of malformed records.

How Kafka offsets, Spark checkpoints and the Delta log cooperate, and which crash windows
each test covers, is explained in [docs/FAULT_TOLERANCE.md](docs/FAULT_TOLERANCE.md).

## 19. Monitoring architecture

```mermaid
flowchart LR
    L[StreamingQueryListener<br/>both drivers] -->|progress, status| Q[(metrics/queries/*.json)]
    W[SilverBatchWriter] -->|per-batch latency histogram| C[(metrics/silver_commits.jsonl)]
    PR[Producers] -->|delivery stats| PS[(metrics/producers/*.json)]
    K[Kafka] -->|log-end offsets| DD
    S[Spark master REST] --> DD
    DT[(Delta tables)] -->|delta-rs| DD
    Q & C & PS --> DD[dashboard_data.py]
    DD --> H[health rules] --> UI[Streamlit]
    DD --> UI
    Q --> HC[container health checks]
```

* **Latency** is exact per event, as 10 ms histogram buckets that never understate.
* **Kafka lag** is the log-end offsets minus the offsets of the last Silver progress, per topic and partition.
* **Health rules** classify each query (ok, idle, warning, critical) by status, progress age and lag. The same rules drive the container health checks.
* No metric is synthesised: a missing source is shown as unavailable.

## 20. Dashboard features

Open http://localhost:8501. The page refreshes every 5 s (`MONITORING_DASHBOARD_REFRESH_SECONDS`).

* **Header:** overall health status of the pipeline.
* **KPI row:**
  * incoming events/s (Bronze input rate);
  * processed events/s (Silver);
  * totals in Bronze, Silver and Quarantine;
  * anomalies in the last hour;
  * Kafka consumer lag of the Silver query.
* **End-to-end latency:** P50, P95 and P99 over the last 5 minutes, the number of events measured, and percentiles per 10 s over time.
* **Throughput:** ingestion events/s per micro-batch over time.
* **Event analytics (Gold):**
  * events per 10-second window by scenario;
  * event distribution by category (1-minute windows);
  * historical trend of events per 5-minute window over the last 3 hours.
* **Anomalies and alerts:** anomalies in the last hour by severity and detector, and a table of the latest high and critical alerts (event time, severity, detector, scenario, source, metric, value, z-score, message).
* **Pipeline health and services:**
  * Kafka reachability and records in the log;
  * Spark cluster workers;
  * producer freshness;
  * the per-query health checks;
  * Delta tables with row counts and versions.
* **Explicit states:** "No streaming query has reported status yet", "Ingestion is idle" (with rates shown as `—`), and per-panel "unavailable" or "no data" captions. A missing source is never displayed as zeros.

## 21. Docker deployment

| Service | Image | Purpose |
|---|---|---|
| `kafka` | `apache/kafka:3.8.1` | Broker + controller (KRaft) |
| `kafka-init` | platform | Topic provisioning (one-shot) |
| `spark-master`, `spark-worker` | platform | Spark standalone cluster |
| `stream-ingest`, `stream-analytics` | platform | Spark drivers |
| `producer` | platform | Demo traffic |
| `dashboard` | platform | Streamlit UI |
| `tests` / `benchmark` / `tools` | platform | On-demand profiles |

* **One platform image:** `python:3.11.11-slim-bookworm` + OpenJDK 17 + PySpark 3.5.3. The Kafka connector and Delta jars are baked in, so nothing is downloaded at runtime.
* **Health-checked startup order.**
* **Resource limits** on every service.
* **Named volumes** for Kafka and the lakehouse.

See [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md).

## 22. Local installation

Prerequisite: Docker with Compose v2, at least 8 CPUs and 8 GB RAM available to Docker.

```bash
git clone https://github.com/mohamedkarimmoalla-cmyk/data-platform-engineering-.git
cd data-platform-engineering-
cp .env.example .env          # optional
docker compose build
docker compose up -d
docker compose ps             # wait until all services are healthy (~2 minutes)
```

Then open the dashboard at http://localhost:8501 and the Spark UIs at http://localhost:8080 and
http://localhost:4040.

```bash
docker compose run --rm tools python -m scripts.pipeline_status   # query status
docker compose logs -f stream-ingest                              # driver logs
docker compose down          # stop (keeps data)    |    docker compose down -v  # wipe
```

Host-side development (unit tests, lint) needs Python 3.11+:

```bash
python -m venv .venv
.venv/bin/pip install -r requirements.txt -r requirements-dev.txt   # Windows: .venv\Scripts\pip
```

## 23. Environment variables

All variables are optional. Defaults are in `config/settings.py` and the deployment values
in `.env.example`. Invalid values fail at startup.

| Variable | Default (compose) | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Broker address (host: `localhost:9094`) |
| `KAFKA_PARTITIONS` | 6 | Partitions per topic |
| `KAFKA_REPLICATION_FACTOR` | 1 | Topic replication factor |
| `KAFKA_RETENTION_HOURS` | 24 | Topic retention |
| `KAFKA_ACKS` | `all` | Producer acks (`all` enables idempotence) |
| `KAFKA_LINGER_MS` | 25 | Producer batching delay |
| `KAFKA_COMPRESSION_TYPE` | `lz4` | Producer compression |
| `SPARK_WORKER_CORES` / `SPARK_WORKER_MEMORY` | 10 / `3g` | Worker capacity |
| `STREAMING_SPARK_MASTER` | `spark://spark-master:7077` | Or `local[N]` |
| `STREAMING_INGEST_CORES_MAX` / `STREAMING_ANALYTICS_CORES_MAX` | 6 / 4 | Cores per application |
| `STREAMING_INGEST_EXECUTOR_MEMORY` / `STREAMING_ANALYTICS_EXECUTOR_MEMORY` | `1536m` / `1g` | Executor memory |
| `STREAMING_DRIVER_MEMORY` | `1g` | Driver memory |
| `STREAMING_SHUFFLE_PARTITIONS` | 6 | Shuffle and state partitions |
| `STREAMING_STATE_STORE` | `hdfs` | `hdfs` or `rocksdb` |
| `STREAMING_PROCESS_FREE_LOCAL_FS` | `true` | Use the java.nio `file://` filesystem |
| `STREAMING_STARTING_OFFSETS` | `earliest` | Offsets for a new checkpoint |
| `STREAMING_FAIL_ON_DATA_LOSS` | `true` | Fail when Kafka data expired unread |
| `STREAMING_MAX_OFFSETS_PER_TRIGGER` | 200000 | Upper bound per micro-batch |
| `STREAMING_INGEST_TRIGGER` | `1 second` | Silver trigger |
| `STREAMING_BRONZE_TRIGGER` | `15 seconds` | Bronze and Quarantine trigger |
| `STREAMING_GOLD_TRIGGER` | `30 seconds` | Gold windows and anomaly summary |
| `STREAMING_ANOMALY_TRIGGER` | `20 seconds` | Anomaly detection |
| `STREAMING_DEDUP_WATERMARK` | `2 minutes` | De-dup horizon (ingestion time) |
| `STREAMING_GOLD_WATERMARK` | `30 seconds` | Window lateness tolerance (event time) |
| `STREAMING_LATE_EVENT_THRESHOLD` | `10 seconds` | `is_late` threshold |
| `STREAMING_MAX_FUTURE_SKEW` | `5 minutes` | Event time allowed ahead of ingestion |
| `STREAMING_TUMBLING_WINDOWS` | `10 seconds,1 minute,5 minutes` | Tumbling specs |
| `STREAMING_SLIDING_WINDOWS` | `5 minutes/1 minute` | Sliding specs (`duration/slide`) |
| `STREAMING_MAINTENANCE_INTERVAL_MINUTES` | 15 | OPTIMIZE/VACUUM interval (0 = off) |
| `LAKEHOUSE_ROOT` | `/data` | Lakehouse root |
| `PRODUCER_RATE` and `PRODUCER_*_RATIO` | 500, 0.02 / 0.01 / 0.002 / 0.002 | Demo producer |
| `MONITORING_STALE_PROGRESS_SECONDS` | 60 | Idle / stale threshold |
| `MONITORING_LAG_WARNING_EVENTS` | 50000 | Lag warning threshold |
| `MONITORING_DASHBOARD_REFRESH_SECONDS` | 5 | Dashboard refresh |
| `MONITORING_LATENCY_BUCKET_MS` | 10 | Latency histogram resolution |
| `ANOMALY_RULES_PATH` | `config/anomaly_rules.yaml` | Detector configuration |
| `LOG_LEVEL` | `INFO` | Python log level (JSON logs) |

## 24. Testing

| Suite | Count | Where it runs | What it covers |
|---|---|---|---|
| Unit (`tests/unit`) | 85 | Host or container | Settings validation, generators (envelope, injection ratios, malformed patterns, population stability), producer (back-pressure, delivery accounting, rate limiting), anomaly core maths, latency histograms, lag computation, health rules, metric files |
| Integration (`tests/integration`, markers `spark` / `kafka`) | 42 | Platform container | Parsing (single pass), validation rules, normalisation, de-duplication, tumbling and sliding windows, a real streaming watermark run, the single-query Gold job, Spark anomaly detector vs Python reference, level-shift learning, end-to-end detection quality, Delta schema enforcement, append-only, idempotent writers, time travel, OPTIMIZE/VACUUM, Kafka topic provisioning, producer delivery with keys, Spark Kafka source |
| Recovery (`tests/recovery`, marker `recovery`) | 1 | `benchmark` container + running stack | SIGKILL driver and worker under load; record-level verification |

```bash
# everything except the recovery test, inside the platform image
docker compose --profile test run --rm tests

# host: fast unit tests + lint
.venv/bin/pytest tests/unit
.venv/bin/ruff check . && .venv/bin/ruff format --check .

# recovery (stack running)
docker compose --profile bench run --rm benchmark pytest -m recovery tests/recovery
```

Spark tests use a real local Spark session with Delta and the production filesystem
configuration; nothing is mocked. The tests share the Kafka broker of the Compose project.

## 25. Load testing

```bash
docker compose stop producer        # only benchmark traffic
docker compose --profile bench run --rm benchmark \
    python -m benchmarks.run_benchmark --rate 8700 --duration 180 --warmup 60
```

The harness:

1. starts the producer processes at the requested rate;
2. samples Kafka lag every 2 s and container CPU and memory every 5 s;
3. waits for the pipeline to drain;
4. computes steady-state throughput (Silver rows committed after the warm-up) and the latency distribution from the per-event histograms;
5. writes `benchmarks/results/<label>/{result.json, REPORT.md, lag_samples.json}`, including the hardware and configuration.

Methodology and how to read the numbers: [docs/BENCHMARKING.md](docs/BENCHMARKING.md).

## 26. Benchmark results (measured)

All runs: 13 Dec 2026, AMD Ryzen 5 5600H laptop, Docker Desktop VM with 12 logical CPUs and
7.4 GB, 180 s load with a 60 s warm-up excluded from the steady state. Raw data for each run:
`benchmarks/results/<run>/`.

| Run | Driven at | Producer errors | **Sustained (Silver)** | P50 | **P95** | P99 | Max lag | Drained after load |
|---|---|---|---|---|---|---|---|---|
| `ingest-only-5000eps-final` | 4,999 ev/s | 0 | **4,942 ev/s** | 5.21 s | **7.47 s** | 8.05 s | 42,259 | 5.4 s |
| `ingest-only-8700eps-final` | 8,692 ev/s | 0 | **8,071 ev/s** | 8.70 s | **15.32 s** | 16.85 s | 152,882 | 12.4 s |
| `full-2000eps` (analytics on) | 2,000 ev/s | 0 | **2,008 ev/s** | 8.10 s | **13.04 s** | 14.80 s | 29,479 | 10.4 s |
| `full-5000eps` (analytics on) | 1,984 ev/s achieved | 108,579 (20%) | **407 ev/s** | 76.16 s | **84.73 s** | 85.52 s | n/a | no |

*Ingest-only* = Kafka → Bronze + Quarantine + Silver, with `stream-analytics` stopped.
*Full* = every query running, including Gold windows and anomaly detection.

**Against the targets (8,700 ev/s sustained, P95 ≤ 3.8 s):**

* **Throughput: not met, but close on the ingest path.** Driven at 8,692 ev/s with zero
  delivery errors, Silver committed 8,071 ev/s in steady state (93% of the target; the
  harness requires ≥ 98%). Lag grew during the window and the backlog cleared 12.4 s after
  the producer stopped.
* **Latency: not met.** The best steady-state P95 was 7.47 s (at 5,000 ev/s). Latency is
  bounded by the per-micro-batch cost: an event waits for the running batch, then for its
  own batch (average 3.1 s at 5,000 ev/s, 5.5 s at 8,700 ev/s).
* **Full platform on one laptop:** stable at 2,000 ev/s. At 5,000 ev/s the machine is
  overloaded. The Kafka broker missed its controller heartbeats, the producer's
  deliveries timed out (20% failed and were counted, never hidden), Spark's Kafka
  consumers timed out after 60 s, and the ingest driver restarted. It then resumed from
  its checkpoint without loss. This run is kept as the measured saturation point.

Bottleneck analysis and the optimisation history (P95 92 s → 7.5 s at 5,000 ev/s ingest-only)
are in [docs/BENCHMARKING.md](docs/BENCHMARKING.md).

## 27. Troubleshooting

Common situations, with full details in [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md):

| Symptom | First check |
|---|---|
| `stream-ingest` unhealthy after start | The first batch includes JVM warm-up; check `docker compose logs stream-ingest` |
| Query fails after a code change | Stateful query changed: reset the checkpoint (`docker compose down -v`) |
| Lag keeps growing | CPU saturation (`docker stats`); stop analytics to confirm; lower the rate |
| Docker engine hangs during tests | Memory: stop the streaming drivers before running the Spark test suite |
| Dashboard says "Ingestion is idle" | No new events or ingest is down; start the producer |
| `OffsetOutOfRange` / data loss | Kafka retention passed while stopped; see the doc |

## 28. Known limitations

* **Single machine, single broker, RF 1.** This is a reference deployment, not high availability. A broker disk failure loses unconsumed data.
* **Throughput and latency targets.** On the reference laptop, where Kafka, the producers and both Spark applications share 12 logical CPUs, neither target is met. The best results were 8,071 ev/s sustained (ingest-only, 93% of 8,700) and a P95 of 7.47 s (ingest-only at 5,000 ev/s). The full platform is stable at 2,000 ev/s. See [section 26](#26-benchmark-results-measured) for what was measured and the identified bottlenecks.
* **Micro-batch latency floor.** Each Silver micro-batch costs a few seconds of fixed work: Kafka offset lookups, the state-store commit, and Delta transaction and snapshot jobs. Sub-second end-to-end latency would need fewer per-batch Delta commits, or a different sink for the hot path.
* **De-duplication horizon.** Copies of an `event_id` more than 2 minutes apart (ingestion time) are both kept. The horizon is configurable at the cost of state size.
* **Approximate statistics.** `source_count` and `value_p95` in Gold are approximate (HyperLogLog++ and percentile sketch).
* **Late data beyond the watermark** is excluded from Gold windows. It is kept and flagged in Silver.
* **Security.** PLAINTEXT Kafka and no authentication on the UIs: intended for local use only.
* **Dashboard scale.** It reads Delta tables with delta-rs and partition pruning; very long history would need pre-aggregated serving tables.

## 29. Future improvements

* Multi-broker Kafka (RF 3, `min.insync.replicas=2`) and Spark on Kubernetes.
* Object storage for the lakehouse with a Delta log store for S3, ADLS or GCS.
* A schema registry (Avro or Protobuf) with compatibility checks instead of JSON.
* Fewer, larger Silver commits with a separate low-latency serving path (for example a key-value store fed by the same stream) to break the micro-batch latency floor.
* Prometheus metrics export and alert routing (Alertmanager, Slack) for critical anomalies.
* Seasonality-aware baselines (hour-of-week profiles) and multivariate detectors.
* A data-quality dashboard over the Quarantine table (error trends per source).
* CI pipeline running lint, unit tests and the containerised integration suite.

## 30. Repository structure

```
.
├── benchmarks/                 load-test harness and committed results
│   ├── run_benchmark.py        orchestrates load, sampling, drain, statistics, report
│   ├── resources.py            container CPU/memory sampling (Docker API)
│   ├── report.py               Markdown rendering + cross-run summary table
│   └── results/<label>/        result.json, REPORT.md, lag_samples.json, producer_summary.json
├── config/
│   ├── settings.py             typed settings (pydantic-settings)
│   ├── anomaly_rules.yaml      thresholds and z-score severities
│   ├── fairscheduler.xml       Spark FAIR pools
│   ├── log4j2.properties       JVM logging
│   └── logging_setup.py        JSON logging for Python services
├── dashboard/app.py            Streamlit dashboard
├── docker/
│   ├── Dockerfile              platform image (multi-stage)
│   └── localfs/                process-free Hadoop file:// filesystem (Java)
├── docs/                       architecture, pipeline, fault tolerance, deployment, benchmarking, troubleshooting
├── monitoring/                 listener, metric store, latency, Kafka lag, health, dashboard data access
├── producers/                  generators, Kafka producer, topics, CLI
├── scripts/                    pipeline_status, recovery_test, verify_run
├── storage/delta_tables.py     table definitions, creation, idempotency ids, maintenance
├── streaming/
│   ├── schemas/                Spark schemas
│   ├── transformations/        parsing, validation, normalisation, de-duplication
│   ├── windows/                event-time aggregations
│   ├── anomaly_detection/      detectors (Python reference + Spark)
│   └── jobs/                   ingest and analytics drivers, writers, runtime
├── tests/                      unit, integration, recovery
├── docker-compose.yml
├── pyproject.toml              Ruff + pytest configuration
├── requirements.txt            pinned runtime dependencies
└── requirements-dev.txt        pinned test/lint dependencies
```

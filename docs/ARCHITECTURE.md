# Architecture

This document describes how the platform is put together: services, data flow, the
medallion layout and the design decisions behind them. For the field-level pipeline see
[DATA_PIPELINE.md](DATA_PIPELINE.md); for guarantees see
[FAULT_TOLERANCE.md](FAULT_TOLERANCE.md).

## 1. System overview

```mermaid
flowchart LR
    subgraph Producers["Event producers (Python, confluent-kafka)"]
        P1[IoT sensors]
        P2[Application activity]
        P3[Financial transactions]
        P4[Infrastructure metrics]
    end

    subgraph Kafka["Apache Kafka 3.8 (KRaft)"]
        T1[(events.iot)]
        T2[(events.app)]
        T3[(events.finance)]
        T4[(events.infra)]
    end

    subgraph Ingest["stream-ingest (Spark driver)"]
        B[bronze_ingest<br/>foreachBatch, 15 s]
        S[silver_events<br/>parse - validate - normalise - dedup<br/>foreachBatch, 1 s]
    end

    subgraph Analytics["stream-analytics (Spark driver)"]
        G[gold_window_aggregates<br/>4 window specs, 30 s]
        A[anomaly_detection<br/>threshold + z-score, 20 s]
        AS[gold_anomaly_summary<br/>1 min windows, 30 s]
    end

    subgraph Lake["Delta Lake (named volume /data)"]
        BR[(bronze/events_raw)]
        SQ[(silver/events_quarantine)]
        SV[(silver/events)]
        GW[(gold/window_aggregates)]
        GA[(gold/anomalies)]
        GB[(gold/source_baselines)]
        GS[(gold/anomaly_summary)]
    end

    D[Streamlit dashboard]
    M[(metrics/*.json<br/>query progress, commit log)]

    P1 --> T1
    P2 --> T2
    P3 --> T3
    P4 --> T4
    T1 & T2 & T3 & T4 --> B & S
    B --> BR
    B --> SQ
    S --> SV
    SV --> G --> GW
    SV --> A --> GA
    A <--> GB
    GA --> AS --> GS
    Ingest & Analytics --> M
    M --> D
    Lake --> D
    Kafka --> D
```

Everything runs locally with Docker Compose (project name `reti`) from one image
(`reti-platform:1.0.0`). All Python and Spark services share that image, so the driver and
executor Python, Java, Spark, Delta and Kafka client versions are always identical.

## 2. Services

| Service | Role | Ports |
|---|---|---|
| `kafka` | Apache Kafka 3.8.1, single-node KRaft (broker + controller). Internal listener `kafka:9092`, host listener `localhost:9094`. | 9094 |
| `kafka-init` | One-shot: creates the four topics (6 partitions each, `LogAppendTime`, 24 h retention). | - |
| `spark-master` | Spark 3.5.3 standalone master. | 8080 |
| `spark-worker` | Spark worker: 10 cores, 3 GB for executors (configurable). | 8081 |
| `stream-ingest` | Spark driver: `bronze_ingest` + `silver_events` queries (6 executor cores). | 4040 |
| `stream-analytics` | Spark driver: Gold windows, anomaly detection, anomaly summary, Delta maintenance (4 executor cores). | 4041 |
| `producer` | Demo producer (500 ev/s by default, with late/duplicate/malformed/anomalous events). | - |
| `dashboard` | Streamlit monitoring dashboard. | 8501 |
| `tests` (profile `test`) | Runs the pytest suite inside the platform image. | - |
| `benchmark` (profile `bench`) | Load tests and fault injection (mounts the Docker socket and `benchmarks/results`). | - |
| `tools` (profile `tools`) | Ad-hoc commands inside the image. | - |

Named volumes: `kafka-data` (Kafka log) and `lakehouse` (`/data`: Delta tables,
checkpoints, metrics). The drivers run in client mode inside their containers; executors run
on the worker. Driver and executors both mount the `lakehouse` volume, so `file:///data` is
a filesystem shared by the whole cluster.

## 3. Processing topology

### Ingest application (`streaming/jobs/ingest.py`)

Two independent queries read the same Kafka topics, each with its own checkpoint:

* **`bronze_ingest`** (trigger 15 s, FAIR pool `bronze`): `RawBatchWriter` writes every
  record unchanged plus Kafka metadata to Bronze and, in the same micro-batch, the records
  that fail validation to Quarantine. Both writes are idempotent Delta transactions.
* **`silver_events`** (trigger 1 s, FAIR pool `silver`, the latency-critical path):
  parse (once per record), validate, keep the valid events, normalise, de-duplicate (state
  store keyed by `event_id`, two-minute ingestion-time horizon), then `SilverBatchWriter`
  appends the batch idempotently and records the end-to-end latency of every event.

Splitting Bronze and Silver into two queries keeps the archive write off Silver's critical
path. Each query has its own offsets and failure domain.

### Analytics application (`streaming/jobs/analytics.py`)

All analytics read **Silver as a Delta stream**, which is a true medallion flow: Gold is
always derived from the cleaned, de-duplicated layer.

* **`gold_window_aggregates`**: one streaming query computes all window specifications
  (tumbling 10 s, 1 min and 5 min, plus sliding 5 min every 1 min) as a union of
  aggregations with one shared event-time watermark (30 s). It runs in append mode, so a
  window is written once, when it is final.
* **`anomaly_detection`** (`foreachBatch`): scores each event against threshold rules and
  rolling per-source baselines, appends anomalies, and updates the baselines.
* **`gold_anomaly_summary`**: reads the anomalies as a stream and counts them per minute,
  scenario, detector and severity.
* A maintenance thread runs `OPTIMIZE` and `VACUUM` on the tables every 15 minutes.

## 4. Lakehouse layout

```
/data
├── delta/
│   ├── bronze/events_raw            append-only raw archive (delta.appendOnly)
│   ├── silver/events                clean events, partitioned by event_date, scenario
│   ├── silver/events_quarantine     invalid records + validation errors
│   ├── gold/window_aggregates       event-time window metrics, partitioned by window_date, window_spec
│   ├── gold/anomalies               detected anomalies
│   ├── gold/source_baselines        rolling mean/variance per (scenario, source, metric)
│   └── gold/anomaly_summary         anomalies per minute
├── checkpoints/<query>/             Spark offsets, commits, state, sources (+ _txn_app_id)
└── metrics/                         query progress (*.latest.json / *.jsonl), Silver commit log
```

Tables are created up front with explicit schemas (`storage/delta_tables.py`). Schema
auto-merge is disabled, so a write with an unexpected schema fails instead of silently
evolving the table. Schema evolution is an explicit `ALTER TABLE` / `mergeSchema`
operation; see [DATA_PIPELINE.md](DATA_PIPELINE.md#schema-enforcement-and-evolution).

## 5. Key design decisions

| Decision | Why |
|---|---|
| Kafka topics use `LogAppendTime` | The Kafka timestamp is then the broker's **ingestion time**. Producer clocks cannot move it, so ingestion lag and de-duplication horizons are measured against one clock. |
| Separate Bronze and Silver queries | The raw archive is never on the latency-critical path, and a failure in parsing logic cannot stop raw ingestion. |
| `foreachBatch` + Delta `txnAppId`/`txnVersion` | Allows several outputs per batch (Bronze + Quarantine; Silver + latency log). The transaction check makes a replayed micro-batch a no-op, which gives the same effective exactly-once result as the native Delta sink. |
| De-duplication on ingestion time | Duplicates (producer retries and re-sends) reach the broker close together. A short ingestion-time horizon bounds the state store (rate × 2 min keys) and never drops late event-time data. |
| One Gold query for every window spec | One source read, checkpoint and commit per trigger instead of four. Each streaming query has a fixed per-trigger cost of several seconds on this hardware. |
| Gold in append mode | Windows are emitted once, after the watermark passes their end. Downstream consumers never see a window change. |
| Batch values passed as data (`batch_context.py`) | Per-batch literals (`batch_id`, current time) inlined into generated code made Spark recompile classes on every micro-batch. A one-row local relation keeps the generated code identical between batches. |
| HDFS-backed state store by default | The de-dup state (about 1M keys at 8.7k ev/s) fits in executor memory, and its per-batch commit was cheaper than RocksDB's in this deployment. RocksDB remains available (`STREAMING_STATE_STORE=rocksdb`). |
| Process-free Hadoop local filesystem | Without the Hadoop native library, `RawLocalFileSystem` starts `chmod`/`readlink`/`ls` processes for most file operations. The image ships `java.nio` replacements (`docker/localfs`). |
| Standalone Spark cluster, not `local[*]` | Driver and executor processes are separate, so executor loss (worker crash) is a real failure mode that is tested. |

## 6. Three notions of time

| Column | Meaning | Source |
|---|---|---|
| `event_time` | When the event happened | Payload `event_ts` (ISO-8601 or epoch millis for legacy IoT firmware) |
| `ingestion_time` | When Kafka appended the record | Kafka `LogAppendTime` timestamp |
| `processing_time` | When Spark processed the micro-batch | Batch context of the Silver writer |
| `produced_time` | When the producer sent it | Payload `produced_ts`; used for end-to-end latency |

Windows and watermarks use **event time**, so results do not depend on arrival order.
De-duplication uses **ingestion time** (see above). Latency is measured from
**produced time** to the Silver commit.

## 7. Technology versions

| Component | Version |
|---|---|
| Python | 3.11.11 (image), 3.12 compatible for host tooling |
| Apache Spark / PySpark | 3.5.3 (Scala 2.12) |
| Delta Lake | delta-spark 3.2.1 (Spark), deltalake 0.22.3 (delta-rs, dashboard and verification) |
| Apache Kafka | 3.8.1 (KRaft); Spark connector `spark-sql-kafka-0-10` 3.5.3 with kafka-clients 3.4.1 |
| confluent-kafka (producers) | 2.6.1 |
| Java | OpenJDK 17 |
| Streamlit / Plotly | 1.40.2 / 5.24.1 |
| Pytest / Ruff | 8.3.4 / 0.8.3 |

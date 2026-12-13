# Fault tolerance and delivery guarantees

This document states what the platform guarantees, how, and how far each guarantee has
actually been tested. Claims are limited to what the tests below demonstrate.

## 1. The three bookkeeping systems

| System | What it records | Owner |
|---|---|---|
| **Kafka offsets** | Position of each record in a topic partition. The platform commits **no** consumer-group offsets: Spark keeps them itself. | Kafka (log) / Spark (positions) |
| **Spark checkpoint** (`/data/checkpoints/<query>`) | `offsets/<n>`: the offset ranges planned for micro-batch *n*, written **before** the batch runs (write-ahead log). `commits/<n>`: written **after** the sink finished batch *n*. `state/`: state-store versions (de-dup keys, window aggregates). `sources/`: the Delta source's table versions. | Spark |
| **Delta transaction log** (`<table>/_delta_log`) | Atomic, ordered table versions. Each `foreachBatch` write also stores a `txn` action `(appId, version=batch_id)`. | Delta Lake |

On restart Spark reads the checkpoint:

* if `offsets/n` exists without `commits/n`, batch *n* is **re-executed with exactly the same offset ranges**;
* otherwise the query continues with batch *n+1*.

The sink must therefore tolerate seeing batch *n* twice. That is the role of the Delta `txn`
action: a write whose `(txnAppId, txnVersion)` is already in the log is skipped.

```mermaid
sequenceDiagram
    participant K as Kafka
    participant S as Spark driver
    participant C as Checkpoint
    participant D as Delta log
    S->>C: offsets/42 (planned ranges)
    S->>K: read ranges of batch 42
    S->>D: commit version v (txn appId, version 42)
    Note over S: crash here?
    S->>C: commits/42
    Note over S,D: On restart: offsets/42 exists, commits/42 missing<br/>-> batch 42 re-runs with the same ranges<br/>-> Delta sees txn (appId, 42) already committed -> skip
```

The `txnAppId` is generated once per checkpoint and stored in
`<checkpoint>/_txn_app_id` (`storage/delta_tables.stable_txn_app_id`). Deleting a
checkpoint therefore also starts a new transaction identity.

## 2. Guarantees per layer

| Layer | Guarantee | Mechanism |
|---|---|---|
| Kafka (producer → broker) | No loss after acknowledgement, no broker-side duplicates from retries | `acks=all`, `enable.idempotence=true`, bounded retries, flush on shutdown. Single broker: the data is only as durable as its disk (see limitations). |
| Bronze | Each Kafka record exactly once | Kafka offsets in the checkpoint WAL + idempotent Delta append (`txnVersion = batch_id`) |
| Quarantine | Each invalid record exactly once | Same micro-batch and mechanism as Bronze |
| Silver | Each **valid `event_id` exactly once** (as long as duplicates of an id reach Kafka within 2 minutes of each other) | WAL + idempotent append + `dropDuplicatesWithinWatermark` on `event_id` with its state in the checkpoint |
| Gold windows | Each window emitted exactly once, after the watermark | Native Delta streaming sink (idempotent per batch) + state store |
| Anomalies | Each (event, detector) exactly once | Idempotent append; baseline overwrite is also versioned by `batch_id` |

"Exactly once" here means **effectively exactly once in the Delta tables**: records can be
read and processed more than once after a failure, but the committed result contains each
of them once.

## 3. What was tested

### 3.1 Deterministic tests (pytest, `tests/integration`)

| Test | Demonstrates |
|---|---|
| `test_silver_writer_is_idempotent_per_batch` | Replaying the same batch id after a successful commit, i.e. the crash window between the Delta commit and `commits/n`, writes nothing. A new batch id writes. |
| `test_raw_writer_splits_bronze_and_quarantine_idempotently` | Same for the two-table Bronze/Quarantine writer |
| `test_deduplication_keeps_one_row_per_event_id` | De-duplication semantics |
| `test_streaming_watermark_finalises_windows_and_drops_too_late_events` | Real streaming run across 4 micro-batches: windows emitted only when final; events later than the watermark are dropped from Gold |
| `test_all_window_specs_run_in_one_streaming_query` | Union-of-aggregations Gold query, including an eviction-only batch |
| `test_bronze_is_append_only`, `test_schema_enforcement_rejects_incompatible_writes` | Table protocol and schema enforcement |

### 3.2 Fault injection under load (`scripts/recovery_test.py`)

```bash
docker compose --profile bench run --rm benchmark \
    python -m scripts.recovery_test --rate 2000 --duration 120 \
    --kill-ingest-at 35 --kill-worker-at 75 --exclusive-topics
```

Scenario, on a freshly started stack (empty topics):

1. A producer sends 2,000 ev/s for 120 s with 2% duplicates, 1% malformed and 2% late events.
2. The ingest driver (`stream-ingest`) receives **SIGKILL** mid-run and is started again.
3. The Spark worker receives **SIGKILL**, losing every executor with its in-memory state-store copy and shuffle files, and is started again.
4. The test waits for Bronze and Silver to drain, then verifies the tables against the producer's accounting and Kafka's log-end offsets.

**Measured result** (`benchmarks/results/recovery/result.json`, 13 Dec 2026):

| Check | Expected | Measured |
|---|---|---|
| Kafka records | 240,001 sent and acknowledged | 240,001 (sum of log-end offsets) |
| Bronze rows / distinct (topic, partition, offset) | 240,001 / 240,001 | 240,001 / 240,001 |
| Silver rows for the run / distinct `event_id` | 232,864 valid events (4,806 duplicates injected) | 232,864 / 232,864 (0 duplicates) |
| Quarantine rows | 2,331 malformed | 2,331 |
| Drained | yes | yes (82 s after the producer stopped) |

The Delta logs and checkpoints show what the faults hit:

* The driver was killed while Silver batch 1 was in flight: its offsets were logged and its Delta commit had not happened. After the restart, batch 1 re-ran from the offset log.
* The worker was killed during that same batch. Spark re-ran the lost tasks on a new executor, which reloaded the de-dup state from the checkpoint. The batch committed once (Silver version 2, `txn` version 1).

What this run **did not** hit is a crash in the narrow window between a Delta commit and
`commits/n`. That window is covered by the deterministic idempotency tests above, which
replay a committed batch id directly.

## 4. Failure modes and behaviour

| Failure | Behaviour | Recovery |
|---|---|---|
| Ingest or analytics driver crash | The container exits non-zero; Compose restarts it (`restart: unless-stopped`). | Each query resumes from its checkpoint. In-flight batches re-run; the idempotent sinks skip anything already committed. |
| A query fails (exception) | `StreamLifecycle` stops the other queries and exits with code 1, so the container restarts. | As above |
| Executor or worker loss | The driver reschedules tasks; the worker restarts. | State stores are reloaded from checkpoint files. |
| Kafka broker restart | The producer retries within `delivery.timeout.ms` and the Spark source retries fetches. | If a producer's delivery times out, it is counted as `failed` in the producer summary, never silently dropped. |
| Graceful stop (SIGTERM) | Queries stop, interrupting the current micro-batch. | Same as a crash: the batch re-runs. |
| Retention expiry before consumption (data loss) | `failOnDataLoss=true`: the query fails loudly. | Operator decision (see TROUBLESHOOTING) |
| Malformed or invalid records | Never fail the stream | Quarantined with the reasons |
| Duplicate of an `event_id` arriving more than 2 min (ingestion time) after the first copy | Kept as a second Silver row | Documented limitation; raise `STREAMING_DEDUP_WATERMARK` if needed (more state) |
| Event more than 30 s behind the max event time when its window closes | In Silver (`is_late`), not in that Gold window | By design of append-mode windows; raise `STREAMING_GOLD_WATERMARK` to trade latency for completeness |

## 5. Limitations

* **Single Kafka broker, replication factor 1.** A broker disk loss loses unconsumed data. Production would use at least 3 brokers, `min.insync.replicas=2` and RF 3.
* **Single machine.** The lakehouse and checkpoints are on one Docker volume. Production would use object storage (S3, ADLS, GCS) with a Delta log store suitable for it.
* **Effectively exactly-once, not end-to-end transactional.** Kafka-to-Delta has no distributed transaction. Correctness relies on replay plus idempotent writes, which is the standard Structured Streaming model.
* **Silver de-duplication horizon:** 2 minutes of ingestion time (configurable), see above.
* **Producer-side duplicates** created by application logic (the same event emitted twice with different `event_id`s) cannot be detected by id.

# Benchmarking

Every number in this document was produced by `benchmarks/run_benchmark.py` on the hardware
listed below. The raw results are committed under `benchmarks/results/<label>/`. Nothing is
extrapolated, and no run was edited.

## 1. What is measured

| Metric | Definition | Source |
|---|---|---|
| Producer throughput | Events acknowledged by Kafka (`acks=all`) per second | Producer delivery callbacks |
| **Sustained pipeline throughput** | Rows committed to the **Silver** Delta table per second during the steady-state window (after warm-up, until the producer stops) | `metrics/silver_commits.jsonl` |
| **End-to-end latency** | Per event: Silver commit time (data queryable) minus producer send time (`produced_ts`) | 10 ms histograms, never understated (see below) |
| Consumer lag | Kafka log-end offsets minus the offsets processed by the query, sampled every 2 s | Kafka admin API + query progress |
| Error rate | Producer delivery failures / events sent | Producer summary |
| CPU / memory | Per container, sampled every 5 s; 100% = one core | Docker Engine API |

**Steady state** excludes the first `--warmup` seconds, so JVM warm-up and any backlog from
before the run are not counted as steady-state behaviour. The whole-run figures are reported
next to it.

**Latency is exact per event, up to 10 ms buckets.** The Silver writer records, for every
committed micro-batch, the commit time and the count of events per 10 ms bucket of
`produced_time`. Each bucket counts as its *maximum* possible latency, so percentiles can be
overstated by at most 10 ms and are never understated.

**Targets.** A run "meets" the throughput target only when it was driven at least at the
target rate *and* sustained ≥ 98% of it. The latency target is met when the steady-state P95
is ≤ the target.

## 2. How to run

```bash
docker compose up -d                 # full platform, including analytics
docker compose stop producer         # benchmark traffic only
docker compose --profile bench run --rm benchmark \
    python -m benchmarks.run_benchmark --rate 8700 --duration 180 --warmup 60 --label my-run

# summary table across runs
docker compose run --rm tools python -m benchmarks.report
```

Options: `--rate` (events/s), `--duration`, `--warmup`, `--workers` (producer processes;
default one per 3,000 ev/s), `--scenarios`, `--drain-timeout`, `--target-rate`,
`--target-p95-ms`.

Each run writes:

* `result.json`: every measured value, plus configuration, host specification and resource usage;
* `REPORT.md`: the same, human-readable;
* `lag_samples.json`: the lag time series;
* `producer_summary.json`: delivery accounting.

## 3. Reference environment

| | |
|---|---|
| CPU | AMD Ryzen 5 5600H (6 cores / 12 threads), laptop |
| Host memory | 16 GB |
| Docker | Docker Desktop, engine 29.7.2, WSL2 kernel 6.18; VM with 12 logical CPUs and 7.4 GB |
| Spark | Standalone, 1 worker: 10 cores, 3 GB for executors; ingest 6 cores, analytics 4 cores |
| Kafka | 1 KRaft broker, 4 topics × 6 partitions |
| Workload | Mixed IoT / app / finance / infra events, ~387 bytes average JSON |

All components share the same 12 logical CPUs: Kafka broker, producers, both Spark drivers,
the executors and the dashboard. The resource tables in each report show how that budget is
split.

## 4. Results

Final code, 13 Dec 2026. Steady state = after the 60 s warm-up until the producer stops.

| Run | Driven at | Producer errors | Sustained (Silver) | Silver batches (avg / max) | P50 | P95 | P99 | Max | Max Silver lag | Drained |
|---|---|---|---|---|---|---|---|---|---|---|
| `ingest-only-5000eps-final` | 4,999 ev/s | 0 | **4,942 ev/s** | 35 (3.14 s / 4.24 s) | 5.21 s | **7.47 s** | 8.05 s | 8.47 s | 42,259 | 5.4 s after |
| `ingest-only-8700eps-final` | 8,692 ev/s | 0 | **8,071 ev/s** | 20 (5.53 s / 9.06 s) | 8.70 s | **15.32 s** | 16.85 s | 17.71 s | 152,882 | 12.4 s after |
| `full-2000eps` | 2,000 ev/s | 0 | **2,008 ev/s** | 24 (4.44 s / 7.55 s) | 8.10 s | **13.04 s** | 14.80 s | 15.93 s | 29,479 | 10.4 s after |
| `full-5000eps` | 1,984 ev/s achieved | 108,579 (20%) | **407 ev/s** | 1 (55.1 s) | 76.16 s | **84.73 s** | 85.52 s | 86.02 s | not sampled | no |

**Verdict against the targets:**

| Target | Best measured | Met |
|---|---|---|
| 8,700 ev/s sustained | 8,071 ev/s (ingest-only, 93%) | no (rule: ≥ 98%) |
| P95 ≤ 3.8 s | 7.47 s (ingest-only at 5,000 ev/s) | no |

Steady-state CPU (100% = one core) and memory:

| Service | ingest-only 5,000 | ingest-only 8,700 | full 2,000 |
|---|---|---|---|
| spark-worker (executors) | 380% / 2.5 GB | 419% / 2.7 GB | 418% / 3.3 GB |
| kafka | 125% / 0.8 GB | 153% / 1.1 GB | 105% / 0.6 GB |
| stream-ingest (driver) | 146% / 1.5 GB | 89% / 1.7 GB | 142% / 1.1 GB |
| stream-analytics (driver) | stopped | stopped | 143% / 1.3 GB |
| benchmark (producers) | 145% | 242% | 74% |

**The `full-5000eps` run failed from overload, and it is reported as such.**
* Kafka logged `BrokerLifecycleManager ... heartbeat REQUEST_TIMED_OUT`.
* The producer's deliveries timed out (counted as failures).
* Spark's Kafka consumers raised `Timeout of 60000ms expired before the position for partition ... could be determined`.
* `bronze_ingest` and `silver_events` terminated, and Compose restarted the ingest driver. It resumed from its checkpoint.

The run is kept because it marks where this single-machine deployment saturates.

## 5. Optimisation history (measured)

Every intermediate result is committed under `benchmarks/results/`. Each line is the
result of profiling the previous one: thread dumps of the executor JVM, Spark stage and task
metrics, and optimized-plan inspection.

| Run | Change | Sustained ev/s | Steady P95 |
|---|---|---|---|
| `smoke-2000eps` | Initial pipeline, cold start, analytics on | 22 | 25.2 s (one batch) |
| `ingest-only-5000eps` | Analytics off | 3,186 | 92.0 s |
| `ingest-only-5000eps-jit` | `-XX:-DontCompileHugeMethods` | 3,786 | 116.8 s |
| `ingest-only-5000eps-singleparse` | Payload parsed once instead of 28 times (run included restart catch-up) | 2,406 | 87.7 s |
| `ingest-only-5000eps-v2` | De-dup on a 2 min ingestion-time horizon instead of a 10 min event-time watermark (fresh state; catching up a backlog) | 6,703 | 49.4 s |
| `ingest-only-5000eps-final` | + batch context without Python RDD job, async latency profile, process-free Hadoop FS, Bronze trigger 15 s | 4,942 | 7.47 s |
| `ingest-only-8700eps-final` | Same code, driven at the target rate | 8,071 | 15.32 s |
| `full-2000eps` | Same code + single Gold query and anomaly fixes, analytics on | 2,008 | 13.04 s |

Two findings had the largest effect:

1. **JSON parsed 28 times per record.** `from_json(...).alias("payload")` followed by
   `select("payload.*")` lets Catalyst's `CollapseProject` inline the `from_json`
   expression into every field access, because struct-field extraction is considered free.
   Thread dumps showed the executors spending most of their time in Jackson. Expanding the
   struct through a generator (`inline(array(parsed))`) parses each record exactly once. A
   test asserts one `from_json` in the optimized plan.
2. **Fixed per-trigger cost of each streaming query.** Each query pays several seconds per
   trigger for Delta snapshot and transaction jobs, state-store commits and offset logging,
   even with no data. Running four Gold queries over the same source multiplied this cost.
   One union-of-aggregations query removed three of them.

## 6. Bottleneck analysis

**1. Latency is set by the micro-batch duration, not the trigger interval.** With a 1 s
trigger, the next batch starts as soon as the previous one ends, so an event waits for the
running batch to finish and then for its own batch to be processed and committed.
End-to-end latency is therefore about 1 to 2 batch durations: 3.1 s average batches give a
P95 of 7.5 s at 5,000 ev/s, and 5.5 s batches give 15.3 s at 8,700 ev/s. A P95 of 3.8 s
needs batches below about 1.9 s.

**2. Each batch has a fixed cost of a few seconds, whatever the volume.** Kafka offset
lookups for 24 partitions, the de-dup state-store commit, the Delta optimistic transaction
(snapshot update, commit, log write) and the offset/commit logs all run on every batch.
Batch duration grows much more slowly than batch size: about 17,300 rows took 3.14 s at
5,000 ev/s, and about 49,900 rows took 5.53 s at 8,700 ev/s. A straight line through these
two points gives about 1.9 s fixed per batch plus about 0.07 ms per row. This is an
estimate from two runs, not a separate measurement. The
optimisations in section 5 removed the avoidable parts. What remains is inherent to
"one Delta commit per micro-batch".

**3. Throughput is limited by shared CPUs.**
* At 8,700 ev/s the load needed about 9 of 12 logical CPUs on average: producers 2.4, Kafka 1.5, executors 4.2, ingest driver 0.9.
* Peaks went higher: the executors reached 6.4 cores, Kafka 2.1 and the producers 3.2.
* The executors' share is what is left after the producers and Kafka, so a faster producer slows the consumer.
* In production the producers and the broker do not run on the Spark nodes.

**4. Analytics competes with ingest.**
* With Gold windows and anomaly detection running, the executors spend part of their 4.2 cores on the analytics application.
* The second driver adds 1.4 cores and 1.3 GB.
* The full platform is stable at 2,000 ev/s and collapses at 5,000 ev/s on this machine.
* The first symptom is the Kafka broker missing its own heartbeats, i.e. CPU starvation, not a pipeline error.

**What would move the numbers (not measured here):**
* dedicated machines for Kafka and the producers;
* a second Spark worker, which on a single host only splits the same CPUs;
* fewer, larger Silver commits combined with a separate low-latency serving path;
* the RocksDB state store (`STREAMING_STATE_STORE=rocksdb`) for larger de-dup horizons.

## 7. Reproducing and comparing

* Use a fresh stack (`docker compose down -v && docker compose up -d`) and let it idle for
  2 minutes, so JVM warm-up and table creation are not in the measurement.
* Keep the default warm-up of 60 s and a duration of at least 180 s.
* Compare runs with `python -m benchmarks.report`. Results depend heavily on the CPUs
  available to Docker: the same configuration on a machine with dedicated broker and Spark
  nodes behaves differently.

# Troubleshooting

Problems met while building and running this platform, with their causes and fixes.

## Quick diagnosis

```bash
docker compose ps                                              # health of every service
docker compose run --rm tools python -m scripts.pipeline_status  # per-query status
docker compose logs --tail 100 stream-ingest                   # JSON logs of the ingest driver
```

The dashboard's *Pipeline health & services* section shows the same signals: query status,
progress age, consumer lag, worker status and table versions.

## Startup

### `stream-ingest` stays `starting` / `unhealthy`
* The health check requires the `bronze_ingest` and `silver_events` queries to have reported
  progress recently. The first micro-batch after a cold start includes JVM warm-up and
  code generation and can take a minute. The health check has a 120 s start period.
* `docker compose logs stream-ingest`: an exception at startup usually means an
  incompatible checkpoint (next item) or that Kafka topics are missing (`kafka-init`
  failed; check its logs).

### Query fails right after a code change, with errors mentioning state or checkpoint schemas
A stateful part of the query changed: the de-dup key or watermark column, the window
definitions, or the state store provider. Spark refuses to reuse the old state. Remove the
affected checkpoint and the output it fed, or reset everything:

```bash
docker compose down -v && docker compose up -d
```

### Build seems to do nothing, or an old image keeps running
Some Docker Desktop versions silently skip `docker compose build -q` when the build asks for
extra entitlements. Build without `-q`. If needed, set `BUILDX_BAKE_ENTITLEMENTS_FS=0` for
the build command, then `docker compose up -d` to recreate the containers.

## Runtime

### Docker engine stops responding (`500 Internal Server Error`, commands hang)
Seen when the stack under load (about 7 GB) and the Spark test suite (another JVM) ran at
the same time on an 8 GB Docker VM. The VM ran out of memory and the engine hung. Restart
Docker Desktop (`docker desktop restart`), then:

* stop the streaming drivers before running the Spark tests:
  `docker compose stop stream-ingest stream-analytics`;
* or give the Docker VM more memory.

Data in the named volumes survives the restart, and the queries resume from their checkpoints.

### Consumer lag grows continuously
The pipeline is slower than the producers. Check, in order:

1. `pipeline_status`: is `silver_events` `trigger_ms` much larger than the trigger interval?
2. CPU saturation: `docker stats`. Kafka, producers, drivers and executors share the same CPUs on one machine.
3. Analytics competing with ingest: stop `stream-analytics` to confirm.
4. Lower the load, or raise `SPARK_WORKER_CORES` / `STREAMING_INGEST_CORES_MAX` if the host has spare CPUs.

See [BENCHMARKING.md](BENCHMARKING.md) for measured capacity on the reference machine.

### Query failed with `OffsetOutOfRangeException` / data loss
Kafka deleted records (24 h retention) before the query read them, for example after the
stack was stopped for a long time. `failOnDataLoss=true` makes this fail loudly instead of
silently skipping data. Options:

* accept the loss: set `STREAMING_FAIL_ON_DATA_LOSS=false`, restart, then set it back;
* or reset the pipeline (`docker compose down -v`).

### Many anomalies for one source right after a restart or a new producer
Rolling baselines are per `(scenario, source_id, metric)`. If a source's level really
changes, the z-score detector flags it until the baseline adapts. Baselines learn a
persistent shift: when most of a source's points in a batch deviate, they are included in
the update. Converging takes a few anomaly batches. Before this fix, a simulator bug gave
each producer run different per-source levels, which flagged about 25% of events; the
simulator now uses a fixed population seed.

### Dashboard says "Ingestion is idle"
This is the explicit idle state: no micro-batch progress within
`MONITORING_STALE_PROGRESS_SECONDS` (60 s). Either no new events are reaching Kafka or the
ingest driver is down. Rates then show `—` instead of stale numbers. Start a producer
(`docker compose up -d producer`) or check `docker compose ps stream-ingest`.
"No streaming query has reported status yet" means the ingest driver has never run on this
volume.

### Consumer lag shows `—` and Kafka shows "unreachable"
The lag is Kafka's log-end offsets minus the offsets in the latest Silver progress. If Kafka
cannot be reached from the dashboard (`kafka:9092`), the value is shown as unavailable,
never as zero.

## Development on Windows

* **Git Bash path conversion.** `docker exec ... /tmp/x` gets rewritten to a Windows path. Prefix with `MSYS_NO_PATHCONV=1`.
* **`docker compose exec` occasionally hangs** in non-interactive shells. Use `docker exec reti-<service>-1 ...` instead.
* **Line endings.** `.gitattributes` forces LF, so shell scripts and Dockerfiles work in Linux containers.
* **No Java on the host.** Spark tests skip on the host. Run them in the container (`docker compose --profile test run --rm tests`).

## Performance pitfalls found and fixed (kept here as a checklist)

| Symptom | Cause | Fix |
|---|---|---|
| ~2 ms of executor CPU per event, profile dominated by Jackson JSON parsing | `select("payload.*")` after `from_json`: the optimizer inlined `from_json` into each field access (28 parses per record) | Expand the struct with `inline(array(...))`, which acts as an optimisation barrier; regression test asserts one `from_json` in the plan |
| Silver de-dup stage was the slowest stage, 3.3M RocksDB keys | 10-minute **event-time** de-dup watermark | 2-minute **ingestion-time** horizon (≈ rate × 2 min keys), HDFS-backed state store |
| Hundreds of Java class compilations per minute | Per-batch literals (`lit(batch_id)`, `current_timestamp()`) in generated code | Batch values joined from a one-row local relation |
| A 6-task job with no input at every micro-batch | `spark.createDataFrame(list)` builds a Python RDD | Batch context from a SQL `VALUES` relation |
| `chmod` / `readlink` processes started by the stream execution thread | Hadoop `RawLocalFileSystem` without native library | Process-free `file://` implementations in `docker/localfs` |
| Gold queries at ~5 s per trigger even with no data, ×4 | One streaming query per window spec | One query with a union of aggregations |
| Delta snapshot reconstruction jobs at 50 tasks | Default `snapshotPartitions=50` | `spark.databricks.delta.snapshotPartitions=2` |
| Multi-second latency spikes every 10 commits | Synchronous Delta checkpoint every 10 commits | `checkpointInterval=100` + periodic OPTIMIZE |
| Huge generated methods running interpreted | HotSpot skips methods > 8 KB of bytecode | `-XX:-DontCompileHugeMethods` |

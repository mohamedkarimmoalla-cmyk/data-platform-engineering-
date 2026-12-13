# Benchmark `ingest-only-8700eps-final`

Run at 2026-12-13T10:42:23+00:00. All values are measured by `benchmarks/run_benchmark.py`.

## Result vs targets

| Metric | Target | Measured | Met |
|---|---|---|---|
| Sustained throughput (Silver commits) | 8,700 ev/s | 8,071 ev/s | no |
| P95 end-to-end latency | 3.80 s | 15.32 s | no |

## Latency (producer timestamp → committed in Silver Delta table)

| Window | Events | P50 | P95 | P99 | Max |
|---|---|---|---|---|---|
| Steady state | 997,217 | 8.70 s | 15.32 s | 16.85 s | 17.71 s |
| Whole run (incl. warm-up & drain) | 1,565,938 | 9.42 s | 16.38 s | 19.48 s | 21.40 s |

## Throughput, lag and errors

- Producer: 1,565,938 events sent, 1,565,938 acknowledged, 0 failed (error rate 0.0), achieved 8,691.7 ev/s
- Silver: 997,217 rows in 123.6 s steady state over 20 micro-batches (avg 5.53 s, max 9.06 s per batch)
- Drained after load: True (12.4 s after the producer stopped)
- Consumer lag (Silver): max 152882, avg 84600 events; Bronze max 245234

## Workload & configuration

```json
{
  "workload": {
    "target_rate_eps": 8700.0,
    "duration_s": 180.0,
    "warmup_s": 60.0,
    "scenarios": [
      "iot",
      "app",
      "finance",
      "infra"
    ],
    "producer_workers": 3,
    "avg_event_size_bytes": 386.9,
    "late_duplicate_malformed_ratios": [
      0,
      0,
      0
    ]
  },
  "configuration": {
    "spark_master": "spark://spark-master:7077",
    "ingest_trigger": "1 second",
    "bronze_trigger": "15 seconds",
    "shuffle_partitions": 6,
    "ingest_cores_max": 6,
    "kafka_partitions_per_topic": 6,
    "kafka_acks": "all",
    "dedup_watermark": "2 minutes"
  },
  "host": {
    "cpu_model": "AMD Ryzen 5 5600H with Radeon Graphics",
    "logical_cpus_visible": 12,
    "memory_gb_visible": 7.4,
    "python": "3.11.11",
    "docker_cpus": 12,
    "docker_memory_gb": 7.4,
    "kernel": "6.18.33.2-microsoft-standard-WSL2",
    "os": "Docker Desktop",
    "server_version": "29.7.2"
  }
}
```

## Resources (steady state)

| Service | CPU avg | CPU max | Mem avg | Mem max |
|---|---|---|---|---|
| benchmark | 241.6% | 315.7% | 147 MB | 148 MB |
| dashboard | 0.4% | 7.1% | 18 MB | 18 MB |
| kafka | 152.5% | 207.4% | 1127 MB | 1288 MB |
| spark-master | 2.0% | 14.9% | 101 MB | 102 MB |
| spark-worker | 419.3% | 637.4% | 2677 MB | 2693 MB |
| stream-ingest | 88.8% | 226.7% | 1694 MB | 1699 MB |

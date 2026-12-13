# Benchmark `ingest-only-5000eps-final`

Run at 2026-12-13T10:36:52+00:00. All values are measured by `benchmarks/run_benchmark.py`.

## Result vs targets

| Metric | Target | Measured | Met |
|---|---|---|---|
| Sustained throughput (Silver commits) | 8,700 ev/s | 4,942 ev/s | no |
| P95 end-to-end latency | 3.80 s | 7.47 s | no |

## Latency (producer timestamp → committed in Silver Delta table)

| Window | Events | P50 | P95 | P99 | Max |
|---|---|---|---|---|---|
| Steady state | 604,388 | 5.21 s | 7.47 s | 8.05 s | 8.47 s |
| Whole run (incl. warm-up & drain) | 900,007 | 5.61 s | 12.41 s | 14.93 s | 16.72 s |

## Throughput, lag and errors

- Producer: 900,007 events sent, 900,007 acknowledged, 0 failed (error rate 0.0), achieved 4,999.3 ev/s
- Silver: 604,388 rows in 122.3 s steady state over 35 micro-batches (avg 3.14 s, max 4.24 s per batch)
- Drained after load: True (5.4 s after the producer stopped)
- Consumer lag (Silver): max 42259, avg 27820 events; Bronze max 112676

## Workload & configuration

```json
{
  "workload": {
    "target_rate_eps": 5000.0,
    "duration_s": 180.0,
    "warmup_s": 60.0,
    "scenarios": [
      "iot",
      "app",
      "finance",
      "infra"
    ],
    "producer_workers": 2,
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
| benchmark | 145.2% | 203.3% | 125 MB | 125 MB |
| dashboard | 0.0% | 0.1% | 17 MB | 18 MB |
| kafka | 125.3% | 211.7% | 824 MB | 931 MB |
| spark-master | 0.3% | 1.0% | 95 MB | 96 MB |
| spark-worker | 380.0% | 597.1% | 2482 MB | 2612 MB |
| stream-ingest | 145.6% | 325.5% | 1536 MB | 1689 MB |

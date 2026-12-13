# Benchmark `full-5000eps`

Run at 2026-12-13T10:28:11+00:00. All values are measured by `benchmarks/run_benchmark.py`.

## Result vs targets

| Metric | Target | Measured | Met |
|---|---|---|---|
| Sustained throughput (Silver commits) | 8,700 ev/s | 407 ev/s | no |
| P95 end-to-end latency | 3.80 s | 84.73 s | no |

## Latency (producer timestamp → committed in Silver Delta table)

| Window | Events | P50 | P95 | P99 | Max |
|---|---|---|---|---|---|
| Steady state | 93,764 | 76.16 s | 84.73 s | 85.52 s | 86.02 s |
| Whole run (incl. warm-up & drain) | 233,950 | 32.09 s | 83.30 s | 85.21 s | 86.02 s |

## Throughput, lag and errors

- Producer: 541,641 events sent, 376,028 acknowledged, 108579 failed (error rate 0.200463), achieved 1,983.8 ev/s
- Silver: 93,764 rows in 230.3 s steady state over 1 micro-batches (avg 55.1 s, max 55.1 s per batch)
- Drained after load: False (None s after the producer stopped)
- Consumer lag (Silver): max None, avg None events; Bronze max None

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

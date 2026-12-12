# Benchmark `ingest-only-5000eps`

Run at 2026-12-12T16:58:45+00:00. All values are measured by `benchmarks/run_benchmark.py`.

## Result vs targets

| Metric | Target | Measured | Met |
|---|---|---|---|
| Sustained throughput (Silver commits) | 8,700 ev/s | 3,186 ev/s | no |
| P95 end-to-end latency | 3.80 s | 92.03 s | no |

## Latency (producer timestamp → committed in Silver Delta table)

| Window | Events | P50 | P95 | P99 | Max |
|---|---|---|---|---|---|
| Steady state | 296,846 | 65.32 s | 92.03 s | 94.40 s | 95.01 s |
| Whole run (incl. warm-up & drain) | 749,900 | 83.53 s | 110.80 s | 116.40 s | 118.47 s |

## Throughput, lag and errors

- Producer: 749,900 events sent, 749,900 acknowledged, 0 failed (error rate 0.0), achieved 4,996.4 ev/s
- Silver: 296,846 rows in 93.2 s steady state over 2 micro-batches (avg 46.44 s, max 54.93 s per batch)
- Drained after load: True (83.0 s after the producer stopped)
- Consumer lag (Silver): max 468510, avg 333468 events; Bronze max 411316

## Workload & configuration

```json
{
  "workload": {
    "target_rate_eps": 5000.0,
    "duration_s": 150.0,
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
    "bronze_trigger": "5 seconds",
    "shuffle_partitions": 6,
    "ingest_cores_max": 6,
    "kafka_partitions_per_topic": 6,
    "kafka_acks": "all",
    "dedup_watermark": "10 minutes"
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
| benchmark | 178.7% | 246.0% | 130 MB | 131 MB |
| dashboard | 0.8% | 12.8% | 35 MB | 35 MB |
| kafka | 145.7% | 216.6% | 544 MB | 598 MB |
| spark-master | 0.8% | 6.2% | 128 MB | 129 MB |
| spark-worker | 570.7% | 671.6% | 2433 MB | 2461 MB |
| stream-ingest | 53.5% | 246.5% | 1071 MB | 1178 MB |

# Benchmark `smoke-2000eps`

Run at 2026-12-12T16:53:51+00:00. All values are measured by `benchmarks/run_benchmark.py`.

## Result vs targets

| Metric | Target | Measured | Met |
|---|---|---|---|
| Sustained throughput (Silver commits) | 8,700 ev/s | 22 ev/s | no |
| P95 end-to-end latency | 3.80 s | 25.23 s | no |

## Latency (producer timestamp → committed in Silver Delta table)

| Window | Events | P50 | P95 | P99 | Max |
|---|---|---|---|---|---|
| Steady state | 919 | 24.74 s | 25.23 s | 25.28 s | 25.29 s |
| Whole run (incl. warm-up & drain) | 119,996 | 61.36 s | 79.59 s | 82.01 s | 82.67 s |

## Throughput, lag and errors

- Producer: 119,996 events sent, 119,996 acknowledged, 0 failed (error rate 0.0), achieved 1,999.3 ev/s
- Silver: 919 rows in 42.5 s steady state over 1 micro-batches (avg 22.25 s, max 22.25 s per batch)
- Drained after load: True (49.5 s after the producer stopped)
- Consumer lag (Silver): max 118519, avg 76651 events; Bronze max 97369

## Workload & configuration

```json
{
  "workload": {
    "target_rate_eps": 2000.0,
    "duration_s": 60.0,
    "warmup_s": 20.0,
    "scenarios": [
      "iot",
      "app",
      "finance",
      "infra"
    ],
    "producer_workers": 1,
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
| benchmark | 70.5% | 79.8% | 75 MB | 78 MB |
| dashboard | 0.0% | 0.0% | 49 MB | 51 MB |
| kafka | 168.1% | 211.5% | 548 MB | 636 MB |
| spark-master | 2.2% | 10.3% | 147 MB | 149 MB |
| spark-worker | 545.9% | 763.2% | 2473 MB | 2902 MB |
| stream-analytics | 209.6% | 393.2% | 1154 MB | 1325 MB |
| stream-ingest | 80.0% | 387.6% | 1025 MB | 1038 MB |

# Benchmark `ingest-only-5000eps-singleparse`

Run at 2026-12-12T17:17:55+00:00. All values are measured by `benchmarks/run_benchmark.py`.

## Result vs targets

| Metric | Target | Measured | Met |
|---|---|---|---|
| Sustained throughput (Silver commits) | 8,700 ev/s | 2,406 ev/s | no |
| P95 end-to-end latency | 3.80 s | 87.67 s | no |

## Latency (producer timestamp → committed in Silver Delta table)

| Window | Events | P50 | P95 | P99 | Max |
|---|---|---|---|---|---|
| Steady state | 202,535 | 69.44 s | 87.67 s | 89.29 s | 90.19 s |
| Whole run (incl. warm-up & drain) | 599,967 | 58.71 s | 83.69 s | 88.49 s | 90.19 s |

## Throughput, lag and errors

- Producer: 599,967 events sent, 599,967 acknowledged, 0 failed (error rate 0.0), achieved 4,998.8 ev/s
- Silver: 202,535 rows in 84.2 s steady state over 2 micro-batches (avg 42.69 s, max 46.35 s per batch)
- Drained after load: True (24.9 s after the producer stopped)
- Consumer lag (Silver): max 445940, avg 321876 events; Bronze max 450916

## Workload & configuration

```json
{
  "workload": {
    "target_rate_eps": 5000.0,
    "duration_s": 120.0,
    "warmup_s": 40.0,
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
| benchmark | 183.2% | 237.1% | 124 MB | 125 MB |
| dashboard | 0.0% | 0.3% | 31 MB | 31 MB |
| kafka | 150.7% | 230.5% | 1050 MB | 1149 MB |
| spark-master | 1.3% | 11.6% | 158 MB | 159 MB |
| spark-worker | 512.6% | 729.0% | 2271 MB | 2818 MB |
| stream-ingest | 167.7% | 386.3% | 1049 MB | 1165 MB |

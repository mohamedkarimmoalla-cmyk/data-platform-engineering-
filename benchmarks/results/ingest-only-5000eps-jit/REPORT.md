# Benchmark `ingest-only-5000eps-jit`

Run at 2026-12-12T17:04:55+00:00. All values are measured by `benchmarks/run_benchmark.py`.

## Result vs targets

| Metric | Target | Measured | Met |
|---|---|---|---|
| Sustained throughput (Silver commits) | 8,700 ev/s | 3,786 ev/s | no |
| P95 end-to-end latency | 3.80 s | 116.75 s | no |

## Latency (producer timestamp → committed in Silver Delta table)

| Window | Events | P50 | P95 | P99 | Max |
|---|---|---|---|---|---|
| Steady state | 353,035 | 88.59 s | 116.75 s | 119.58 s | 120.30 s |
| Whole run (incl. warm-up & drain) | 749,595 | 101.15 s | 125.31 s | 131.05 s | 133.17 s |

## Throughput, lag and errors

- Producer: 749,595 events sent, 749,595 acknowledged, 0 failed (error rate 0.0), achieved 4,996.7 ev/s
- Silver: 353,035 rows in 93.3 s steady state over 2 micro-batches (avg 58.91 s, max 60.5 s per batch)
- Drained after load: True (85.8 s after the producer stopped)
- Consumer lag (Silver): max 595575, avg 430047 events; Bronze max 542173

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
| benchmark | 169.9% | 212.7% | 121 MB | 122 MB |
| dashboard | 0.4% | 6.2% | 35 MB | 35 MB |
| kafka | 132.9% | 219.0% | 691 MB | 771 MB |
| spark-master | 2.0% | 27.1% | 193 MB | 193 MB |
| spark-worker | 614.4% | 837.9% | 2551 MB | 2641 MB |
| stream-ingest | 88.2% | 256.0% | 1169 MB | 1223 MB |

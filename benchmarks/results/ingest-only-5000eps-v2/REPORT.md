# Benchmark `ingest-only-5000eps-v2`

Run at 2026-12-12T17:27:23+00:00. All values are measured by `benchmarks/run_benchmark.py`.

## Result vs targets

| Metric | Target | Measured | Met |
|---|---|---|---|
| Sustained throughput (Silver commits) | 8,700 ev/s | 6,703 ev/s | no |
| P95 end-to-end latency | 3.80 s | 49.36 s | no |

## Latency (producer timestamp → committed in Silver Delta table)

| Window | Events | P50 | P95 | P99 | Max |
|---|---|---|---|---|---|
| Steady state | 690,215 | 30.16 s | 49.36 s | 54.84 s | 56.44 s |
| Whole run (incl. warm-up & drain) | 750,000 | 28.70 s | 49.09 s | 54.72 s | 56.44 s |

## Throughput, lag and errors

- Producer: 750,000 events sent, 750,000 acknowledged, 0 failed (error rate 0.0), achieved 4,999.1 ev/s
- Silver: 690,215 rows in 103.0 s steady state over 7 micro-batches (avg 17.35 s, max 27.06 s per batch)
- Drained after load: True (11.3 s after the producer stopped)
- Consumer lag (Silver): max 264324, avg 155451 events; Bronze max 242721

## Workload & configuration

```json
{
  "workload": {
    "target_rate_eps": 5000.0,
    "duration_s": 150.0,
    "warmup_s": 50.0,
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
| benchmark | 180.4% | 253.2% | 125 MB | 125 MB |
| dashboard | 0.0% | 0.0% | 43 MB | 43 MB |
| kafka | 151.8% | 221.4% | 681 MB | 745 MB |
| spark-master | 0.7% | 7.7% | 157 MB | 157 MB |
| spark-worker | 516.0% | 724.5% | 2332 MB | 2685 MB |
| stream-ingest | 150.2% | 271.7% | 1101 MB | 1231 MB |

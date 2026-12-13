# Benchmark `full-2000eps`

Run at 2026-12-13T10:10:15+00:00. All values are measured by `benchmarks/run_benchmark.py`.

## Result vs targets

| Metric | Target | Measured | Met |
|---|---|---|---|
| Sustained throughput (Silver commits) | 8,700 ev/s | 2,008 ev/s | no |
| P95 end-to-end latency | 3.80 s | 13.04 s | no |

## Latency (producer timestamp → committed in Silver Delta table)

| Window | Events | P50 | P95 | P99 | Max |
|---|---|---|---|---|---|
| Steady state | 243,840 | 8.10 s | 13.04 s | 14.80 s | 15.93 s |
| Whole run (incl. warm-up & drain) | 360,001 | 8.31 s | 13.18 s | 14.66 s | 15.93 s |

## Throughput, lag and errors

- Producer: 360,001 events sent, 360,001 acknowledged, 0 failed (error rate 0.0), achieved 1,999.9 ev/s
- Silver: 243,840 rows in 121.4 s steady state over 24 micro-batches (avg 4.44 s, max 7.55 s per batch)
- Drained after load: True (10.4 s after the producer stopped)
- Consumer lag (Silver): max 29479, avg 18076 events; Bronze max 49535

## Workload & configuration

```json
{
  "workload": {
    "target_rate_eps": 2000.0,
    "duration_s": 180.0,
    "warmup_s": 60.0,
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
| benchmark | 73.8% | 89.7% | 69 MB | 81 MB |
| dashboard | 0.9% | 17.9% | 29 MB | 39 MB |
| kafka | 104.9% | 203.5% | 601 MB | 804 MB |
| spark-master | 2.8% | 19.8% | 102 MB | 127 MB |
| spark-worker | 417.6% | 691.1% | 3281 MB | 3398 MB |
| stream-analytics | 142.7% | 330.7% | 1261 MB | 1334 MB |
| stream-ingest | 141.5% | 314.9% | 1149 MB | 1214 MB |

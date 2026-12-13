# Deployment

The platform runs on a single machine with Docker Compose. Every command below is run from
the repository root.

## 1. Requirements

| Resource | Minimum | Used for the published benchmarks |
|---|---|---|
| Docker Engine + Compose v2 | Docker 24+, Compose 2.20+ | Docker Desktop (engine 29.7.2), WSL2 backend |
| CPU available to Docker | 8 logical CPUs | 12 (AMD Ryzen 5 5600H) |
| Memory available to Docker | 8 GB | 7.4 GB |
| Disk | 10 GB free | |

The full stack uses about 7 GB of memory under load. Do not run the Spark test suite
(another JVM) at the same time as a loaded stack on an 8 GB Docker VM; see
[TROUBLESHOOTING.md](TROUBLESHOOTING.md#docker-engine-stops-responding).

On Docker Desktop, set the VM resources in *Settings → Resources* (or `.wslconfig` for
WSL2).

## 2. Start the platform

```bash
cp .env.example .env            # optional: every value has a default
docker compose build            # one image for all services (~3-5 min the first time)
docker compose up -d            # Kafka, Spark, both streaming drivers, demo producer, dashboard
docker compose ps               # wait until everything is healthy (~2 min)
```

Startup order is enforced with health checks:
`kafka` → `kafka-init` (topics) → `spark-master` → `spark-worker` → `stream-ingest` → `stream-analytics`.
`producer` and `dashboard` start as soon as Kafka is up.

| UI | URL |
|---|---|
| Monitoring dashboard | http://localhost:8501 |
| Spark master | http://localhost:8080 |
| Spark worker | http://localhost:8081 |
| Ingest driver (Spark UI) | http://localhost:4040 |
| Analytics driver (Spark UI) | http://localhost:4041 |
| Kafka from the host | `localhost:9094` |

### Without the demo producer

```bash
docker compose up -d kafka kafka-init spark-master spark-worker stream-ingest stream-analytics dashboard
```

The dashboard then shows an explicit idle state until events arrive.

## 3. Operate

```bash
# status of every streaming query (status, batch, rows, rows/s, trigger time, age)
docker compose run --rm tools python -m scripts.pipeline_status

# produce a custom workload
docker compose run --rm tools python -m producers.run --rate 3000 --duration 300 \
    --late-ratio 0.05 --duplicate-ratio 0.02 --malformed-ratio 0.01 --anomaly-ratio 0.005

# logs (JSON lines)
docker compose logs -f stream-ingest

# graceful stop / start (state is kept in the named volumes)
docker compose stop
docker compose start

# wipe everything: topics, Delta tables, checkpoints, metrics
docker compose down -v
```

### Rebuilding after a code change

```bash
docker compose build
docker compose up -d                      # recreates changed services
```

Restarting a streaming driver resumes from its checkpoint. If a change alters the
**stateful** part of a query (de-duplication key or watermark column, window definitions,
state store provider), the existing checkpoint is incompatible: stop the service and remove
its checkpoint and output, or start from a clean volume (`docker compose down -v`).

## 4. Configuration

All settings are environment variables, read with pydantic-settings (`config/settings.py`)
and validated at startup. See the README's
[environment variables section](../README.md#23-environment-variables) for the full table.
Commonly tuned:

| Variable | Default | Effect |
|---|---|---|
| `KAFKA_PARTITIONS` | 6 | Partitions per topic, i.e. Kafka read parallelism (24 tasks for 4 topics) |
| `SPARK_WORKER_CORES` / `SPARK_WORKER_MEMORY` | 10 / 3g | Executor capacity of the worker |
| `STREAMING_INGEST_CORES_MAX` / `STREAMING_ANALYTICS_CORES_MAX` | 6 / 4 | Cores per application |
| `STREAMING_INGEST_TRIGGER` | 1 second | Silver micro-batch interval |
| `STREAMING_DEDUP_WATERMARK` | 2 minutes | De-dup horizon (state size ≈ rate × horizon) |
| `STREAMING_GOLD_WATERMARK` | 30 seconds | Lateness tolerated by Gold windows |
| `STREAMING_SPARK_MASTER` | `spark://spark-master:7077` | `local[N]` runs a driver without the cluster |

## 5. Tests, lint, benchmarks

```bash
# full test suite inside the platform image (Spark, Delta and Kafka integration included)
docker compose stop stream-ingest stream-analytics   # recommended on 8 GB Docker VMs
docker compose --profile test run --rm tests

# unit tests and lint on the host (Python 3.11+)
python -m venv .venv && .venv/bin/pip install -r requirements.txt -r requirements-dev.txt
.venv/bin/pytest -m "not spark and not kafka and not recovery" tests
.venv/bin/ruff check . && .venv/bin/ruff format --check .

# load test (see BENCHMARKING.md)
docker compose stop producer
docker compose --profile bench run --rm benchmark \
    python -m benchmarks.run_benchmark --rate 8700 --duration 180 --warmup 60

# crash-recovery test (see FAULT_TOLERANCE.md)
docker compose --profile bench run --rm benchmark python -m scripts.recovery_test
```

On Windows, run these commands from PowerShell or Git Bash. In Git Bash, prefix commands
that pass container paths with `MSYS_NO_PATHCONV=1`.

## 6. Moving beyond one machine

The code is deployment-agnostic; only the configuration changes:

| Concern | Local | Production direction |
|---|---|---|
| Kafka | 1 KRaft node, RF 1 | ≥ 3 brokers, RF 3, `min.insync.replicas=2`, rack awareness |
| Spark | Standalone master + 1 worker | Kubernetes or YARN, dynamic allocation off for streaming, one application per pipeline |
| Storage | Docker volume (`file:///data`) | Object storage (`s3a://`, `abfss://`) with a Delta log store supporting atomic commits |
| Secrets | none (PLAINTEXT) | SASL/SSL for Kafka, cloud IAM for storage |
| Monitoring | JSON metric files + Streamlit | Spark metrics to Prometheus, Kafka exporter, alerting |

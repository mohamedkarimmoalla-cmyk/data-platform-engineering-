"""Typed, validated platform configuration.

Every value can be overridden through environment variables (see `.env.example`).
Settings are grouped by concern; each group has its own environment prefix.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

SCENARIOS: tuple[str, ...] = ("iot", "app", "finance", "infra")

_DURATION_RE = re.compile(r"^\s*(\d+)\s*(second|seconds|minute|minutes|hour|hours)\s*$")
_UNIT_SECONDS = {"second": 1, "minute": 60, "hour": 3600}


def parse_duration(text: str) -> int:
    """Convert a Spark interval string such as ``"10 seconds"`` into seconds."""
    match = _DURATION_RE.match(text)
    if not match:
        raise ValueError(f"Invalid duration {text!r}; expected e.g. '10 seconds' or '5 minutes'")
    amount, unit = int(match.group(1)), match.group(2).rstrip("s")
    if amount <= 0:
        raise ValueError(f"Duration must be positive: {text!r}")
    return amount * _UNIT_SECONDS[unit]


def _split_csv(value: str) -> list[str]:
    return [item.strip() for item in value.split(",") if item.strip()]


class KafkaSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="KAFKA_", extra="ignore")

    bootstrap_servers: str = "localhost:9094"
    topic_prefix: str = "events"
    partitions: int = Field(default=6, ge=1, le=256)
    replication_factor: int = Field(default=1, ge=1)
    retention_hours: int = Field(default=24, ge=1)
    acks: str = "all"
    linger_ms: int = Field(default=25, ge=0, le=1000)
    batch_size_bytes: int = Field(default=262144, ge=1024)
    compression_type: str = "lz4"
    delivery_timeout_ms: int = Field(default=120000, ge=1000)
    request_timeout_ms: int = Field(default=30000, ge=1000)
    retries: int = Field(default=2147483647, ge=0)
    retry_backoff_ms: int = Field(default=100, ge=0)

    @field_validator("acks")
    @classmethod
    def _validate_acks(cls, value: str) -> str:
        if value not in {"0", "1", "all", "-1"}:
            raise ValueError("KAFKA_ACKS must be one of 0, 1, all, -1")
        return value

    @field_validator("compression_type")
    @classmethod
    def _validate_compression(cls, value: str) -> str:
        if value not in {"none", "gzip", "snappy", "lz4", "zstd"}:
            raise ValueError(f"Unsupported compression type {value!r}")
        return value

    def topic_for(self, scenario: str) -> str:
        if scenario not in SCENARIOS:
            raise ValueError(f"Unknown scenario {scenario!r}; expected one of {SCENARIOS}")
        return f"{self.topic_prefix}.{scenario}"

    @property
    def topics(self) -> list[str]:
        return [self.topic_for(s) for s in SCENARIOS]


class LakehouseSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="LAKEHOUSE_", extra="ignore")

    root: Path = Path("/data")

    @property
    def delta_root(self) -> Path:
        return self.root / "delta"

    @property
    def checkpoint_root(self) -> Path:
        return self.root / "checkpoints"

    @property
    def metrics_root(self) -> Path:
        return self.root / "metrics"

    def table(self, layer: str, name: str) -> str:
        if layer not in {"bronze", "silver", "gold"}:
            raise ValueError(f"Unknown medallion layer {layer!r}")
        return str(self.delta_root / layer / name)

    def checkpoint(self, query_name: str) -> str:
        return str(self.checkpoint_root / query_name)

    # Canonical table locations -------------------------------------------------
    @property
    def bronze_events(self) -> str:
        return self.table("bronze", "events_raw")

    @property
    def silver_events(self) -> str:
        return self.table("silver", "events")

    @property
    def silver_quarantine(self) -> str:
        return self.table("silver", "events_quarantine")

    @property
    def gold_window_aggregates(self) -> str:
        return self.table("gold", "window_aggregates")

    @property
    def gold_anomalies(self) -> str:
        return self.table("gold", "anomalies")

    @property
    def gold_anomaly_summary(self) -> str:
        return self.table("gold", "anomaly_summary")

    @property
    def gold_baselines(self) -> str:
        return self.table("gold", "source_baselines")


class StreamingSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="STREAMING_", extra="ignore")

    spark_master: str = "local[*]"
    driver_host: str | None = None
    driver_memory: str = "1g"
    ingest_executor_memory: str = "1536m"
    analytics_executor_memory: str = "1g"
    ingest_cores_max: int = Field(default=6, ge=1)
    analytics_cores_max: int = Field(default=4, ge=1)
    shuffle_partitions: int = Field(default=6, ge=1)
    # State store for stateful operators: "hdfs" keeps state in executor memory (fast
    # commits, state must fit in the heap); "rocksdb" keeps it off-heap on local disk
    # (larger state, higher per-batch commit cost).
    state_store: Literal["hdfs", "rocksdb"] = "hdfs"
    # Use the process-free Hadoop local filesystem shipped in the image (docker/localfs).
    process_free_local_fs: bool = True

    starting_offsets: str = "earliest"
    fail_on_data_loss: bool = True
    max_offsets_per_trigger: int = Field(default=200000, ge=1)

    # Silver is the latency-critical path; Bronze/quarantine archive at a slower cadence.
    ingest_trigger: str = "1 second"
    bronze_trigger: str = "15 seconds"
    gold_trigger: str = "30 seconds"
    anomaly_trigger: str = "20 seconds"

    # Silver de-duplication horizon, in ingestion time (see deduplicate_events): copies of
    # an event_id that reach Kafka within this interval of each other are dropped.
    dedup_watermark: str = "2 minutes"
    # Gold windows are finalised once the watermark passes the window end.
    gold_watermark: str = "30 seconds"
    late_event_threshold: str = "10 seconds"
    max_future_skew: str = "5 minutes"

    tumbling_windows: str = "10 seconds,1 minute,5 minutes"
    sliding_windows: str = "5 minutes/1 minute"

    maintenance_interval_minutes: int = Field(default=15, ge=0)

    @field_validator(
        "ingest_trigger",
        "bronze_trigger",
        "gold_trigger",
        "anomaly_trigger",
        "dedup_watermark",
        "gold_watermark",
        "late_event_threshold",
        "max_future_skew",
    )
    @classmethod
    def _validate_interval(cls, value: str) -> str:
        parse_duration(value)
        return value

    @field_validator("starting_offsets")
    @classmethod
    def _validate_offsets(cls, value: str) -> str:
        if value not in {"earliest", "latest"} and not value.strip().startswith("{"):
            raise ValueError("starting_offsets must be 'earliest', 'latest' or a JSON offset map")
        return value

    @field_validator("tumbling_windows")
    @classmethod
    def _validate_tumbling(cls, value: str) -> str:
        for item in _split_csv(value):
            parse_duration(item)
        return value

    @field_validator("sliding_windows")
    @classmethod
    def _validate_sliding(cls, value: str) -> str:
        for item in _split_csv(value):
            duration, sep, slide = item.partition("/")
            if not sep:
                raise ValueError(f"Sliding window {item!r} must be '<duration>/<slide>'")
            if parse_duration(slide) >= parse_duration(duration):
                raise ValueError(f"Slide must be shorter than the window in {item!r}")
        return value

    @property
    def tumbling_window_list(self) -> list[str]:
        return _split_csv(self.tumbling_windows)

    @property
    def sliding_window_list(self) -> list[tuple[str, str]]:
        pairs = []
        for item in _split_csv(self.sliding_windows):
            duration, _, slide = item.partition("/")
            pairs.append((duration.strip(), slide.strip()))
        return pairs


class MonitoringSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="MONITORING_", extra="ignore")

    spark_master_ui: str = "http://spark-master:8080"
    stale_progress_seconds: int = Field(default=60, ge=5)
    lag_warning_events: int = Field(default=50000, ge=0)
    dashboard_refresh_seconds: int = Field(default=5, ge=1)
    latency_bucket_ms: int = Field(default=10, ge=1)


class AnomalySettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="ANOMALY_", extra="ignore")

    rules_path: Path = Path(__file__).with_name("anomaly_rules.yaml")


@dataclass(frozen=True)
class Settings:
    kafka: KafkaSettings
    lakehouse: LakehouseSettings
    streaming: StreamingSettings
    monitoring: MonitoringSettings
    anomaly: AnomalySettings


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Load settings once per process (environment variables are read at first call)."""
    return Settings(
        kafka=KafkaSettings(),
        lakehouse=LakehouseSettings(),
        streaming=StreamingSettings(),
        monitoring=MonitoringSettings(),
        anomaly=AnomalySettings(),
    )

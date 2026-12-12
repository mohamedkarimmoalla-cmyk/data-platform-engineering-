"""Delta Lake table registry for the Bronze / Silver / Gold layers.

Tables are path-based (no metastore required) and created up-front with an explicit
schema, partitioning and table properties. Creating them before the streams start means
every write is checked against the declared schema (Delta schema enforcement) instead
of the first micro-batch silently defining it.
"""

from __future__ import annotations

import logging
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from config.settings import LakehouseSettings
from streaming.schemas.events import (
    ANOMALY_SCHEMA,
    ANOMALY_SUMMARY_SCHEMA,
    BASELINE_SCHEMA,
    BRONZE_SCHEMA,
    GOLD_WINDOW_SCHEMA,
    QUARANTINE_SCHEMA,
    SILVER_SCHEMA,
)

logger = logging.getLogger(__name__)

_COMMON_PROPERTIES = {
    # Streaming tables commit every few seconds: a Delta checkpoint (full snapshot
    # rewrite) every 100 commits instead of 10 removes most commit-latency spikes.
    "delta.checkpointInterval": "100",
    "delta.logRetentionDuration": "interval 7 days",
    "delta.deletedFileRetentionDuration": "interval 7 days",
}


@dataclass(frozen=True)
class TableDefinition:
    name: str
    layer: str
    schema: StructType
    partition_by: tuple[str, ...]
    properties: dict[str, str] = field(default_factory=dict)
    vacuum_retain_hours: int = 168

    def path(self, lakehouse: LakehouseSettings) -> str:
        return lakehouse.table(self.layer, self.name)


TABLES: dict[str, TableDefinition] = {
    "bronze_events": TableDefinition(
        "events_raw",
        "bronze",
        BRONZE_SCHEMA,
        ("ingest_date",),
        {"delta.appendOnly": "true"},
    ),
    "silver_events": TableDefinition("events", "silver", SILVER_SCHEMA, ("event_date", "scenario")),
    "silver_quarantine": TableDefinition(
        "events_quarantine", "silver", QUARANTINE_SCHEMA, ("quarantine_date",)
    ),
    "gold_window_aggregates": TableDefinition(
        "window_aggregates", "gold", GOLD_WINDOW_SCHEMA, ("window_date", "window_spec")
    ),
    "gold_anomalies": TableDefinition("anomalies", "gold", ANOMALY_SCHEMA, ("anomaly_date",)),
    "gold_anomaly_summary": TableDefinition(
        "anomaly_summary", "gold", ANOMALY_SUMMARY_SCHEMA, ("window_date",)
    ),
    # Small, fully rewritten every anomaly micro-batch: short file retention.
    "gold_baselines": TableDefinition(
        "source_baselines",
        "gold",
        BASELINE_SCHEMA,
        (),
        {
            "delta.deletedFileRetentionDuration": "interval 1 hours",
            "delta.logRetentionDuration": "interval 1 days",
        },
        vacuum_retain_hours=1,
    ),
}


def ensure_table(
    spark: SparkSession, definition: TableDefinition, lakehouse: LakehouseSettings, retries: int = 5
) -> str:
    """Create the Delta table if it does not exist (safe to call concurrently)."""
    from delta.tables import DeltaTable

    path = definition.path(lakehouse)
    for attempt in range(1, retries + 1):
        try:
            builder = (
                DeltaTable.createIfNotExists(spark).location(path).addColumns(definition.schema)
            )
            if definition.partition_by:
                builder = builder.partitionedBy(*definition.partition_by)
            for key, value in {**_COMMON_PROPERTIES, **definition.properties}.items():
                builder = builder.property(key, value)
            builder.execute()
            return path
        except Exception as exc:
            # Two drivers creating the same table race on the first commit; the loser
            # retries and then finds the table already present.
            if attempt == retries:
                raise
            logger.warning(
                "table creation retry",
                extra={"table": definition.name, "attempt": attempt, "error": str(exc)[:300]},
            )
            time.sleep(1.0 * attempt)
    return path


def ensure_tables(spark: SparkSession, lakehouse: LakehouseSettings, names: list[str]) -> None:
    for name in names:
        path = ensure_table(spark, TABLES[name], lakehouse)
        logger.info("delta table ready", extra={"table": name, "path": path})


def stable_txn_app_id(checkpoint_location: str, query_name: str) -> str:
    """Application id for Delta idempotent writes (``txnAppId``), bound to a checkpoint.

    ``foreachBatch`` sinks pass ``txnAppId`` + ``txnVersion=batch_id`` so a micro-batch
    replayed after a failure is skipped by Delta instead of being appended twice. The id
    lives *inside* the checkpoint directory: deleting the checkpoint (which restarts
    batch ids at 0) also rotates the id, so new batches are never mistaken for replays.
    """
    directory = Path(checkpoint_location)
    directory.mkdir(parents=True, exist_ok=True)
    marker = directory / "_txn_app_id"
    if marker.exists():
        return marker.read_text(encoding="utf-8").strip()
    app_id = f"{query_name}-{uuid.uuid4()}"
    marker.write_text(app_id, encoding="utf-8")
    return app_id


def optimize_and_vacuum(
    spark: SparkSession, lakehouse: LakehouseSettings, names: list[str] | None = None
) -> dict[str, str]:
    """Compact small streaming files and remove unreferenced ones."""
    results = {}
    for name in names or list(TABLES):
        definition = TABLES[name]
        path = definition.path(lakehouse)
        try:
            spark.sql(f"OPTIMIZE delta.`{path}`").collect()
            spark.sql(
                f"VACUUM delta.`{path}` RETAIN {definition.vacuum_retain_hours} HOURS"
            ).collect()
            results[name] = "ok"
        except Exception as exc:
            results[name] = f"error: {str(exc)[:200]}"
            logger.warning("maintenance failed", extra={"table": name, "error": str(exc)[:300]})
    return results

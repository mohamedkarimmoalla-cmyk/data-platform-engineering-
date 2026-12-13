"""Shared runtime for streaming drivers: Spark session, Kafka source, lifecycle."""

from __future__ import annotations

import logging
import signal
import threading
import time
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from config.settings import Settings
from monitoring.spark_listener import ProgressFileListener

logger = logging.getLogger(__name__)

LOG4J2_CONFIG = Path(__file__).resolve().parents[2] / "config" / "log4j2.properties"
JVM_OPTIONS = (
    f"-XX:-DontCompileHugeMethods -XX:+UseG1GC -Dlog4j2.configurationFile=file:{LOG4J2_CONFIG}"
)
# Hadoop's local filesystem forks chmod/readlink/ls processes for most file operations when
# the Hadoop native library is absent (it is not shipped with PySpark). The platform image
# ships drop-in replacements doing the same through java.nio (docker/localfs).
PROCESS_FREE_LOCAL_FS_CONF = {
    "spark.hadoop.fs.file.impl": "org.apache.hadoop.fs.local.ProcessFreeChecksumFileSystem",
    "spark.hadoop.fs.AbstractFileSystem.file.impl": "org.apache.hadoop.fs.local.ProcessFreeLocalFs",
}
LOCAL_FS_JAR = "reti-localfs.jar"


def process_free_local_fs_available() -> bool:
    import pyspark

    return (Path(pyspark.__file__).parent / "jars" / LOCAL_FS_JAR).exists()


STATE_STORE_PROVIDERS = {
    "hdfs": "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider",
    "rocksdb": "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
}


def build_spark(
    app_name: str,
    settings: Settings,
    cores_max: int,
    executor_memory: str,
    extra_conf: dict[str, str] | None = None,
) -> SparkSession:
    """Create a Delta + Kafka enabled SparkSession tuned for low-latency streaming."""
    streaming = settings.streaming
    conf: dict[str, str] = {
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.shuffle.partitions": str(streaming.shuffle_partitions),
        # The provider is recorded in the checkpoint: changing it requires new checkpoints.
        "spark.sql.streaming.stateStore.providerClass": STATE_STORE_PROVIDERS[
            streaming.state_store
        ],
        "spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled": "true",
        "spark.sql.streaming.metricsEnabled": "true",
        "spark.scheduler.mode": "FAIR",
        "spark.scheduler.allocation.file": str(
            Path(__file__).resolve().parents[2] / "config" / "fairscheduler.xml"
        ),
        "spark.driver.memory": streaming.driver_memory,
        "spark.executor.memory": executor_memory,
        "spark.cores.max": str(cores_max),
        "spark.ui.showConsoleProgress": "false",
        "spark.databricks.delta.schema.autoMerge.enabled": "false",
        # Delta reconstructs table snapshots with 50 partitions by default; for streaming
        # tables that commit every second this dominates micro-batch latency.
        "spark.databricks.delta.snapshotPartitions": "2",
        "spark.databricks.delta.properties.defaults.checkpointInterval": "100",
        "spark.databricks.delta.writeChecksumFile.enabled": "false",
        # Plan strings are rendered for the SQL UI on every micro-batch; cap their size.
        "spark.sql.maxPlanStringLength": "8192",
        "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
        "spark.sql.adaptive.enabled": "false",
        "spark.locality.wait": "0s",
        # The validation/normalisation projection generates Java methods > 8 KB of
        # bytecode. HotSpot never JIT-compiles such methods by default
        # (DontCompileHugeMethods), so they would run interpreted on every row: measured
        # ~3k rows/s/executor instead of >50k. Allow the JIT to compile them.
        "spark.driver.extraJavaOptions": JVM_OPTIONS,
        "spark.executor.extraJavaOptions": JVM_OPTIONS,
    }
    if streaming.process_free_local_fs and process_free_local_fs_available():
        conf.update(PROCESS_FREE_LOCAL_FS_CONF)
    if streaming.driver_host:
        conf["spark.driver.host"] = streaming.driver_host
        conf["spark.driver.bindAddress"] = "0.0.0.0"
    conf.update(extra_conf or {})
    builder = SparkSession.builder.appName(app_name).master(streaming.spark_master)
    for key, value in conf.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    logger.info(
        "spark session ready",
        extra={"app": app_name, "master": streaming.spark_master, "spark_version": spark.version},
    )
    return spark


def read_kafka(spark: SparkSession, settings: Settings) -> DataFrame:
    streaming = settings.streaming
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka.bootstrap_servers)
        .option("subscribe", ",".join(settings.kafka.topics))
        .option("startingOffsets", streaming.starting_offsets)
        .option("failOnDataLoss", str(streaming.fail_on_data_loss).lower())
        .option("maxOffsetsPerTrigger", str(streaming.max_offsets_per_trigger))
        .option("kafka.request.timeout.ms", "30000")
        .option("kafka.session.timeout.ms", "30000")
        .load()
    )


def start_in_pool(spark: SparkSession, pool: str, starter: Any) -> StreamingQuery:
    """Start a query in its own FAIR scheduler pool so queries share cores fairly."""
    spark.sparkContext.setLocalProperty("spark.scheduler.pool", pool)
    try:
        return starter()
    finally:
        spark.sparkContext.setLocalProperty("spark.scheduler.pool", None)


def register_listener(spark: SparkSession, settings: Settings) -> ProgressFileListener:
    listener = ProgressFileListener(settings.lakehouse.metrics_root)
    spark.streams.addListener(listener)
    return listener


class StreamLifecycle:
    """Graceful shutdown + failure propagation for a set of streaming queries.

    * SIGTERM/SIGINT stops every query (Spark interrupts the in-flight micro-batch; it is
      re-executed from the checkpoint on restart) and exits with code 0.
    * If any query dies with an exception, the remaining queries are stopped and the
      process exits non-zero so the container restart policy brings it back; recovery
      then resumes from the checkpoints.
    """

    def __init__(self, spark: SparkSession) -> None:
        self.spark = spark
        self.stop_requested = threading.Event()

    def install_signal_handlers(self) -> None:
        def _handler(signum: int, _frame: Any) -> None:
            logger.info("shutdown requested", extra={"signal": signum})
            self.stop_requested.set()

        signal.signal(signal.SIGTERM, _handler)
        signal.signal(signal.SIGINT, _handler)

    def run(self, queries: list[StreamingQuery], poll_seconds: float = 2.0) -> int:
        logger.info("streaming queries running", extra={"queries": [q.name for q in queries]})
        exit_code = 0
        while not self.stop_requested.is_set():
            failed = [q for q in queries if not q.isActive]
            if failed:
                for query in failed:
                    error = query.exception()
                    logger.error(
                        "query terminated",
                        extra={"query": query.name, "error": str(error)[:4000] if error else None},
                    )
                exit_code = 1
                break
            time.sleep(poll_seconds)
        self.stop_all(queries)
        return exit_code

    def stop_all(self, queries: list[StreamingQuery]) -> None:
        for query in queries:
            if query.isActive:
                started = time.monotonic()
                try:
                    query.stop()
                except Exception:
                    logger.exception("error stopping query", extra={"query": query.name})
                logger.info(
                    "query stopped",
                    extra={"query": query.name, "seconds": round(time.monotonic() - started, 2)},
                )
        try:
            self.spark.stop()
        except Exception:
            logger.exception("error stopping spark")

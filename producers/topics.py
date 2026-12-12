"""Kafka topic provisioning (idempotent).

Topics are created with ``message.timestamp.type=LogAppendTime`` so that the Kafka record
timestamp is the broker *ingestion time*. Together with the payload ``event_ts`` (event
time) and Spark's batch timestamp (processing time) this gives the platform all three
notions of time explicitly.
"""

from __future__ import annotations

import logging
import sys
import time

from config.logging_setup import configure_logging
from config.settings import KafkaSettings, get_settings

logger = logging.getLogger(__name__)


def topic_configs(settings: KafkaSettings) -> dict[str, str]:
    return {
        "message.timestamp.type": "LogAppendTime",
        "retention.ms": str(settings.retention_hours * 3600 * 1000),
        "cleanup.policy": "delete",
        "compression.type": "producer",
        "min.insync.replicas": "1",
    }


def ensure_topics(settings: KafkaSettings, timeout: float = 30.0) -> list[str]:
    """Create missing topics; returns the names of topics that were created."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": settings.bootstrap_servers})
    existing = set(admin.list_topics(timeout=timeout).topics)
    missing = [t for t in settings.topics if t not in existing]
    if not missing:
        logger.info("topics already exist", extra={"topics": settings.topics})
        return []
    futures = admin.create_topics(
        [
            NewTopic(
                topic,
                num_partitions=settings.partitions,
                replication_factor=settings.replication_factor,
                config=topic_configs(settings),
            )
            for topic in missing
        ],
        operation_timeout=timeout,
    )
    created = []
    for topic, future in futures.items():
        try:
            future.result()
            created.append(topic)
        except Exception as exc:  # TOPIC_ALREADY_EXISTS races are benign
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise
    logger.info("topics created", extra={"topics": created, "partitions": settings.partitions})
    return created


def main(retries: int = 30, delay: float = 2.0) -> int:
    configure_logging("kafka-init")
    settings = get_settings().kafka
    for attempt in range(1, retries + 1):
        try:
            ensure_topics(settings)
            return 0
        except Exception as exc:
            logger.warning(
                "topic provisioning failed; retrying", extra={"attempt": attempt, "error": str(exc)}
            )
            time.sleep(delay)
    logger.error("could not provision topics")
    return 1


if __name__ == "__main__":
    sys.exit(main())

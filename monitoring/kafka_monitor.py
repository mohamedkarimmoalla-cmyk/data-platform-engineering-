"""Kafka log-end offsets and streaming consumer lag.

Spark's Kafka source does not commit offsets to a Kafka consumer group: the source of
truth for "what has been processed" is the query checkpoint, which the progress
listener exposes as ``endOffset``. Lag is therefore computed as::

    lag(partition) = log_end_offset(partition) - processed_end_offset(partition)
"""

from __future__ import annotations

import json
from typing import Any

OffsetMap = dict[str, dict[str, int]]


def parse_offsets(raw: Any) -> OffsetMap:
    """Normalise a Spark offset JSON (string or dict) into ``{topic: {partition: offset}}``."""
    if raw is None:
        return {}
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except json.JSONDecodeError:
            return {}
    if not isinstance(raw, dict):
        return {}
    return {
        topic: {str(p): int(o) for p, o in parts.items()}
        for topic, parts in raw.items()
        if isinstance(parts, dict)
    }


def compute_lag(log_end: OffsetMap, processed: OffsetMap) -> dict[str, Any]:
    """Per-topic and total lag. Partitions never processed count from offset 0."""
    per_topic: dict[str, int] = {}
    for topic, partitions in log_end.items():
        done = processed.get(topic, {})
        per_topic[topic] = sum(max(0, end - done.get(p, 0)) for p, end in partitions.items())
    return {"total": sum(per_topic.values()), "per_topic": per_topic}


def processed_offsets_from_progress(progress: dict[str, Any] | None) -> OffsetMap:
    if not progress:
        return {}
    merged: OffsetMap = {}
    for source in progress.get("sources", []):
        if "Kafka" not in str(source.get("description", "")):
            continue
        for topic, parts in parse_offsets(source.get("end_offset")).items():
            merged.setdefault(topic, {}).update(parts)
    return merged


def log_end_offsets(bootstrap_servers: str, topics: list[str], timeout: float = 5.0) -> OffsetMap:
    """High watermarks of every partition (requires a reachable broker)."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "reti-monitoring",
            "enable.auto.commit": False,
            "socket.timeout.ms": int(timeout * 1000),
        }
    )
    try:
        metadata = consumer.list_topics(timeout=timeout)
        result: OffsetMap = {}
        for topic in topics:
            if topic not in metadata.topics:
                continue
            result[topic] = {}
            for partition in metadata.topics[topic].partitions:
                _low, high = consumer.get_watermark_offsets(
                    TopicPartition(topic, partition), timeout=timeout, cached=False
                )
                result[topic][str(partition)] = int(high)
        return result
    finally:
        consumer.close()

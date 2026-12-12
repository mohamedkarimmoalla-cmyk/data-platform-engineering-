"""Kafka integration tests against a real broker (skipped if none is reachable).

Run inside Compose: ``docker compose --profile test run --rm tests``.
"""

from __future__ import annotations

import json
import os
import time
import uuid

import pytest

pytestmark = pytest.mark.kafka

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")


@pytest.fixture(scope="module")
def admin():
    kafka = pytest.importorskip("confluent_kafka.admin")
    client = kafka.AdminClient({"bootstrap.servers": BOOTSTRAP, "socket.timeout.ms": 3000})
    try:
        client.list_topics(timeout=5)
    except Exception:
        pytest.skip(f"no Kafka broker reachable at {BOOTSTRAP}")
    return client


@pytest.fixture()
def topic(admin):
    from confluent_kafka.admin import NewTopic

    name = f"test.{uuid.uuid4().hex[:10]}"
    admin.create_topics(
        [
            NewTopic(
                name,
                num_partitions=3,
                replication_factor=1,
                config={"message.timestamp.type": "LogAppendTime"},
            )
        ]
    )[name].result(timeout=30)
    yield name
    admin.delete_topics([name])[name].result(timeout=30)


def _consume_all(topic: str, expected: int) -> list:
    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": uuid.uuid4().hex,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([topic])
    messages: list = []
    deadline = time.monotonic() + 60
    try:
        while len(messages) < expected and time.monotonic() < deadline:
            batch = consumer.consume(num_messages=500, timeout=1.0)
            messages.extend(m for m in batch if m.error() is None)
    finally:
        consumer.close()
    return messages


def test_topic_provisioning_is_idempotent(admin) -> None:
    from config.settings import KafkaSettings
    from producers.topics import ensure_topics

    settings = KafkaSettings(
        bootstrap_servers=BOOTSTRAP, topic_prefix=f"it{uuid.uuid4().hex[:6]}", partitions=2
    )
    try:
        assert sorted(ensure_topics(settings)) == sorted(settings.topics)
        assert ensure_topics(settings) == []
        metadata = admin.list_topics(timeout=10)
        assert len(metadata.topics[settings.topics[0]].partitions) == 2
    finally:
        for future in admin.delete_topics(settings.topics).values():
            future.result(timeout=30)


def test_producer_delivers_with_acks_all_and_keys(topic) -> None:
    from config.settings import KafkaSettings
    from producers.generators import GeneratorConfig, MixedWorkloadGenerator
    from producers.kafka_producer import EventProducer

    producer = EventProducer(KafkaSettings(bootstrap_servers=BOOTSTRAP), client_id="it")
    generator = MixedWorkloadGenerator(config=GeneratorConfig(seed=1, run_id="it"))
    sent = {}
    for _ in range(300):
        _, record = generator.next()
        producer.send(topic, record.value, record.key)
        sent[record.event_id] = record.key
    assert producer.flush(30) == 0
    assert producer.stats.delivered == 300 and producer.stats.failed == 0

    messages = _consume_all(topic, 300)
    assert len(messages) == 300
    received = {json.loads(m.value())["event_id"]: m.key().decode() for m in messages}
    assert received == sent
    # same key -> same partition (per-source ordering)
    partitions_by_key: dict[str, set[int]] = {}
    for message in messages:
        partitions_by_key.setdefault(message.key().decode(), set()).add(message.partition())
    assert all(len(p) == 1 for p in partitions_by_key.values())


@pytest.mark.spark
def test_spark_reads_kafka_and_parses_events(spark, topic) -> None:
    from config.settings import KafkaSettings
    from producers.generators import GeneratorConfig, MixedWorkloadGenerator
    from producers.kafka_producer import EventProducer
    from streaming.transformations.parsing import decode_kafka_records, parse_events
    from streaming.transformations.validation import valid_events, with_validation

    producer = EventProducer(KafkaSettings(bootstrap_servers=BOOTSTRAP), client_id="it-spark")
    generator = MixedWorkloadGenerator(config=GeneratorConfig(seed=2, malformed_ratio=0.1))
    kinds = []
    for _ in range(400):
        _, record = generator.next()
        producer.send(topic, record.value, record.key)
        kinds.append(record.kind)
    assert producer.flush(30) == 0

    raw = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
    )
    validated = with_validation(parse_events(decode_kafka_records(raw)), 300)
    assert validated.count() == 400
    assert valid_events(validated).count() == kinds.count("valid")
    # LogAppendTime: the Kafka timestamp is the broker ingestion time
    assert raw.selectExpr("min(timestampType)").collect()[0][0] == 1

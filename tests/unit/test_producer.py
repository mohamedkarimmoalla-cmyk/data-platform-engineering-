"""Producer tests with an in-memory client implementing the confluent-kafka surface."""

from __future__ import annotations

from typing import Any

import pytest

from config.settings import KafkaSettings
from producers.kafka_producer import EventProducer, RateLimiter, build_producer_config
from producers.run import merge_summaries, parse_args


class FakeClient:
    """Mimics librdkafka: bounded local queue, deliveries reported on poll()."""

    def __init__(self, capacity: int = 10, fail_every: int = 0) -> None:
        self.capacity = capacity
        self.fail_every = fail_every
        self.queue: list[tuple[str, bytes, Any]] = []
        self.delivered: list[tuple[str, bytes]] = []
        self.sent = 0

    def produce(
        self, topic: str, value: bytes, key: str | None = None, on_delivery: Any = None
    ) -> None:
        if len(self.queue) >= self.capacity:
            raise BufferError("queue full")
        self.queue.append((topic, value, on_delivery))

    def poll(self, timeout: float = 0.0) -> int:
        served = 0
        while self.queue:
            topic, value, callback = self.queue.pop(0)
            self.sent += 1
            failed = self.fail_every and self.sent % self.fail_every == 0
            if not failed:
                self.delivered.append((topic, value))
            callback("KafkaError{code=_MSG_TIMED_OUT}" if failed else None, None)
            served += 1
        return served

    def flush(self, timeout: float = 0.0) -> int:
        self.poll()
        return len(self.queue)


def test_producer_config_enables_idempotence_with_acks_all() -> None:
    cfg = build_producer_config(KafkaSettings(acks="all"), "c1")
    assert cfg["enable.idempotence"] is True
    assert cfg["acks"] == "all"
    assert build_producer_config(KafkaSettings(acks="1"), "c1")["enable.idempotence"] is False


def test_send_applies_backpressure_when_queue_is_full() -> None:
    client = FakeClient(capacity=3)
    producer = EventProducer(KafkaSettings(), client=client)
    for i in range(10):
        producer.send("events.iot", f"m{i}".encode(), key="k")
    producer.flush()
    assert producer.stats.attempted == 10
    assert producer.stats.delivered == 10
    assert producer.stats.backpressure_waits > 0
    assert [v for _, v in client.delivered] == [f"m{i}".encode() for i in range(10)]


def test_delivery_failures_are_counted() -> None:
    client = FakeClient(capacity=100, fail_every=4)
    producer = EventProducer(KafkaSettings(), client=client)
    for i in range(20):
        producer.send("events.app", str(i).encode())
    producer.flush()
    assert producer.stats.failed == 5
    assert producer.stats.delivered == 15
    assert "MSG_TIMED_OUT" in producer.stats.last_error


def test_send_times_out_when_broker_never_drains() -> None:
    class StuckClient(FakeClient):
        def poll(self, timeout: float = 0.0) -> int:
            return 0

    ticks = iter(range(1000))
    producer = EventProducer(
        KafkaSettings(),
        client=StuckClient(capacity=1),
        max_block_seconds=3,
        clock=lambda: float(next(ticks)),
    )
    producer.send("t", b"1")
    with pytest.raises(TimeoutError):
        producer.send("t", b"2")


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


def test_rate_limiter_holds_the_target_rate() -> None:
    clock = FakeClock()
    limiter = RateLimiter(1000, clock=clock, sleep=clock.sleep)
    sent = 0
    while clock.now < 10:
        sent += limiter.acquire(max_batch=50)
    assert 9_950 <= sent <= 10_050


def test_rate_limiter_caps_catch_up_after_a_stall() -> None:
    clock = FakeClock()
    limiter = RateLimiter(100, clock=clock, sleep=clock.sleep)
    clock.now = 60.0  # producer stalled for a minute
    burst = limiter.acquire(max_batch=100_000)
    assert burst <= 100  # at most one second of traffic


def test_unlimited_rate() -> None:
    assert RateLimiter(0).acquire(max_batch=77) == 77
    with pytest.raises(ValueError):
        RateLimiter(-1)


def test_cli_validation() -> None:
    args = parse_args(["--scenarios", "iot,finance", "--rate", "10"])
    assert args.scenario_list == ["iot", "finance"]
    with pytest.raises(SystemExit):
        parse_args(["--scenarios", "iot,bogus"])
    with pytest.raises(SystemExit):
        parse_args(["--workers", "0"])


def test_merge_summaries() -> None:
    merged = merge_summaries(
        [
            {
                "worker": 0,
                "sent": 10,
                "valid": 9,
                "elapsed_s": 2.0,
                "achieved_rate": 5.0,
                "per_scenario": {"iot": 10},
            },
            {
                "worker": 1,
                "sent": 30,
                "valid": 30,
                "elapsed_s": 4.0,
                "achieved_rate": 7.5,
                "per_scenario": {"iot": 5, "app": 25},
            },
        ]
    )
    assert merged["sent"] == 40
    assert merged["valid"] == 39
    assert merged["per_scenario"] == {"iot": 15, "app": 25}
    assert merged["achieved_rate"] == 10.0

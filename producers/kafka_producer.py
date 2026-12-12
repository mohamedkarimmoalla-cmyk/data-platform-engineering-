"""Reliable Kafka producer wrapper built on librdkafka (confluent-kafka).

Reliability configuration:

* ``acks=all`` + ``enable.idempotence=true``: the broker de-duplicates producer retries,
  so a retried send never creates a duplicate record in the partition and per-partition
  ordering is preserved.
* Retries are performed by librdkafka until ``delivery.timeout.ms`` expires; delivery
  failures surface in the delivery callback and are counted.
* Local queue saturation (``BufferError``) is handled with bounded back-pressure waits.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass
from typing import Any, Protocol

from config.settings import KafkaSettings

logger = logging.getLogger(__name__)


class ProducerClient(Protocol):
    """Subset of ``confluent_kafka.Producer`` used by :class:`EventProducer`."""

    def produce(
        self,
        topic: str,
        value: bytes,
        key: str | None = ...,
        on_delivery: Any = ...,
    ) -> None: ...
    def poll(self, timeout: float = ...) -> int: ...
    def flush(self, timeout: float = ...) -> int: ...


@dataclass
class ProducerStats:
    attempted: int = 0
    delivered: int = 0
    failed: int = 0
    backpressure_waits: int = 0
    last_error: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


def build_producer_config(settings: KafkaSettings, client_id: str) -> dict[str, Any]:
    return {
        "bootstrap.servers": settings.bootstrap_servers,
        "client.id": client_id,
        "acks": settings.acks,
        "enable.idempotence": settings.acks in {"all", "-1"},
        "linger.ms": settings.linger_ms,
        "batch.size": settings.batch_size_bytes,
        "compression.type": settings.compression_type,
        "delivery.timeout.ms": settings.delivery_timeout_ms,
        "request.timeout.ms": settings.request_timeout_ms,
        "message.send.max.retries": settings.retries,
        "retry.backoff.ms": settings.retry_backoff_ms,
        "queue.buffering.max.messages": 500000,
        "queue.buffering.max.kbytes": 512 * 1024,
        "statistics.interval.ms": 0,
    }


class EventProducer:
    """Thin, testable wrapper adding back-pressure handling and delivery accounting."""

    def __init__(
        self,
        settings: KafkaSettings,
        client_id: str = "reti-producer",
        client: ProducerClient | None = None,
        max_block_seconds: float = 30.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if client is None:
            from confluent_kafka import Producer

            client = Producer(build_producer_config(settings, client_id))
        self.client = client
        self.stats = ProducerStats()
        self.max_block_seconds = max_block_seconds
        self._clock = clock
        self._last_error_log = 0.0

    def send(self, topic: str, value: bytes, key: str | None = None) -> None:
        """Enqueue one record, waiting (bounded) when the local queue is full."""
        deadline = self._clock() + self.max_block_seconds
        while True:
            try:
                self.client.produce(topic, value=value, key=key, on_delivery=self._on_delivery)
                self.stats.attempted += 1
                return
            except BufferError:
                self.stats.backpressure_waits += 1
                if self._clock() >= deadline:
                    raise TimeoutError(
                        f"Producer queue full for more than {self.max_block_seconds}s"
                    ) from None
                self.client.poll(0.05)

    def _on_delivery(self, err: Any, msg: Any) -> None:
        if err is None:
            self.stats.delivered += 1
            return
        self.stats.failed += 1
        self.stats.last_error = str(err)
        now = self._clock()
        if now - self._last_error_log > 5.0:  # rate-limit error logs
            self._last_error_log = now
            logger.error(
                "delivery failed", extra={"error": str(err), "failed_total": self.stats.failed}
            )

    def poll(self, timeout: float = 0.0) -> int:
        return self.client.poll(timeout)

    def flush(self, timeout: float = 30.0) -> int:
        """Wait for outstanding deliveries; returns the number still undelivered."""
        remaining = self.client.flush(timeout)
        if remaining:
            logger.warning("flush timed out", extra={"undelivered": remaining})
        return remaining


class RateLimiter:
    """Token-bucket style pacing that keeps a long-run average rate.

    ``acquire`` returns how many events may be sent *now*; it sleeps when the caller is
    ahead of schedule. Catch-up after a stall is capped at one second of traffic so a
    pause does not produce an unbounded burst.
    """

    def __init__(
        self,
        rate: float,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if rate < 0:
            raise ValueError("rate must be >= 0 (0 = unlimited)")
        self.rate = rate
        self._clock = clock
        self._sleep = sleep
        self._start = clock()
        self.issued = 0

    def acquire(self, max_batch: int = 1000) -> int:
        if self.rate == 0:
            self.issued += max_batch
            return max_batch
        while True:
            elapsed = self._clock() - self._start
            due = int(elapsed * self.rate)
            if due - self.issued > self.rate:  # cap catch-up at one second of traffic
                self.issued = due - int(self.rate)
            allowed = due - self.issued
            if allowed > 0:
                granted = min(allowed, max_batch)
                self.issued += granted
                return granted
            wait = (self.issued + 1) / self.rate - elapsed
            self._sleep(max(0.0005, min(wait, 0.01)))

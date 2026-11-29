"""Condense Kafka streaming client with failure handling and exponential reconnection."""

from __future__ import annotations

import logging
import threading
import time
from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Any, Protocol

from shared.evision_core.config import AppConfig

log = logging.getLogger("evision.streaming")


@dataclass(frozen=True)
class ReceivedRecord:
    """Transport-agnostic message envelope from Kafka or memory queue."""

    topic: str
    partition: int
    offset: int
    key: str | None
    value: bytes
    raw_handle: Any = None


class EventTransport(Protocol):
    """Contract shared between live Condense Kafka transport and test doubles."""

    @property
    def connection_status(self) -> str: ...
    @property
    def last_error(self) -> str | None: ...
    @property
    def reconnect_count(self) -> int: ...
    def produce_bytes(self, topic: str, key: str | None, payload: bytes, best_effort: bool = False) -> bool: ...
    def subscribe(self, topics: list[str], group_id: str) -> None: ...
    def poll_record(self, timeout_sec: float = 0.5) -> ReceivedRecord | None: ...
    def commit(self, record: ReceivedRecord) -> None: ...
    def close(self) -> None: ...


class InMemoryTransport:
    """Thread-safe in-memory topic transport for hermetic unit and pipeline tests."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._topics: dict[str, deque[ReceivedRecord]] = defaultdict(deque)
        self._subscribed: list[str] = []
        self._offsets: dict[str, int] = defaultdict(int)
        self.committed: list[tuple[str, int, int]] = []
        self._connection_status = "connected"
        self._last_error: str | None = None
        self._reconnect_count = 0

    @property
    def connection_status(self) -> str:
        return self._connection_status

    @property
    def last_error(self) -> str | None:
        return self._last_error

    @property
    def reconnect_count(self) -> int:
        return self._reconnect_count

    def produce_bytes(self, topic: str, key: str | None, payload: bytes, best_effort: bool = False) -> bool:
        with self._lock:
            off = self._offsets[topic]
            self._offsets[topic] = off + 1
            self._topics[topic].append(
                ReceivedRecord(topic=topic, partition=0, offset=off, key=key, value=payload)
            )
        return True

    def subscribe(self, topics: list[str], group_id: str) -> None:
        with self._lock:
            self._subscribed = list(topics)
            self._connection_status = "connected"

    def poll_record(self, timeout_sec: float = 0.5) -> ReceivedRecord | None:
        with self._lock:
            for t in self._subscribed:
                if self._topics[t]:
                    return self._topics[t].popleft()
        return None

    def drain_topic(self, topic: str) -> list[ReceivedRecord]:
        with self._lock:
            items = list(self._topics[topic])
            self._topics[topic].clear()
            return items

    def commit(self, record: ReceivedRecord) -> None:
        with self._lock:
            self.committed.append((record.topic, record.partition, record.offset))

    def close(self) -> None:
        self._connection_status = "disconnected"


class KafkaTransport:
    """Confluent-Kafka SASL/SCRAM client with reconnect backoff and manual commit."""

    def __init__(self, config: AppConfig, client_factory: Any = None) -> None:
        self._config = config
        self._lock = threading.Lock()
        self._connection_status = "initializing"
        self._last_error: str | None = None
        self._reconnect_count = 0
        self._topics: list[str] = []
        self._group_id: str | None = None
        self._consecutive_poll_errors = 0
        self._non_retriable_topics: set[str] = set()

        if client_factory is None:
            from confluent_kafka import Consumer, Producer  # type: ignore

            self._make_producer = lambda cfg: Producer(cfg)
            self._make_consumer = lambda cfg: Consumer(cfg)
        else:
            self._make_producer = client_factory.make_producer
            self._make_consumer = client_factory.make_consumer

        self._producer: Any = self._make_producer(config.base_kafka_config())
        self._consumer: Any = None
        self._connection_status = "connected"

    @property
    def connection_status(self) -> str:
        with self._lock:
            return self._connection_status

    @property
    def last_error(self) -> str | None:
        with self._lock:
            return self._last_error

    @property
    def reconnect_count(self) -> int:
        with self._lock:
            return self._reconnect_count

    def _backoff_delay(self, attempt: int) -> float:
        return min(
            self._config.reconnect_max_delay_sec,
            self._config.reconnect_base_delay_sec * (2 ** max(0, attempt - 1)),
        )

    def _reconnect_producer(self, attempt: int) -> None:
        with self._lock:
            self._connection_status = "reconnecting"
            self._reconnect_count += 1
        delay = self._backoff_delay(attempt)
        log.warning("Reconnecting Kafka producer in %.2fs (attempt=%d)", delay, attempt)
        time.sleep(delay)
        self._producer = self._make_producer(self._config.base_kafka_config())

    def _reconnect_consumer(self, attempt: int) -> None:
        with self._lock:
            self._connection_status = "reconnecting"
            self._reconnect_count += 1
        delay = self._backoff_delay(attempt)
        log.warning("Reconnecting Kafka consumer in %.2fs (attempt=%d)", delay, attempt)
        time.sleep(delay)
        if self._consumer is not None:
            try:
                self._consumer.close()
            except Exception:
                pass
            self._consumer = None
        if self._group_id and self._topics:
            self._open_consumer(self._topics, self._group_id)

    def _open_consumer(self, topics: list[str], group_id: str) -> None:
        cfg = {
            **self._config.base_kafka_config(),
            "group.id": group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": self._config.kafka_auto_offset_reset,
        }
        consumer = self._make_consumer(cfg)
        consumer.subscribe(topics)
        self._consumer = consumer
        with self._lock:
            self._connection_status = "connected"

    def produce_bytes(self, topic: str, key: str | None, payload: bytes, best_effort: bool = False) -> bool:
        if best_effort and topic in self._non_retriable_topics:
            return False
        encoded_key = key.encode("utf-8") if key is not None else None
        for attempt in (1, 2):
            delivery: dict[str, Any] = {"done": False, "err": None}

            def _on_delivery(err: Any, _msg: Any) -> None:
                delivery["done"] = True
                delivery["err"] = str(err) if err is not None else None

            try:
                self._producer.produce(topic=topic, key=encoded_key, value=payload, on_delivery=_on_delivery)
                remaining = self._producer.flush(timeout=10.0)
                if remaining == 0 and delivery["err"] is None:
                    with self._lock:
                        self._connection_status = "connected"
                        self._last_error = None
                    return True
                err_msg = delivery["err"] or f"Flush timed out ({remaining} pending)"
            except Exception as exc:
                err_msg = str(exc)

            is_topic_policy_err = (
                "UNKNOWN_TOPIC_OR_PART" in err_msg or "TOPIC_AUTHORIZATION_FAILED" in err_msg
            )
            if best_effort and is_topic_policy_err:
                self._non_retriable_topics.add(topic)
                log.warning("Disabling optional downstream topic %s (non-retriable broker response: %s)", topic, err_msg)
                return False

            with self._lock:
                self._last_error = err_msg
                self._connection_status = "reconnecting" if attempt == 1 else "disconnected"
            log.error("Kafka produce failed (topic=%s, attempt=%d): %s", topic, attempt, err_msg)
            if attempt == 1:
                try:
                    self._reconnect_producer(attempt)
                except Exception as exc:
                    with self._lock:
                        self._last_error = str(exc)
                        self._connection_status = "disconnected"
                    return False
        return False

    def subscribe(self, topics: list[str], group_id: str) -> None:
        self._topics = list(topics)
        self._group_id = group_id
        if self._consumer is not None:
            self._consumer.close()
        self._open_consumer(self._topics, group_id)

    def poll_record(self, timeout_sec: float = 0.5) -> ReceivedRecord | None:
        if self._consumer is None:
            return None
        try:
            msg = self._consumer.poll(timeout=timeout_sec)
        except Exception as exc:
            with self._lock:
                self._last_error = str(exc)
            log.error("Kafka consumer poll exception: %s", exc)
            self._reconnect_consumer(1)
            return None

        if msg is None:
            return None
        if msg.error():
            err_str = str(msg.error())
            if "PARTITION_EOF" not in err_str:
                should_reconnect = False
                with self._lock:
                    self._last_error = err_str
                    if "UNKNOWN_TOPIC_OR_PART" in err_str or "TRANSPORT" in err_str or "TIMED_OUT" in err_str or "BROKER" in err_str:
                        self._connection_status = "reconnecting"
                        self._consecutive_poll_errors += 1
                        if self._consecutive_poll_errors >= 3:
                            self._consecutive_poll_errors = 0
                            should_reconnect = True
                log.warning("Kafka consumer notice: %s", err_str)
                if should_reconnect:
                    self._reconnect_consumer(1)
            return None

        with self._lock:
            self._connection_status = "connected"
            self._last_error = None
            self._consecutive_poll_errors = 0
        raw_key = msg.key()
        key_str = raw_key.decode("utf-8", errors="replace") if raw_key is not None else None
        val = msg.value()
        return ReceivedRecord(
            topic=msg.topic(),
            partition=msg.partition(),
            offset=msg.offset(),
            key=key_str,
            value=val if isinstance(val, (bytes, bytearray)) else b"",
            raw_handle=msg,
        )

    def commit(self, record: ReceivedRecord) -> None:
        if self._consumer is not None and record.raw_handle is not None:
            try:
                self._consumer.commit(message=record.raw_handle, asynchronous=False)
            except Exception as exc:
                with self._lock:
                    self._last_error = str(exc)
                log.warning("Kafka commit failed: %s", exc)

    def close(self) -> None:
        try:
            if self._producer is not None:
                self._producer.flush(timeout=5.0)
        finally:
            if self._consumer is not None:
                self._consumer.close()
                self._consumer = None
            with self._lock:
                self._connection_status = "disconnected"

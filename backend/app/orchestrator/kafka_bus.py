"""Kafka KRaft Event Bus Orchestration with Hardened Producer, Consumer, and In-Memory Fallback."""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from typing import Any, Literal

from pydantic import ValidationError

from app.schemas.umkm import RawUmkmDocument

logger = logging.getLogger(__name__)
WIB = timezone(timedelta(hours=7))


class KafkaDeliveryError(RuntimeError):
    """Raised when Kafka message delivery or flush confirmation fails."""


class KafkaConsumeError(RuntimeError):
    """Raised when Kafka consumer encounters a broker or processing error."""


def _default_producer_factory(config: dict[str, Any]) -> Any:
    from confluent_kafka import Producer

    return Producer(config)


def _default_consumer_factory(config: dict[str, Any]) -> Any:
    from confluent_kafka import Consumer

    return Consumer(config)


class EventBusOrchestrator:
    """Routes micro-batch raw events through Kafka KRaft (Producer + Consumer) or local async queue."""

    def __init__(
        self,
        bootstrap_servers: str,
        topic_raw: str,
        kafka_enabled: bool = False,
        group_id: str = "umkm-etl-orchestrator",
        flush_timeout_seconds: float = 3.0,
        poll_timeout_seconds: float = 0.5,
        max_empty_polls: int = 3,
        probe_timeout_seconds: float = 1.5,
        assignment_timeout_seconds: float = 15.0,
        producer_factory: Callable[[dict[str, Any]], Any] | None = None,
        consumer_factory: Callable[[dict[str, Any]], Any] | None = None,
    ) -> None:
        if not bootstrap_servers or not bootstrap_servers.strip():
            raise ValueError("bootstrap_servers must be a non-empty string")
        if not topic_raw or not topic_raw.strip():
            raise ValueError("topic_raw must be a non-empty string")
        if not group_id or not group_id.strip():
            raise ValueError("group_id must be a non-empty string")
        if flush_timeout_seconds <= 0:
            raise ValueError("flush_timeout_seconds must be > 0")
        if poll_timeout_seconds <= 0:
            raise ValueError("poll_timeout_seconds must be > 0")
        if max_empty_polls < 1:
            raise ValueError("max_empty_polls must be >= 1")
        if probe_timeout_seconds <= 0:
            raise ValueError("probe_timeout_seconds must be > 0")
        if assignment_timeout_seconds <= 0:
            raise ValueError("assignment_timeout_seconds must be > 0")

        self.bootstrap_servers = bootstrap_servers
        self.topic_raw = topic_raw
        self.kafka_enabled = kafka_enabled
        self.group_id = group_id
        self.flush_timeout_seconds = flush_timeout_seconds
        self.poll_timeout_seconds = poll_timeout_seconds
        self.max_empty_polls = max_empty_polls
        self.probe_timeout_seconds = probe_timeout_seconds
        self.assignment_timeout_seconds = assignment_timeout_seconds
        self._producer_factory = producer_factory or _default_producer_factory
        self._consumer_factory = consumer_factory or _default_consumer_factory

        self.mode: Literal["kafka_kraft", "in_memory_bus"] = "in_memory_bus"
        self.events_published = 0
        self.events_consumed = 0
        self.poison_pill_count = 0
        self.last_poison_pills: list[str] = []
        self.last_error: str | None = None
        self.last_event_at: datetime | None = None
        self._local_queue: asyncio.Queue[RawUmkmDocument] = asyncio.Queue()
        self._shutdown_event = threading.Event()
        self._topic_ensured = False

    def build_producer_config(self) -> dict[str, Any]:
        """Build Kafka Producer configuration with idempotence and acks=all."""
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "enable.idempotence": True,
            "acks": "all",
            "retries": 3,
            "socket.timeout.ms": int(self.probe_timeout_seconds * 1000),
        }

    def build_consumer_config(self) -> dict[str, Any]:
        """Build Kafka Consumer configuration with explicit group.id and manual commits."""
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "group.id": self.group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }

    def shutdown(self) -> None:
        """Signal any active consumer polling loop to stop cleanly."""
        self._shutdown_event.set()

    def reset_shutdown(self) -> None:
        """Clear shutdown signal so consumer polling can resume."""
        self._shutdown_event.clear()

    def probe_broker(self) -> tuple[bool, str]:
        """Synchronously probe Kafka broker metadata; safe when disabled."""
        if not self.kafka_enabled:
            self.mode = "in_memory_bus"
            self.last_error = None
            return True, "In-Memory Async Event Bus aktif (simulasi topic umkm.raw.events)"
        try:
            producer = self._producer_factory(
                {
                    "bootstrap.servers": self.bootstrap_servers,
                    "socket.timeout.ms": int(self.probe_timeout_seconds * 1000),
                }
            )
            md = producer.list_topics(timeout=self.probe_timeout_seconds)
            self.mode = "kafka_kraft"
            self.last_error = None
            return True, f"Kafka KRaft terhubung ({len(md.topics)} topics)"
        except Exception as exc:
            logger.warning("Kafka KRaft unreachable, using async fallback: %s", exc)
            self.mode = "in_memory_bus"
            self.last_error = f"{type(exc).__name__}: {exc}"
            return False, (
                f"Kafka KRaft tidak terjangkau ({type(exc).__name__}), memakai In-Memory Bus"
            )

    async def async_probe_broker(
        self, timeout_seconds: float | None = None
    ) -> tuple[bool, str]:
        """Non-blocking broker probe executed off the asyncio event loop with wall-clock guard."""
        if not self.kafka_enabled:
            self.mode = "in_memory_bus"
            self.last_error = None
            return True, "In-Memory Async Event Bus aktif (simulasi topic umkm.raw.events)"

        effective_timeout = (
            timeout_seconds
            if timeout_seconds is not None
            else self.probe_timeout_seconds + 1.0
        )
        try:
            return await asyncio.wait_for(
                asyncio.to_thread(self.probe_broker), timeout=effective_timeout
            )
        except (asyncio.TimeoutError, TimeoutError):
            self.mode = "in_memory_bus"
            self.last_error = "ProbeTimeout"
            logger.warning(
                "Kafka KRaft probe timed out after %.2fs", effective_timeout
            )
            return False, "Kafka KRaft probe timeout, memakai In-Memory Bus"

    def _ensure_topic_sync(self) -> None:
        if self._topic_ensured or self._producer_factory is not _default_producer_factory:
            return
        try:
            from confluent_kafka.admin import AdminClient, NewTopic

            admin = AdminClient({"bootstrap.servers": self.bootstrap_servers})
            md = admin.list_topics(timeout=self.probe_timeout_seconds)
            if self.topic_raw not in md.topics:
                fs = admin.create_topics(
                    [NewTopic(self.topic_raw, num_partitions=1, replication_factor=1)]
                )
                for fut in fs.values():
                    try:
                        fut.result(timeout=3.0)
                    except Exception:
                        pass
            self._topic_ensured = True
        except Exception:
            pass

    def _publish_kafka_sync(self, docs: list[RawUmkmDocument]) -> int:
        """Publish documents to Kafka with delivery callback verification and flush validation."""
        if not docs:
            return 0

        self._ensure_topic_sync()
        producer = self._producer_factory(self.build_producer_config())
        delivered_count = 0
        delivery_errors: list[str] = []

        def on_delivery(err: Any, msg: Any) -> None:
            nonlocal delivered_count
            if err is not None:
                delivery_errors.append(str(err))
            else:
                delivered_count += 1

        for doc in docs:
            key = doc.source_id.encode("utf-8")
            payload = json.dumps(
                doc.model_dump(by_alias=True, mode="json")
            ).encode("utf-8")
            producer.produce(
                self.topic_raw,
                key=key,
                value=payload,
                on_delivery=on_delivery,
            )

        remaining = producer.flush(timeout=self.flush_timeout_seconds)

        if delivery_errors:
            msg = "; ".join(delivery_errors)
            self.last_error = msg
            raise KafkaDeliveryError(f"Kafka delivery failed: {msg}")
        if remaining is not None and remaining > 0:
            msg = f"{remaining} message(s) remained undelivered after flush({self.flush_timeout_seconds}s)"
            self.last_error = msg
            raise KafkaDeliveryError(msg)
        if delivered_count != len(docs):
            msg = (
                f"Expected {len(docs)} delivery acknowledgments, received {delivered_count}"
            )
            self.last_error = msg
            raise KafkaDeliveryError(msg)

        self.last_error = None
        return delivered_count

    @staticmethod
    def _is_partition_eof(err: Any) -> bool:
        code_attr = getattr(err, "code", None)
        if callable(code_attr):
            code = code_attr()
            if code == -191 or "PARTITION_EOF" in str(err):
                return True
        return "PARTITION_EOF" in str(err)

    def consume_messages_sync(
        self,
        expected_count: int | None = None,
        message_handler: Callable[[RawUmkmDocument], Any] | None = None,
        commit_poison_pills: bool = False,
    ) -> list[RawUmkmDocument]:
        """Consume, validate, process, and manually commit messages from Kafka."""
        consumer = self._consumer_factory(self.build_consumer_config())
        consumed: list[RawUmkmDocument] = []
        empty_polls = 0

        try:
            consumer.subscribe([self.topic_raw])
            assignment_fn = getattr(consumer, "assignment", None)
            assigned = not callable(assignment_fn)
            assignment_deadline = time.monotonic() + self.assignment_timeout_seconds
            while not self._shutdown_event.is_set():
                if expected_count is not None and len(consumed) >= expected_count:
                    break
                if empty_polls >= self.max_empty_polls:
                    break

                msg = consumer.poll(timeout=self.poll_timeout_seconds)
                if msg is None:
                    if not assigned:
                        if callable(assignment_fn) and assignment_fn():
                            assigned = True
                            continue
                        if time.monotonic() < assignment_deadline:
                            continue
                    empty_polls += 1
                    continue

                assigned = True
                empty_polls = 0
                err = msg.error()
                if err is not None:
                    if self._is_partition_eof(err):
                        continue
                    self.last_error = str(err)
                    raise KafkaConsumeError(f"Kafka consumer error: {err}")

                raw_value = msg.value()
                try:
                    if isinstance(raw_value, bytes):
                        raw_text = raw_value.decode("utf-8")
                    elif isinstance(raw_value, str):
                        raw_text = raw_value
                    else:
                        raise ValueError(f"Unsupported message value type: {type(raw_value).__name__}")
                    doc = RawUmkmDocument.model_validate_json(raw_text)
                except (UnicodeDecodeError, ValidationError, ValueError) as exc:
                    self.poison_pill_count += 1
                    err_summary = f"{type(exc).__name__}: {exc}"
                    self.last_poison_pills.append(err_summary)
                    logger.error(
                        "Poison pill detected on topic %s (not committed=%s): %s",
                        self.topic_raw,
                        not commit_poison_pills,
                        err_summary,
                    )
                    if commit_poison_pills:
                        consumer.commit(message=msg, asynchronous=False)
                    continue

                if message_handler is not None:
                    message_handler(doc)

                consumer.commit(message=msg, asynchronous=False)
                consumed.append(doc)
        finally:
            close_fn = getattr(consumer, "close", None)
            if callable(close_fn):
                close_fn()

        return consumed

    async def publish_and_consume_batch(
        self, docs: list[RawUmkmDocument]
    ) -> list[RawUmkmDocument]:
        """Publish extracted raw events and consume them via Kafka KRaft or in-memory fallback."""
        if not docs:
            return []

        if not self.kafka_enabled:
            self.mode = "in_memory_bus"
            for doc in docs:
                await self._local_queue.put(doc)
                self.events_published += 1

            consumed: list[RawUmkmDocument] = []
            while not self._local_queue.empty():
                item = await self._local_queue.get()
                consumed.append(item)
                self.events_consumed += 1
                self._local_queue.task_done()

            self.last_event_at = datetime.now(WIB)
            return consumed

        if self.mode != "kafka_kraft":
            ok, msg = await self.async_probe_broker()
            if not ok:
                raise KafkaDeliveryError(msg)

        try:
            delivered = await asyncio.to_thread(self._publish_kafka_sync, docs)
            self.events_published += delivered
            consumed_docs = await asyncio.to_thread(
                self.consume_messages_sync, len(docs)
            )
            self.events_consumed += len(consumed_docs)
            self.last_event_at = datetime.now(WIB)
            return consumed_docs
        except (KafkaDeliveryError, KafkaConsumeError):
            self.mode = "in_memory_bus"
            raise
        except Exception as exc:
            self.mode = "in_memory_bus"
            self.last_error = f"{type(exc).__name__}: {exc}"
            raise KafkaConsumeError(f"Kafka batch failure: {exc}") from exc

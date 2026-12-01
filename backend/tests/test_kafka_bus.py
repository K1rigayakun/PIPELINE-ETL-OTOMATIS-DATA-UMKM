"""Offline unit & integration tests for Stage 10A — Hardened Kafka Producer, Consumer, and Health."""

from __future__ import annotations

import asyncio
import time
from collections import deque
from datetime import datetime, timezone
from typing import Any

import pytest
from fastapi.testclient import TestClient

from app.core.config import Settings
from app.core.container import build_container
from app.main import create_app
from app.orchestrator.kafka_bus import (
    EventBusOrchestrator,
    KafkaConsumeError,
    KafkaDeliveryError,
)
from app.schemas.umkm import RawUmkmDocument


def _make_doc(
    source_id: str = "kki:golu-rade",
    batch_id: str = "BATCH-01",
    nama_usaha: str = "Golu Rade",
) -> RawUmkmDocument:
    now = datetime(2026, 12, 2, 5, 0, tzinfo=timezone.utc)
    return RawUmkmDocument(
        _id=f"{batch_id}:{source_id}",
        source_id=source_id,
        source_name="Bank Indonesia - Karya Kreatif Indonesia",
        source_url="https://www.karyakreatifindonesia.co.id/umkm/golu-rade",
        batch_id=batch_id,
        extracted_at=now,
        raw_payload={"nama_usaha": nama_usaha},
    )


class _FakeMetadata:
    def __init__(self, topics: dict[str, Any] | None = None) -> None:
        self.topics = topics if topics is not None else {"umkm.raw.events": object()}


class _FakeMessage:
    def __init__(
        self,
        value: bytes | str | None,
        key: bytes | None = None,
        err: Any = None,
        offset: int = 0,
    ) -> None:
        self._value = value
        self._key = key
        self._err = err
        self._offset = offset

    def value(self) -> bytes | str | None:
        return self._value

    def key(self) -> bytes | None:
        return self._key

    def error(self) -> Any:
        return self._err


class _FakeProducer:
    def __init__(
        self,
        config: dict[str, Any],
        broker_buffer: deque[_FakeMessage] | None = None,
        *,
        delivery_err: str | None = None,
        flush_remaining: int = 0,
        skip_callbacks: bool = False,
        probe_error: BaseException | None = None,
        probe_sleep: float = 0.0,
    ) -> None:
        self.config = config
        self.broker_buffer = broker_buffer if broker_buffer is not None else deque()
        self.delivery_err = delivery_err
        self.flush_remaining = flush_remaining
        self.skip_callbacks = skip_callbacks
        self.probe_error = probe_error
        self.probe_sleep = probe_sleep
        self.produced: list[tuple[str, bytes | None, bytes | None, Any]] = []

    def list_topics(self, timeout: float = 1.5) -> _FakeMetadata:
        del timeout
        if self.probe_sleep > 0:
            time.sleep(self.probe_sleep)
        if self.probe_error is not None:
            raise self.probe_error
        return _FakeMetadata()

    def produce(
        self,
        topic: str,
        key: bytes | None = None,
        value: bytes | None = None,
        on_delivery: Any = None,
    ) -> None:
        self.produced.append((topic, key, value, on_delivery))

    def flush(self, timeout: float = 3.0) -> int:
        del timeout
        for idx, (_, key, value, cb) in enumerate(self.produced):
            if self.delivery_err is None and not self.skip_callbacks:
                self.broker_buffer.append(
                    _FakeMessage(value=value, key=key, offset=idx)
                )
            if not self.skip_callbacks and cb is not None:
                cb(self.delivery_err, _FakeMessage(value=value, key=key, offset=idx))
        return self.flush_remaining


class _FakeConsumer:
    def __init__(
        self,
        config: dict[str, Any],
        broker_buffer: deque[_FakeMessage],
        *,
        on_poll: Any = None,
    ) -> None:
        self.config = config
        self.broker_buffer = broker_buffer
        self.on_poll = on_poll
        self.subscribed_topics: list[str] = []
        self.committed_offsets: list[int] = []
        self.closed = False

    def subscribe(self, topics: list[str]) -> None:
        self.subscribed_topics = list(topics)

    def poll(self, timeout: float = 0.5) -> _FakeMessage | None:
        del timeout
        if self.on_poll is not None:
            self.on_poll()
        if self.broker_buffer:
            return self.broker_buffer.popleft()
        return None

    def commit(self, message: _FakeMessage | None = None, asynchronous: bool = False) -> None:
        del asynchronous
        if message is not None:
            self.committed_offsets.append(message._offset)

    def close(self) -> None:
        self.closed = True


# ---------------------------------------------------------------------------
# 1. PRODUCER TESTS
# ---------------------------------------------------------------------------


def test_producer_config_includes_idempotence_acks_and_retries() -> None:
    bus = EventBusOrchestrator("localhost:9092", "umkm.raw.events", kafka_enabled=True)
    cfg = bus.build_producer_config()
    assert cfg["bootstrap.servers"] == "localhost:9092"
    assert cfg["enable.idempotence"] is True
    assert cfg["acks"] == "all"
    assert cfg["retries"] == 3


def test_producer_successful_publish_with_delivery_callback() -> None:
    broker_buffer: deque[_FakeMessage] = deque()
    producers: list[_FakeProducer] = []

    def p_factory(cfg: dict[str, Any]) -> _FakeProducer:
        p = _FakeProducer(cfg, broker_buffer=broker_buffer)
        producers.append(p)
        return p

    bus = EventBusOrchestrator(
        "localhost:9092",
        "umkm.raw.events",
        kafka_enabled=True,
        producer_factory=p_factory,
    )
    docs = [_make_doc("kki:1"), _make_doc("kki:2")]
    delivered = bus._publish_kafka_sync(docs)

    assert delivered == 2
    assert len(broker_buffer) == 2
    assert producers[0].produced[0][1] == b"kki:1"
    validated = RawUmkmDocument.model_validate_json(broker_buffer[0].value().decode("utf-8"))
    assert validated.id == "BATCH-01:kki:1"


def test_producer_delivery_callback_failure_raises() -> None:
    bus = EventBusOrchestrator(
        "localhost:9092",
        "umkm.raw.events",
        kafka_enabled=True,
        producer_factory=lambda cfg: _FakeProducer(cfg, delivery_err="Broker: Message rejected"),
    )
    with pytest.raises(KafkaDeliveryError, match="Broker: Message rejected"):
        bus._publish_kafka_sync([_make_doc()])


def test_producer_flush_remaining_timeout_raises() -> None:
    bus = EventBusOrchestrator(
        "localhost:9092",
        "umkm.raw.events",
        kafka_enabled=True,
        producer_factory=lambda cfg: _FakeProducer(
            cfg, flush_remaining=1, skip_callbacks=True
        ),
    )
    with pytest.raises(KafkaDeliveryError, match="remained undelivered"):
        bus._publish_kafka_sync([_make_doc()])


def test_producer_serialization_failure_raises() -> None:
    bus = EventBusOrchestrator(
        "localhost:9092",
        "umkm.raw.events",
        kafka_enabled=True,
        producer_factory=lambda cfg: _FakeProducer(cfg),
    )
    doc = _make_doc()
    doc.raw_payload["unserializable"] = object()
    with pytest.raises((TypeError, ValueError)):
        bus._publish_kafka_sync([doc])


@pytest.mark.asyncio
async def test_producer_disabled_uses_in_memory_fallback_without_producer() -> None:
    called = False

    def fail_if_called(cfg: dict[str, Any]) -> Any:
        del cfg
        nonlocal called
        called = True
        return _FakeProducer({})

    bus = EventBusOrchestrator(
        "localhost:9092",
        "umkm.raw.events",
        kafka_enabled=False,
        producer_factory=fail_if_called,
    )
    docs = [_make_doc()]
    result = await bus.publish_and_consume_batch(docs)

    assert called is False
    assert bus.mode == "in_memory_bus"
    assert len(result) == 1
    assert bus.events_published == 1
    assert bus.events_consumed == 1


# ---------------------------------------------------------------------------
# 2. CONSUMER TESTS
# ---------------------------------------------------------------------------


def test_consumer_config_uses_group_id_and_manual_commit() -> None:
    bus = EventBusOrchestrator(
        "localhost:9092",
        "umkm.raw.events",
        kafka_enabled=True,
        group_id="custom-group-id",
    )
    cfg = bus.build_consumer_config()
    assert cfg["group.id"] == "custom-group-id"
    assert cfg["enable.auto.commit"] is False

    container = build_container(
        Settings(
            storage_mode="sandbox",
            etl_scheduler_enabled=False,
            kafka_group_id="team-group-01",
        )
    )
    assert container.bus.group_id == "team-group-01"


def test_consumer_deserializes_valid_messages_and_commits_offsets() -> None:
    doc = _make_doc()
    raw_bytes = doc.model_dump_json(by_alias=True).encode("utf-8")
    buf = deque([_FakeMessage(value=raw_bytes, key=b"kki:golu-rade", offset=7)])
    consumers: list[_FakeConsumer] = []

    def c_factory(cfg: dict[str, Any]) -> _FakeConsumer:
        c = _FakeConsumer(cfg, buf)
        consumers.append(c)
        return c

    bus = EventBusOrchestrator(
        "localhost:9092",
        "umkm.raw.events",
        kafka_enabled=True,
        consumer_factory=c_factory,
    )
    consumed = bus.consume_messages_sync(expected_count=1)

    assert len(consumed) == 1
    assert consumed[0].id == doc.id
    assert consumed[0].source_id == "kki:golu-rade"
    assert consumers[0].subscribed_topics == ["umkm.raw.events"]
    assert consumers[0].committed_offsets == [7]
    assert consumers[0].closed is True


def test_consumer_handles_invalid_payload_and_poison_pill_without_committing() -> None:
    valid_doc = _make_doc("kki:valid")
    buf = deque(
        [
            _FakeMessage(value=b"{not-valid-json", offset=0),
            _FakeMessage(value=b'{"_id": "only-id"}', offset=1),
            _FakeMessage(value=valid_doc.model_dump_json(by_alias=True).encode("utf-8"), offset=2),
        ]
    )
    consumers: list[_FakeConsumer] = []

    def c_factory(cfg: dict[str, Any]) -> _FakeConsumer:
        c = _FakeConsumer(cfg, buf)
        consumers.append(c)
        return c

    bus = EventBusOrchestrator(
        "localhost:9092",
        "umkm.raw.events",
        kafka_enabled=True,
        max_empty_polls=1,
        consumer_factory=c_factory,
    )
    consumed = bus.consume_messages_sync()

    assert [d.source_id for d in consumed] == ["kki:valid"]
    assert bus.poison_pill_count == 2
    assert len(bus.last_poison_pills) == 2
    # Poison pill offsets (0, 1) are NOT committed; only valid offset 2 is committed
    assert consumers[0].committed_offsets == [2]
    assert consumers[0].closed is True


def test_consumer_does_not_commit_offset_when_processing_fails() -> None:
    doc = _make_doc()
    buf = deque(
        [_FakeMessage(value=doc.model_dump_json(by_alias=True).encode("utf-8"), offset=42)]
    )
    consumers: list[_FakeConsumer] = []

    def c_factory(cfg: dict[str, Any]) -> _FakeConsumer:
        c = _FakeConsumer(cfg, buf)
        consumers.append(c)
        return c

    bus = EventBusOrchestrator(
        "localhost:9092",
        "umkm.raw.events",
        kafka_enabled=True,
        consumer_factory=c_factory,
    )

    def failing_handler(item: RawUmkmDocument) -> None:
        del item
        raise RuntimeError("downstream transform failed")

    with pytest.raises(RuntimeError, match="downstream transform failed"):
        bus.consume_messages_sync(expected_count=1, message_handler=failing_handler)

    assert consumers[0].committed_offsets == []
    assert consumers[0].closed is True


def test_consumer_shutdown_stops_polling_and_closes_cleanly() -> None:
    buf: deque[_FakeMessage] = deque()
    consumers: list[_FakeConsumer] = []

    bus = EventBusOrchestrator(
        "localhost:9092",
        "umkm.raw.events",
        kafka_enabled=True,
        max_empty_polls=100,
    )

    def c_factory(cfg: dict[str, Any]) -> _FakeConsumer:
        c = _FakeConsumer(cfg, buf, on_poll=bus.shutdown)
        consumers.append(c)
        return c

    bus._consumer_factory = c_factory
    consumed = bus.consume_messages_sync()

    assert consumed == []
    assert consumers[0].closed is True


# ---------------------------------------------------------------------------
# 3. EVENTBUS INTEGRATION TESTS
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_event_bus_kafka_enabled_uses_producer_and_consumer_path() -> None:
    broker_buffer: deque[_FakeMessage] = deque()
    bus = EventBusOrchestrator(
        "localhost:9092",
        "umkm.raw.events",
        kafka_enabled=True,
        producer_factory=lambda cfg: _FakeProducer(cfg, broker_buffer=broker_buffer),
        consumer_factory=lambda cfg: _FakeConsumer(cfg, broker_buffer),
    )

    ok, _ = await bus.async_probe_broker()
    assert ok is True
    assert bus.mode == "kafka_kraft"

    docs = [_make_doc("kki:1"), _make_doc("kki:2")]
    consumed = await bus.publish_and_consume_batch(docs)

    assert [d.source_id for d in consumed] == ["kki:1", "kki:2"]
    assert bus.events_published == 2
    assert bus.events_consumed == 2
    # Local in-memory queue was NOT used in kafka_kraft mode
    assert bus._local_queue.empty() is True


@pytest.mark.asyncio
async def test_event_bus_consumer_failure_does_not_silently_succeed() -> None:
    broker_buffer: deque[_FakeMessage] = deque()

    class _ErrConsumer(_FakeConsumer):
        def poll(self, timeout: float = 0.5) -> _FakeMessage:
            del timeout
            return _FakeMessage(value=None, err="Broker: Offset out of range")

    bus = EventBusOrchestrator(
        "localhost:9092",
        "umkm.raw.events",
        kafka_enabled=True,
        producer_factory=lambda cfg: _FakeProducer(cfg, broker_buffer=broker_buffer),
        consumer_factory=lambda cfg: _ErrConsumer(cfg, broker_buffer),
    )
    await bus.async_probe_broker()

    with pytest.raises(KafkaConsumeError, match="Offset out of range"):
        await bus.publish_and_consume_batch([_make_doc()])

    assert bus.mode == "in_memory_bus"


@pytest.mark.asyncio
async def test_event_bus_empty_batch_and_auto_recovery() -> None:
    broker_buffer: deque[_FakeMessage] = deque()
    fail_probe = True

    def p_factory(cfg: dict[str, Any]) -> _FakeProducer:
        return _FakeProducer(
            cfg,
            broker_buffer=broker_buffer,
            probe_error=RuntimeError("broker down") if fail_probe else None,
        )

    bus = EventBusOrchestrator(
        "localhost:9092",
        "umkm.raw.events",
        kafka_enabled=True,
        producer_factory=p_factory,
        consumer_factory=lambda cfg: _FakeConsumer(cfg, broker_buffer),
    )

    assert await bus.publish_and_consume_batch([]) == []

    # Initially unreachable
    ok1, _ = await bus.async_probe_broker()
    assert ok1 is False
    with pytest.raises(KafkaDeliveryError):
        await bus.publish_and_consume_batch([_make_doc()])

    # Broker recovers -> publish_and_consume_batch auto-recovers via async_probe_broker
    fail_probe = False
    consumed = await bus.publish_and_consume_batch([_make_doc("kki:recovered")])
    assert bus.mode == "kafka_kraft"
    assert [d.source_id for d in consumed] == ["kki:recovered"]


# ---------------------------------------------------------------------------
# 4. HEALTH ENDPOINT & NON-BLOCKING PROBE TESTS
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_async_probe_broker_is_non_blocking_and_handles_timeout() -> None:
    bus = EventBusOrchestrator(
        "localhost:9092",
        "umkm.raw.events",
        kafka_enabled=True,
        probe_timeout_seconds=1.0,
        producer_factory=lambda cfg: _FakeProducer(cfg, probe_sleep=0.15),
    )

    ticks = 0
    done = False

    async def ticker() -> None:
        nonlocal ticks
        while not done:
            ticks += 1
            await asyncio.sleep(0.02)

    async def run_probe() -> tuple[bool, str]:
        nonlocal done
        try:
            return await bus.async_probe_broker()
        finally:
            done = True

    (ok, _), _ = await asyncio.gather(run_probe(), ticker())
    assert ok is True
    assert ticks >= 3

    # Timeout guard
    slow_bus = EventBusOrchestrator(
        "localhost:9092",
        "umkm.raw.events",
        kafka_enabled=True,
        producer_factory=lambda cfg: _FakeProducer(cfg, probe_sleep=0.3),
    )
    ok_t, msg_t = await slow_bus.async_probe_broker(timeout_seconds=0.05)
    assert ok_t is False
    assert "timeout" in msg_t.lower()
    assert slow_bus.mode == "in_memory_bus"


def test_health_endpoint_kafka_disabled_and_probe_failure() -> None:
    # 1. Kafka disabled -> healthy + sandbox
    app_disabled = create_app(
        Settings(storage_mode="sandbox", etl_scheduler_enabled=False, kafka_enabled=False)
    )
    with TestClient(app_disabled) as client:
        res = client.get("/api/v1/health")
        assert res.status_code == 200
        body = res.json()
        assert body["status"] == "healthy"
        assert body["components"]["kafka"]["status"] == "sandbox"

    # 2. Kafka enabled but broker unreachable -> degraded
    app_enabled = create_app(
        Settings(storage_mode="sandbox", etl_scheduler_enabled=False, kafka_enabled=True)
    )
    with TestClient(app_enabled) as client:
        app_enabled.state.container.bus._producer_factory = lambda cfg: _FakeProducer(
            cfg, probe_error=RuntimeError("connection refused")
        )
        res = client.get("/api/v1/health")
        assert res.status_code == 200
        body = res.json()
        assert body["status"] == "degraded"
        assert body["components"]["kafka"]["status"] == "sandbox"
        assert "tidak terjangkau" in body["components"]["kafka"]["detail"].lower()


def test_consumer_waits_for_partition_assignment_before_counting_empty_polls() -> None:
    """Empty polls before rebalance completes must not exhaust max_empty_polls."""
    doc = _make_doc("KKI-ASSIGN-WAIT")
    payload = doc.model_dump_json(by_alias=True).encode("utf-8")

    class _DelayedAssignConsumer:
        def __init__(self) -> None:
            self.polls = 0
            self.committed_offsets: list[int] = []
            self.closed = False

        def subscribe(self, topics: list[str]) -> None:
            del topics

        def assignment(self) -> list[str]:
            # Remain unassigned across the first 5 polls (> max_empty_polls=2)
            return [] if self.polls <= 5 else ["umkm.raw.events[0]"]

        def poll(self, timeout: float = 0.5) -> _FakeMessage | None:
            del timeout
            self.polls += 1
            if self.polls <= 5:
                return None
            return _FakeMessage(value=payload, key=b"KKI-ASSIGN-WAIT", offset=7)

        def commit(self, message: _FakeMessage | None = None, asynchronous: bool = False) -> None:
            del asynchronous
            if message is not None:
                self.committed_offsets.append(message._offset)

        def close(self) -> None:
            self.closed = True

    fake_consumer = _DelayedAssignConsumer()
    bus = EventBusOrchestrator(
        "localhost:29092",
        "umkm.raw.events",
        kafka_enabled=True,
        poll_timeout_seconds=0.01,
        max_empty_polls=2,
        assignment_timeout_seconds=5.0,
        consumer_factory=lambda _cfg: fake_consumer,
    )

    consumed = bus.consume_messages_sync(expected_count=1)
    assert len(consumed) == 1
    assert consumed[0].source_id == "KKI-ASSIGN-WAIT"
    assert fake_consumer.committed_offsets == [7]
    assert fake_consumer.closed is True


def test_consumer_exits_cleanly_when_assignment_timeout_expires() -> None:
    """If partition assignment never occurs, consume_messages_sync exits after assignment_timeout_seconds."""

    class _NeverAssignedConsumer:
        def __init__(self) -> None:
            self.closed = False

        def subscribe(self, topics: list[str]) -> None:
            del topics

        def assignment(self) -> list[str]:
            return []

        def poll(self, timeout: float = 0.5) -> None:
            time.sleep(min(timeout, 0.01))
            return None

        def close(self) -> None:
            self.closed = True

    fake_consumer = _NeverAssignedConsumer()
    bus = EventBusOrchestrator(
        "localhost:29092",
        "umkm.raw.events",
        kafka_enabled=True,
        poll_timeout_seconds=0.01,
        max_empty_polls=2,
        assignment_timeout_seconds=0.05,
        consumer_factory=lambda _cfg: fake_consumer,
    )

    consumed = bus.consume_messages_sync(expected_count=1)
    assert consumed == []
    assert fake_consumer.closed is True

"""Isolated live integration tests for EventBusOrchestrator against Apache Kafka KRaft.

Run explicitly against a running broker (e.g. `docker compose up -d kafka`):
    pytest -m integration tests/integration/test_kafka_live.py -v
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from app.orchestrator.kafka_bus import EventBusOrchestrator
from app.schemas.umkm import RawUmkmDocument

pytestmark = pytest.mark.integration

WIB = timezone(timedelta(hours=7))


def _unique_topic() -> str:
    return f"umkm.test.live.{uuid4().hex[:8]}"


def _unique_group() -> str:
    return f"umkm-test-group-{uuid4().hex[:8]}"


def _make_live_doc(source_id: str | None = None) -> RawUmkmDocument:
    sid = source_id or f"KKI-LIVE-{uuid4().hex[:8]}"
    return RawUmkmDocument(
        _id=f"raw-{sid}",
        source_id=sid,
        source_name="kki_live_test",
        source_url="https://karyakreatifindonesia.co.id/live-test",
        batch_id=f"batch-live-{uuid4().hex[:6]}",
        extracted_at=datetime.now(WIB),
        raw_payload={
            "nama_usaha": "Tenun Tanahwari Live Test",
            "nama_pemilik": "Tester Live",
            "kategori_sektor": "Fesyen",
            "provinsi": "Sumatera Utara",
        },
    )


def _new_live_bus(
    bootstrap: str,
    topic: str,
    group_id: str,
    *,
    kafka_enabled: bool = True,
    max_empty_polls: int = 8,
) -> EventBusOrchestrator:
    return EventBusOrchestrator(
        bootstrap_servers=bootstrap,
        topic_raw=topic,
        kafka_enabled=kafka_enabled,
        group_id=group_id,
        flush_timeout_seconds=10.0,
        poll_timeout_seconds=0.5,
        max_empty_polls=max_empty_polls,
        probe_timeout_seconds=3.0,
    )


@pytest.fixture(scope="session")
def live_kafka_bootstrap() -> str:
    """Resolve live Kafka bootstrap address and skip cleanly if broker is unreachable."""
    bootstrap = os.getenv("KAFKA_LIVE_BOOTSTRAP_SERVERS", "localhost:29092")
    probe_bus = EventBusOrchestrator(
        bootstrap_servers=bootstrap,
        topic_raw="umkm.test.probe",
        kafka_enabled=True,
        probe_timeout_seconds=2.0,
    )
    ok, detail = probe_bus.probe_broker()
    if not ok:
        pytest.skip(f"Live Kafka broker unreachable at {bootstrap}: {detail}")
    return bootstrap


async def test_live_broker_connectivity_and_metadata(live_kafka_bootstrap: str) -> None:
    """Verify sync and async broker probes succeed against the live Kafka KRaft listener."""
    bus = _new_live_bus(live_kafka_bootstrap, _unique_topic(), _unique_group())

    ok_sync, msg_sync = bus.probe_broker()
    assert ok_sync is True
    assert bus.mode == "kafka_kraft"
    assert "Kafka KRaft terhubung" in msg_sync

    ok_async, msg_async = await bus.async_probe_broker()
    assert ok_async is True
    assert bus.mode == "kafka_kraft"
    assert "Kafka KRaft terhubung" in msg_async


def test_live_producer_delivery_and_flush(live_kafka_bootstrap: str) -> None:
    """Verify hardened producer delivers a RawUmkmDocument and passes flush confirmation."""
    topic = _unique_topic()
    group = _unique_group()
    bus = _new_live_bus(live_kafka_bootstrap, topic, group)
    doc = _make_live_doc()

    delivered = bus._publish_kafka_sync([doc])

    assert delivered == 1
    assert bus.last_error is None


def test_live_consumer_receives_raw_umkm_document(live_kafka_bootstrap: str) -> None:
    """Verify real Kafka consumer deserializes and validates RawUmkmDocument."""
    topic = _unique_topic()
    group = _unique_group()
    doc = _make_live_doc()

    producer_bus = _new_live_bus(live_kafka_bootstrap, topic, group)
    assert producer_bus._publish_kafka_sync([doc]) == 1

    consumer_bus = _new_live_bus(live_kafka_bootstrap, topic, group)
    consumed = consumer_bus.consume_messages_sync(expected_count=1)

    assert len(consumed) == 1
    assert consumed[0].source_id == doc.source_id
    assert consumed[0].id == doc.id
    assert consumed[0].raw_payload["nama_usaha"] == doc.raw_payload["nama_usaha"]


async def test_live_end_to_end_publish_and_consume_batch(live_kafka_bootstrap: str) -> None:
    """Verify full publish_and_consume_batch round-trip over live Kafka KRaft."""
    topic = _unique_topic()
    group = _unique_group()
    doc = _make_live_doc()
    bus = _new_live_bus(live_kafka_bootstrap, topic, group)

    consumed = await bus.publish_and_consume_batch([doc])

    assert len(consumed) == 1
    assert consumed[0].source_id == doc.source_id
    assert bus.mode == "kafka_kraft"
    assert bus.events_published == 1
    assert bus.events_consumed == 1
    assert bus.last_error is None


def test_live_manual_offset_commit_prevents_reread(live_kafka_bootstrap: str) -> None:
    """Verify committed offset is not re-consumed by another consumer in the same group."""
    topic = _unique_topic()
    group = _unique_group()
    doc = _make_live_doc()

    bus1 = _new_live_bus(live_kafka_bootstrap, topic, group)
    assert bus1._publish_kafka_sync([doc]) == 1

    first_pass = bus1.consume_messages_sync(expected_count=1)
    assert len(first_pass) == 1
    assert first_pass[0].source_id == doc.source_id

    bus2 = _new_live_bus(live_kafka_bootstrap, topic, group, max_empty_polls=4)
    second_pass = bus2.consume_messages_sync(expected_count=1)
    assert second_pass == []


def test_live_processing_failure_does_not_commit_offset(live_kafka_bootstrap: str) -> None:
    """Verify handler failure prevents offset commit so the next consumer redelivers."""
    topic = _unique_topic()
    group = _unique_group()
    doc = _make_live_doc()

    producer_bus = _new_live_bus(live_kafka_bootstrap, topic, group)
    assert producer_bus._publish_kafka_sync([doc]) == 1

    def failing_handler(_doc: RawUmkmDocument) -> None:
        raise RuntimeError("Simulated Stage 10B downstream failure")

    failing_consumer = _new_live_bus(live_kafka_bootstrap, topic, group)
    with pytest.raises(RuntimeError, match="Simulated Stage 10B downstream failure"):
        failing_consumer.consume_messages_sync(
            expected_count=1,
            message_handler=failing_handler,
        )

    recovery_consumer = _new_live_bus(live_kafka_bootstrap, topic, group)
    recovered = recovery_consumer.consume_messages_sync(expected_count=1)
    assert len(recovered) == 1
    assert recovered[0].source_id == doc.source_id


def test_live_poison_pill_isolated_and_not_committed(live_kafka_bootstrap: str) -> None:
    """Verify malformed JSON payload increments poison_pill_count and is not committed."""
    from confluent_kafka import Producer

    topic = _unique_topic()
    group = _unique_group()

    raw_producer = Producer({"bootstrap.servers": live_kafka_bootstrap})
    raw_producer.produce(topic, key=b"poison-live-1", value=b"{invalid-json-poison-pill")
    remaining = raw_producer.flush(timeout=10.0)
    assert remaining == 0

    consumer_bus = _new_live_bus(live_kafka_bootstrap, topic, group, max_empty_polls=4)
    consumed = consumer_bus.consume_messages_sync(
        expected_count=1,
        commit_poison_pills=False,
    )

    assert consumed == []
    assert consumer_bus.poison_pill_count >= 1
    assert len(consumer_bus.last_poison_pills) >= 1


async def test_live_kafka_disabled_uses_in_memory_bus() -> None:
    """Verify kafka_enabled=False works safely via in_memory_bus without requiring Kafka."""
    bus = _new_live_bus(
        "localhost:29092",
        _unique_topic(),
        _unique_group(),
        kafka_enabled=False,
    )
    doc = _make_live_doc()

    ok, detail = bus.probe_broker()
    assert ok is True
    assert "In-Memory Async Event Bus" in detail

    consumed = await bus.publish_and_consume_batch([doc])
    assert len(consumed) == 1
    assert consumed[0].source_id == doc.source_id
    assert bus.mode == "in_memory_bus"
    assert bus.events_published == 1
    assert bus.events_consumed == 1

"""Kafka KRaft Event Bus Orchestration with In-Memory Async Bus Fallback."""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Literal

from app.schemas.umkm import RawUmkmDocument

logger = logging.getLogger(__name__)
WIB = timezone(timedelta(hours=7))


class EventBusOrchestrator:
    """Routes micro-batch raw events through Kafka KRaft or local async queue."""

    def __init__(
        self,
        bootstrap_servers: str,
        topic_raw: str,
        kafka_enabled: bool = False,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.topic_raw = topic_raw
        self.kafka_enabled = kafka_enabled
        self.mode: Literal["kafka_kraft", "in_memory_bus"] = "in_memory_bus"
        self.events_published = 0
        self.events_consumed = 0
        self.last_event_at: datetime | None = None
        self._local_queue: asyncio.Queue[RawUmkmDocument] = asyncio.Queue()

    def probe_broker(self) -> tuple[bool, str]:
        if not self.kafka_enabled:
            self.mode = "in_memory_bus"
            return True, "In-Memory Async Event Bus aktif (simulasi topic umkm.raw.events)"
        try:
            from confluent_kafka import Producer

            producer = Producer({"bootstrap.servers": self.bootstrap_servers, "socket.timeout.ms": 1500})
            md = producer.list_topics(timeout=1.5)
            self.mode = "kafka_kraft"
            return True, f"Kafka KRaft terhubung ({len(md.topics)} topics)"
        except Exception as exc:
            logger.warning("Kafka KRaft unreachable, using async fallback: %s", exc)
            self.mode = "in_memory_bus"
            return False, f"Kafka KRaft tidak terjangkau ({type(exc).__name__}), memakai In-Memory Bus"

    async def publish_and_consume_batch(self, docs: list[RawUmkmDocument]) -> list[RawUmkmDocument]:
        """Publish extracted raw events and consume them cleanly in micro-batch order."""
        if self.kafka_enabled and self.mode == "kafka_kraft":
            try:
                await asyncio.to_thread(self._publish_kafka_sync, docs)
            except Exception as exc:
                logger.warning("Kafka publish fallback triggered: %s", exc)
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

    def _publish_kafka_sync(self, docs: list[RawUmkmDocument]) -> None:
        from confluent_kafka import Producer

        producer = Producer({"bootstrap.servers": self.bootstrap_servers})
        for doc in docs:
            payload = json.dumps(doc.model_dump(by_alias=True, mode="json")).encode("utf-8")
            producer.produce(self.topic_raw, key=doc.source_id.encode("utf-8"), value=payload)
        producer.flush(timeout=3.0)

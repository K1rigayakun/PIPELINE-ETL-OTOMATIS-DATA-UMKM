"""Kafka KRaft Event Bus Orchestration with Manual Offset Commit & In-Memory Fallback."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Literal

from app.schemas.umkm import RawUmkmDocument

logger = logging.getLogger(__name__)
WIB = timezone(timedelta(hours=7))


class EventBusOrchestrator:
    """Routes micro-batch raw events through Apache Kafka KRaft or local async queue."""

    def __init__(
        self,
        bootstrap_servers: str,
        topic_raw: str,
        group_id: str = "umkm-etl-orchestrator",
        kafka_enabled: bool = False,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.topic_raw = topic_raw
        self.group_id = group_id
        self.kafka_enabled = kafka_enabled
        self.mode: Literal["kafka_kraft", "in_memory_bus"] = "in_memory_bus"
        self.events_published = 0
        self.events_consumed = 0
        self.last_event_at: datetime | None = None
        self._local_queue: asyncio.Queue[RawUmkmDocument] = asyncio.Queue()
        self._topic_ensured = False
        self._producer = None
        self._consumer = None

    def probe_broker(self) -> tuple[bool, str]:
        if not self.kafka_enabled:
            self.mode = "in_memory_bus"
            return True, "In-Memory Async Event Bus aktif (simulasi topic umkm.raw.events)"
        try:
            from confluent_kafka import Producer

            producer = Producer({"bootstrap.servers": self.bootstrap_servers, "socket.timeout.ms": 1500})
            md = producer.list_topics(timeout=2.0)
            self.mode = "kafka_kraft"
            return True, f"Kafka KRaft terhubung ({len(md.topics)} topics)"
        except Exception as exc:
            logger.warning("Kafka KRaft unreachable, using async fallback: %s", exc)
            self.mode = "in_memory_bus"
            return False, f"Kafka KRaft tidak terjangkau ({type(exc).__name__}), memakai In-Memory Bus"

    async def publish_and_consume_batch(self, docs: list[RawUmkmDocument]) -> list[RawUmkmDocument]:
        """Publish extracted raw events to Kafka KRaft (or async queue) and consume them."""
        if self.kafka_enabled and self.mode == "kafka_kraft" and docs:
            try:
                consumed = await asyncio.to_thread(self._kafka_roundtrip_sync, docs)
                if len(consumed) == len(docs):
                    self.events_published += len(docs)
                    self.events_consumed += len(consumed)
                    self.last_event_at = datetime.now(WIB)
                    return consumed
            except Exception as exc:
                logger.warning("Kafka roundtrip fallback triggered: %s", exc)
                self.mode = "in_memory_bus"

        for doc in docs:
            await self._local_queue.put(doc)
            self.events_published += 1

        consumed_local: list[RawUmkmDocument] = []
        while not self._local_queue.empty():
            item = await self._local_queue.get()
            consumed_local.append(item)
            self.events_consumed += 1
            self._local_queue.task_done()

        self.last_event_at = datetime.now(WIB)
        return consumed_local

    def _ensure_kafka_clients(self) -> tuple:
        from confluent_kafka import Consumer, Producer
        from confluent_kafka.admin import AdminClient, NewTopic

        if not self._topic_ensured:
            admin = AdminClient({"bootstrap.servers": self.bootstrap_servers})
            md = admin.list_topics(timeout=2.0)
            if self.topic_raw not in md.topics:
                fs = admin.create_topics([NewTopic(self.topic_raw, num_partitions=1, replication_factor=1)])
                for fut in fs.values():
                    try:
                        fut.result(timeout=3.0)
                    except Exception:
                        pass
            self._topic_ensured = True

        if self._consumer is None:
            consumer = Consumer(
                {
                    "bootstrap.servers": self.bootstrap_servers,
                    "group.id": self.group_id,
                    "auto.offset.reset": "latest",
                    "enable.auto.commit": False,
                }
            )
            consumer.subscribe([self.topic_raw])
            assign_deadline = time.monotonic() + 5.0
            while not consumer.assignment() and time.monotonic() < assign_deadline:
                consumer.poll(0.1)
            self._consumer = consumer

        if self._producer is None:
            self._producer = Producer({"bootstrap.servers": self.bootstrap_servers})

        return self._producer, self._consumer

    def _kafka_roundtrip_sync(self, docs: list[RawUmkmDocument]) -> list[RawUmkmDocument]:
        batch_ids = {d.batch_id for d in docs}
        try:
            producer, consumer = self._ensure_kafka_clients()
            for doc in docs:
                payload = json.dumps(doc.model_dump(by_alias=True, mode="json")).encode("utf-8")
                producer.produce(self.topic_raw, key=doc.source_id.encode("utf-8"), value=payload)
            producer.flush(timeout=10.0)

            collected: list[RawUmkmDocument] = []
            deadline = datetime.now(WIB).timestamp() + max(8.0, len(docs) * 0.04)
            while len(collected) < len(docs) and datetime.now(WIB).timestamp() < deadline:
                msg = consumer.poll(0.25)
                if msg is None or msg.error():
                    continue
                raw = json.loads(msg.value().decode("utf-8"))
                if raw.get("batch_id") in batch_ids:
                    collected.append(RawUmkmDocument(**raw))
            if len(collected) == len(docs):
                consumer.commit(asynchronous=False)
            return collected
        except Exception:
            if self._consumer is not None:
                try:
                    self._consumer.close()
                except Exception:
                    pass
                self._consumer = None
            self._producer = None
            raise

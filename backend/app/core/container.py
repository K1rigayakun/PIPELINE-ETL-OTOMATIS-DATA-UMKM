"""Application dependency container wiring all 5 integrated team modules via Ports & Adapters."""

from __future__ import annotations

import sys
from dataclasses import dataclass
from pathlib import Path

from app.core.config import Settings
from app.orchestrator.kafka_bus import EventBusOrchestrator
from app.orchestrator.pipeline_runner import PipelineOrchestrator
from app.orchestrator.scheduler import EtlSchedulerManager
from app.realtime.ws_manager import WebSocketManager
from app.repositories.hybrid_store import HybridStoreFacade

REPO_ROOT = Path(__file__).resolve().parent.parent.parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from modules.qa.reconciliation import HybridReconciliationService
from modules.streaming.streaming_port import StreamingPipelineService


@dataclass
class AppContainer:
    settings: Settings
    store: HybridStoreFacade
    bus: EventBusOrchestrator
    ws_manager: WebSocketManager
    orchestrator: PipelineOrchestrator
    scheduler: EtlSchedulerManager
    reconciler: HybridReconciliationService


def build_container(settings: Settings) -> AppContainer:
    store = HybridStoreFacade(settings)
    bus = EventBusOrchestrator(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic_raw=settings.kafka_topic_raw,
        group_id=settings.kafka_group_id,
        kafka_enabled=settings.kafka_enabled,
    )
    ws_manager = WebSocketManager()
    streaming_service = StreamingPipelineService()
    orchestrator = PipelineOrchestrator(
        store=store,
        bus=bus,
        ws_manager=ws_manager,
        extractor=streaming_service,
        transformer=streaming_service,
    )
    scheduler = EtlSchedulerManager(
        orchestrator=orchestrator,
        enabled=settings.etl_scheduler_enabled,
        interval_seconds=settings.etl_interval_seconds,
        batch_size=settings.etl_batch_size,
    )
    reconciler = HybridReconciliationService(hybrid_store=store)
    return AppContainer(
        settings=settings,
        store=store,
        bus=bus,
        ws_manager=ws_manager,
        orchestrator=orchestrator,
        scheduler=scheduler,
        reconciler=reconciler,
    )

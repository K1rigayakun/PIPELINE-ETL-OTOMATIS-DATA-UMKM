"""Application dependency container wiring Ports, Repositories, Orchestrator, and Scheduler."""

from __future__ import annotations

from dataclasses import dataclass

from app.core.config import Settings
from app.orchestrator.kafka_bus import EventBusOrchestrator
from app.orchestrator.pipeline_runner import PipelineOrchestrator
from app.orchestrator.sandbox_provider import SandboxPipelineProvider
from app.orchestrator.scheduler import EtlSchedulerManager
from app.realtime.ws_manager import WebSocketManager
from app.repositories.hybrid_store import HybridStoreFacade


@dataclass
class AppContainer:
    settings: Settings
    store: HybridStoreFacade
    bus: EventBusOrchestrator
    ws_manager: WebSocketManager
    orchestrator: PipelineOrchestrator
    scheduler: EtlSchedulerManager


def build_container(settings: Settings) -> AppContainer:
    store = HybridStoreFacade(settings)
    bus = EventBusOrchestrator(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic_raw=settings.kafka_topic_raw,
        kafka_enabled=settings.kafka_enabled,
    )
    ws_manager = WebSocketManager()
    provider = SandboxPipelineProvider()
    orchestrator = PipelineOrchestrator(
        store=store,
        bus=bus,
        ws_manager=ws_manager,
        extractor=provider,
        transformer=provider,
    )
    scheduler = EtlSchedulerManager(
        orchestrator=orchestrator,
        enabled=settings.etl_scheduler_enabled,
        interval_seconds=settings.etl_interval_seconds,
        batch_size=settings.etl_batch_size,
    )
    return AppContainer(
        settings=settings,
        store=store,
        bus=bus,
        ws_manager=ws_manager,
        orchestrator=orchestrator,
        scheduler=scheduler,
    )

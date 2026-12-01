"""Application dependency container wiring all 5 integrated team modules via Ports & Adapters."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
import sys

from app.connectors.kki_extractor_adapter import KKIExtractorAdapter
from app.connectors.kki_scraper import KKIScraper
from app.core.config import Settings
from app.core.contracts import ExtractorPort, TransformPort
from app.orchestrator.kafka_bus import EventBusOrchestrator
from app.orchestrator.pipeline_runner import PipelineOrchestrator
from app.orchestrator.sandbox_provider import SandboxPipelineProvider
from app.orchestrator.scheduler import EtlSchedulerManager
from app.realtime.ws_manager import WebSocketManager
from app.repositories.hybrid_store import HybridStoreFacade
from app.transforms import (
    KKIBasicTransformer,
    KKIDataQualityScorer,
    KKIEnricher,
    KKIFuzzyMatcher,
)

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


def build_container(
    settings: Settings,
    scraper_factory: Callable[..., KKIScraper] | None = None,
) -> AppContainer:
    store = HybridStoreFacade(settings)
    bus = EventBusOrchestrator(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic_raw=settings.kafka_topic_raw,
        kafka_enabled=settings.kafka_enabled,
        group_id=settings.kafka_group_id,
    )
    ws_manager = WebSocketManager()

    if settings.pipeline_provider == "streaming":
        streaming_service = StreamingPipelineService()
        extractor: ExtractorPort = streaming_service
        transformer: TransformPort = streaming_service
    elif settings.pipeline_provider == "kki":
        extractor = KKIExtractorAdapter(
            delay=settings.kki_delay_seconds,
            timeout=settings.kki_timeout_seconds,
            max_pages=settings.kki_max_pages,
            max_businesses=settings.kki_max_businesses,
            max_retries=settings.kki_max_retries,
            extraction_timeout=settings.kki_extraction_timeout,
            scraper_factory=scraper_factory or KKIScraper,
        )
        transformer = KKIBasicTransformer(
            enricher=KKIEnricher(),
            matcher=KKIFuzzyMatcher(),
            scorer=KKIDataQualityScorer(),
        )
    elif settings.pipeline_provider == "sandbox":
        provider = SandboxPipelineProvider()
        extractor = provider
        transformer = provider
    else:
        raise ValueError(f"Unsupported pipeline_provider: {settings.pipeline_provider}")

    orchestrator = PipelineOrchestrator(
        store=store,
        bus=bus,
        ws_manager=ws_manager,
        extractor=extractor,
        transformer=transformer,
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

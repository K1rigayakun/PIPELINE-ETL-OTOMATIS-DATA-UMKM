"""Offline tests for Stage 8 - Opt-in Config-Gated KKI Pipeline Wiring."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from app import main as app_main
from app.connectors.kki_extractor_adapter import KKIExtractorAdapter
from app.connectors.kki_scraper import BASE_URL, CATALOG_URL, SOURCE_NAME, SOURCE_TYPE
from app.core.config import Settings
from app.core.container import build_container
from app.orchestrator.sandbox_provider import SandboxPipelineProvider
from app.transforms import (
    KKIBasicTransformer,
    KKIDataQualityScorer,
    KKIEnricher,
    KKIFuzzyMatcher,
)


class _FakeScraper:
    """Offline mock scraper used only through `scraper_factory` DI."""

    def __init__(self, scrape_result: dict[str, Any]) -> None:
        self._scrape_result = scrape_result

    def __enter__(self) -> _FakeScraper:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        return None

    def scrape(self, max_businesses: int | None = None) -> dict[str, Any]:
        del max_businesses
        return self._scrape_result


def _make_sample_scrape_result() -> dict[str, Any]:
    now_iso = datetime.now(timezone.utc).isoformat()
    return {
        "batch_id": "kki-e2e-01",
        "provenance": {
            "source_name": SOURCE_NAME,
            "source_type": SOURCE_TYPE,
            "source_url": CATALOG_URL,
            "scraped_at": now_iso,
        },
        "summary": {"status": "SUCCESS", "total_errors": 0},
        "businesses": [
            {
                "source_id": "kki:golu-rade",
                "business_slug": "golu-rade",
                "raw_data": {
                    "business_name": "Golu Rade",
                    "business_url": f"{BASE_URL}/umkm/golu-rade",
                    "owner_name": "Soleman Wolla Mawo",
                    "category": "Pesona Kopi & Teh Nusantara",
                    "region": "Nusa Tenggara Timur",
                    "address": "Jln. Simpang Pasar Omba Rade, Kab. Sumba Barat Daya",
                    "email": "radegollu@gmail.com",
                    "phone_numbers": ["+6281237409986"],
                    "products": [
                        {
                            "product_name": "Tepung kelor",
                            "product_url": f"{BASE_URL}/umkm/golu-rade/29964",
                            "price_raw": "Rp 35.000,-",
                            "image_url": f"{BASE_URL}/img.jpg",
                        }
                    ],
                    "catalog_products": [],
                },
                "normalized_data": {
                    "business_name": "Golu Rade",
                    "email": "radegollu@gmail.com",
                    "primary_phone_e164": "+6281237409986",
                },
                "provenance": {
                    "source_name": SOURCE_NAME,
                    "source_type": SOURCE_TYPE,
                    "source_url": f"{BASE_URL}/umkm/golu-rade",
                    "catalog_url": CATALOG_URL,
                    "scraped_at": now_iso,
                },
            },
            {
                "source_id": "kki:tanahwari",
                "business_slug": "tanahwari",
                "raw_data": {
                    "business_name": "Tanahwari",
                    "business_url": f"{BASE_URL}/umkm/tanahwari",
                    "owner_name": "Pengelola Tanahwari",
                    "category": "Kerajinan",
                    "region": "Bangka Belitung",
                    "address": "Jl. Depati Amir No. 5, Kota Pangkalpinang",
                    "email": "halo@tanahwari.id",
                    "phone_numbers": ["+6282282299344"],
                    "products": [],
                    "catalog_products": [],
                },
                "normalized_data": {
                    "business_name": "Tanahwari",
                    "email": "halo@tanahwari.id",
                    "primary_phone_e164": "+6282282299344",
                },
                "provenance": {
                    "source_name": SOURCE_NAME,
                    "source_type": SOURCE_TYPE,
                    "source_url": f"{BASE_URL}/umkm/tanahwari",
                    "catalog_url": CATALOG_URL,
                    "scraped_at": now_iso,
                },
            },
        ],
    }


# ---------------------------------------------------------------------------
# A. CONTAINER WIRING & SETTINGS VALIDATION TESTS
# ---------------------------------------------------------------------------


def test_default_settings_selects_streaming_provider() -> None:
    from modules.streaming.streaming_port import StreamingPipelineService

    settings = Settings(
        _env_file=None,
        storage_mode="sandbox",
        etl_scheduler_enabled=False,
        kafka_enabled=False,
    )
    assert settings.pipeline_provider == "streaming"
    assert settings.kki_delay_seconds == 1.5
    assert settings.kki_timeout_seconds == 30
    assert settings.kki_max_pages == 1
    assert settings.kki_max_businesses == 5
    assert settings.kki_max_retries == 2
    assert settings.kki_extraction_timeout == 60.0

    container = build_container(settings)
    assert isinstance(container.orchestrator.extractor, StreamingPipelineService)
    assert isinstance(container.orchestrator.transformer, StreamingPipelineService)
    assert container.orchestrator.extractor is container.orchestrator.transformer


def test_explicit_sandbox_provider_wires_sandbox_pipeline() -> None:
    settings = Settings(
        _env_file=None,
        storage_mode="sandbox",
        pipeline_provider="sandbox",
        etl_scheduler_enabled=False,
        kafka_enabled=False,
    )
    container = build_container(settings)
    assert isinstance(container.orchestrator.extractor, SandboxPipelineProvider)
    assert isinstance(container.orchestrator.transformer, SandboxPipelineProvider)
    assert container.orchestrator.extractor is container.orchestrator.transformer


def test_kki_provider_wires_stage_1_to_6_and_propagates_settings() -> None:
    settings = Settings(
        storage_mode="sandbox",
        etl_scheduler_enabled=False,
        pipeline_provider="kki",
        kki_delay_seconds=0.5,
        kki_timeout_seconds=20,
        kki_max_pages=2,
        kki_max_businesses=8,
        kki_max_retries=1,
        kki_extraction_timeout=45.0,
    )
    fake_factory = lambda **_: _FakeScraper(_make_sample_scrape_result())
    container = build_container(settings, scraper_factory=fake_factory)

    extractor = container.orchestrator.extractor
    transformer = container.orchestrator.transformer

    assert isinstance(extractor, KKIExtractorAdapter)
    assert extractor.delay == 0.5
    assert extractor.timeout == 20
    assert extractor.max_pages == 2
    assert extractor.max_businesses == 8
    assert extractor.max_retries == 1
    assert extractor.extraction_timeout == 45.0

    assert isinstance(transformer, KKIBasicTransformer)
    assert isinstance(transformer._enricher, KKIEnricher)
    assert isinstance(transformer._matcher, KKIFuzzyMatcher)
    assert isinstance(transformer._scorer, KKIDataQualityScorer)


@pytest.mark.parametrize(
    "invalid_kwargs",
    [
        {"pipeline_provider": "unknown"},
        {"kki_delay_seconds": -0.1},
        {"kki_timeout_seconds": 0},
        {"kki_max_pages": 0},
        {"kki_max_pages": 21},
        {"kki_max_businesses": 0},
        {"kki_max_businesses": 101},
        {"kki_max_retries": -1},
        {"kki_extraction_timeout": 0.0},
    ],
)
def test_invalid_provider_and_kki_settings_rejected(
    invalid_kwargs: dict[str, Any],
) -> None:
    with pytest.raises(ValidationError):
        Settings(storage_mode="sandbox", etl_scheduler_enabled=False, **invalid_kwargs)


def test_build_container_rejects_invalid_provider_at_runtime() -> None:
    settings = Settings(storage_mode="sandbox", etl_scheduler_enabled=False)
    mutated = settings.model_copy(update={"pipeline_provider": "invalid"})
    with pytest.raises(ValueError, match="Unsupported pipeline_provider"):
        build_container(mutated)


# ---------------------------------------------------------------------------
# B. FASTAPI END-TO-END OFFLINE INTEGRATION TEST
# ---------------------------------------------------------------------------


def test_fastapi_e2e_kki_provider_offline_with_ws(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sample_result = _make_sample_scrape_result()
    real_build_container = build_container

    def build_with_mock_scraper(cfg: Settings) -> Any:
        return real_build_container(
            cfg, scraper_factory=lambda **_: _FakeScraper(sample_result)
        )

    monkeypatch.setattr(app_main, "build_container", build_with_mock_scraper)

    settings = Settings(
        _env_file=None,
        storage_mode="sandbox",
        pipeline_provider="kki",
        etl_scheduler_enabled=False,
        kafka_enabled=False,
        kki_delay_seconds=0.0,
    )
    app = app_main.create_app(settings)

    with TestClient(app) as client:
        before_overview = client.get("/api/v1/dashboard/overview").json()

        with client.websocket_connect("/ws/live") as ws:
            hello = ws.receive_json()
            assert hello["event"] == "connected"
            assert hello["storage_mode"] == "sandbox"

            trig = client.post(
                "/api/v1/etl/trigger",
                json={"batch_size": 2, "source_mode": "kki_bi"},
            )
            assert trig.status_code == 200
            trig_data = trig.json()

            assert trig_data["audit"]["rows_in"] == 2
            assert trig_data["audit"]["rows_enriched"] == 4
            assert trig_data["audit"]["rows_rejected"] == 0
            assert trig_data["audit"]["avg_dq_score"] == 100.0
            assert trig_data["snapshot"]["avg_dq_score"] == 100.0
            assert trig_data["snapshot"]["clean_completeness_pct"] == 100.0
            assert trig_data["snapshot"]["phone_validity_pct"] == 100.0
            assert len(trig_data["new_logs"]) == 4

            ws_msg = ws.receive_json()
            assert ws_msg["event"] == "batch_completed"
            assert ws_msg["audit"]["batch_id"] == trig_data["audit"]["batch_id"]
            assert ws_msg["audit"]["rows_in"] == 2

        detail = client.get("/api/v1/umkm/kki:golu-rade")
        assert detail.status_code == 200
        d = detail.json()
        assert d["record"]["nama_usaha"] == "Golu Rade"
        assert d["record"]["kabupaten_kota"] == "Kabupaten Sumba Barat Daya"
        assert d["record"]["kategori_sektor"] == "Kuliner & F&B"
        assert d["record"]["nomor_kontak"] == "+6281237409986"
        assert d["record"]["data_quality_score"] == 100.0
        assert len(d["enrichment_history"]) == 2
        assert d["raw_provenance"] is not None
        assert d["raw_provenance"]["source_id"] == "kki:golu-rade"

        after_overview = client.get("/api/v1/dashboard/overview").json()
        assert (
            after_overview["total_clean_umkm"]
            >= before_overview["total_clean_umkm"] + 2
        )
        assert (
            after_overview["total_raw_documents"]
            >= before_overview["total_raw_documents"] + 2
        )

        runs = client.get("/api/v1/audit/runs?limit=5").json()
        assert runs["runs"][0]["batch_id"] == trig_data["audit"]["batch_id"]

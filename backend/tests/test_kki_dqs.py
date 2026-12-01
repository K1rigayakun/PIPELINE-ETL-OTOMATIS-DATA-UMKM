"""Comprehensive offline tests for Stage 6 - Data Quality Scoring (DQS)."""

from __future__ import annotations

import copy
import inspect
from datetime import datetime, timezone
from typing import Any

import pytest

from app.connectors.kki_extractor_adapter import KKIExtractorAdapter
from app.connectors.kki_scraper import BASE_URL, CATALOG_URL, SOURCE_NAME, SOURCE_TYPE
from app.core.config import Settings
from app.core.contracts import TransformPort
from app.orchestrator.kafka_bus import EventBusOrchestrator
from app.orchestrator.pipeline_runner import PipelineOrchestrator
from app.realtime.ws_manager import WebSocketManager
from app.repositories.hybrid_store import HybridStoreFacade
from app.schemas.umkm import RawUmkmDocument, UmkmCleanRecord
from app.transforms.kki_basic_transformer import KKIBasicTransformer
from app.transforms.kki_dqs import (
    DataQualityAssessment,
    FieldQualityStatus,
    KKIDataQualityScorer,
)
from app.transforms.kki_enrichment import KKIEnricher
from app.transforms.kki_matcher import KKIFuzzyMatcher


def _make_clean_record(
    *,
    id_umkm: str = "kki:golu-rade",
    nama_usaha: str = "Golu Rade",
    nama_pemilik: str = "Soleman Wolla Mawo",
    kategori_sektor: str = "Kuliner & F&B",
    alamat_lengkap: str = "Jln. Simpang Pasar Omba Rade, Kab. Sumba Barat Daya",
    kabupaten_kota: str = "Kabupaten Sumba Barat Daya",
    provinsi: str = "Nusa Tenggara Timur",
    nomor_kontak: str | None = "+6281237409986",
    email: str | None = "radegollu@gmail.com",
    latitude: float | None = None,
    longitude: float | None = None,
) -> UmkmCleanRecord:
    return UmkmCleanRecord(
        id_umkm=id_umkm,
        nama_usaha=nama_usaha,
        nama_pemilik=nama_pemilik,
        kategori_sektor=kategori_sektor,
        alamat_lengkap=alamat_lengkap,
        kabupaten_kota=kabupaten_kota,
        provinsi=provinsi,
        nomor_kontak=nomor_kontak,
        email=email,
        latitude=latitude,
        longitude=longitude,
        data_quality_score=0.0,
        updated_at=datetime.now(timezone.utc),
        source_primary=SOURCE_NAME,
        mongo_raw_id=f"BATCH-01:{id_umkm}",
    )


def _make_raw_doc(
    *,
    source_id: str = "kki:golu-rade",
    nama_usaha: str = "Golu Rade",
    owner_name: str = "Soleman Wolla Mawo",
    category: str = "Pesona Kopi & Teh Nusantara",
    address: str = "Jln. Simpang Pasar Omba Rade, Kab. Sumba Barat Daya",
    region: str = "Nusa Tenggara Timur",
    email: str | None = "radegollu@gmail.com",
    phone: str | None = "+6281237409986",
    raw_payload_override: dict[str, Any] | None = None,
) -> RawUmkmDocument:
    now = datetime.now(timezone.utc)
    payload: dict[str, Any] = {
        "nama_usaha": nama_usaha,
        "raw_data": {
            "business_name": nama_usaha,
            "business_url": f"{BASE_URL}/umkm/{source_id.split(':')[-1]}",
            "owner_name": owner_name,
            "category": category,
            "region": region,
            "address": address,
            "email": email,
            "phone_numbers": [phone] if phone else [],
        },
        "normalized_data": {
            "business_name": nama_usaha,
            "email": email,
            "primary_phone_e164": phone,
        },
        "provenance": {
            "source_name": SOURCE_NAME,
            "source_type": SOURCE_TYPE,
            "source_url": f"{BASE_URL}/umkm/{source_id.split(':')[-1]}",
            "catalog_url": CATALOG_URL,
            "scraped_at": now.isoformat(),
        },
    }
    if raw_payload_override is not None:
        payload = raw_payload_override
    return RawUmkmDocument(
        _id=f"BATCH-01:{source_id}",
        source_id=source_id,
        source_name=SOURCE_NAME,
        source_url=f"{BASE_URL}/umkm/{source_id.split(':')[-1]}",
        batch_id="BATCH-01",
        extracted_at=now,
        raw_payload=payload,
    )


# ---------------------------------------------------------------------------
# 1. COMPLETENESS DIMENSION TESTS
# ---------------------------------------------------------------------------


def test_completeness_complete_vs_optional_missing_vs_important_missing() -> None:
    scorer = KKIDataQualityScorer()

    complete_with_geo = _make_clean_record(latitude=-9.541, longitude=119.261)
    complete_kki_no_geo = _make_clean_record(latitude=None, longitude=None)
    missing_optional_email = _make_clean_record(email=None, latitude=None, longitude=None)
    missing_important = _make_clean_record(
        nama_pemilik="",
        kategori_sektor="",
        alamat_lengkap="",
        kabupaten_kota="",
        provinsi="",
        nomor_kontak=None,
        email=None,
    )

    a_geo = scorer.score_record(complete_with_geo)
    a_kki = scorer.score_record(complete_kki_no_geo)
    a_no_email = scorer.score_record(missing_optional_email)
    a_sparse = scorer.score_record(missing_important)

    assert a_geo.dimensions["completeness"].score == 100.0
    assert a_geo.overall_score == 100.0
    assert a_geo.grade == "A"

    # When both lat & lon are None, coordinates are UNAVAILABLE (not penalized)
    assert a_kki.dimensions["completeness"].score == 100.0
    assert a_kki.overall_score == 100.0

    # Missing optional email causes only mild penalty (~1.96 pts)
    assert 95.0 <= a_no_email.overall_score < 100.0
    assert a_no_email.dimensions["completeness"].score == 95.65

    # Missing core fields drop completeness sharply
    assert a_sparse.overall_score < a_no_email.overall_score < a_kki.overall_score
    assert a_sparse.dimensions["completeness"].score < 25.0
    assert "nomor_kontak" in a_sparse.missing_fields
    assert "alamat_lengkap" in a_sparse.missing_fields


@pytest.mark.parametrize("blank", ["", "   ", "\t\n"])
def test_completeness_treats_empty_and_whitespace_identically(blank: str) -> None:
    scorer = KKIDataQualityScorer()
    rec_blank = _make_clean_record(
        nama_pemilik=blank,
        alamat_lengkap=blank,
        email=blank,
        nomor_kontak=blank,
    )
    rec_empty = _make_clean_record(
        nama_pemilik="",
        alamat_lengkap="",
        email=None,
        nomor_kontak=None,
    )
    assert (
        scorer.score_record(rec_blank).dimensions["completeness"].score
        == scorer.score_record(rec_empty).dimensions["completeness"].score
    )


# ---------------------------------------------------------------------------
# 2. VALIDITY DIMENSION TESTS
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("phone", "expected_valid"),
    [
        ("+6281237409986", True),
        ("+62215551234", True),
        ("+6289504953787", True),
        ("081234567890", False),
        ("6281234567890", False),
        ("+62812", False),
        ("+628123456789012345", False),
        ("abc", False),
        ("0000", False),
    ],
)
def test_validity_phone_e164(phone: str, expected_valid: bool) -> None:
    scorer = KKIDataQualityScorer()
    rec = _make_clean_record(nomor_kontak=phone)
    assessment = scorer.score_record(rec)
    val_checks = {
        c.field_name: c for c in assessment.dimensions["validity"].checks
    }
    expected_status = (
        FieldQualityStatus.VALID if expected_valid else FieldQualityStatus.INVALID
    )
    assert val_checks["nomor_kontak"].status == expected_status


@pytest.mark.parametrize(
    ("email", "expected_valid"),
    [
        ("radegollu@gmail.com", True),
        ("kontak@tanahwari.co.id", True),
        ("user+tag@sub.domain.id", True),
        ("not-an-email", False),
        ("@domain.com", False),
        ("user@", False),
        ("user@domain", False),
        ("user name@domain.com", False),
    ],
)
def test_validity_email(email: str, expected_valid: bool) -> None:
    scorer = KKIDataQualityScorer()
    rec = _make_clean_record(email=email)
    assessment = scorer.score_record(rec)
    val_checks = {
        c.field_name: c for c in assessment.dimensions["validity"].checks
    }
    expected_status = (
        FieldQualityStatus.VALID if expected_valid else FieldQualityStatus.INVALID
    )
    assert val_checks["email"].status == expected_status


@pytest.mark.parametrize(
    ("lat", "lon", "expected_valid"),
    [
        (-90.0, -180.0, True),
        (90.0, 180.0, True),
        (0.0, 0.0, True),
        (-6.2088, 106.8456, True),
        (-90.0001, 106.8, False),
        (90.0001, 106.8, False),
        (-6.2, -180.0001, False),
        (-6.2, 180.0001, False),
        (float("nan"), 106.8, False),
        (-6.2, float("inf"), False),
        (-6.2, float("-inf"), False),
    ],
)
def test_validity_coordinate_boundaries_and_non_finite(
    lat: float, lon: float, expected_valid: bool
) -> None:
    scorer = KKIDataQualityScorer()
    rec = _make_clean_record(latitude=lat, longitude=lon)
    assessment = scorer.score_record(rec)
    assert 0.0 <= assessment.overall_score <= 100.0
    val_checks = {
        c.field_name: c for c in assessment.dimensions["validity"].checks
    }
    if expected_valid:
        assert val_checks["latitude"].status == FieldQualityStatus.VALID
        assert val_checks["longitude"].status == FieldQualityStatus.VALID
    else:
        assert (
            val_checks["latitude"].status == FieldQualityStatus.INVALID
            or val_checks["longitude"].status == FieldQualityStatus.INVALID
        )


def test_validity_category_and_empty_business_name() -> None:
    scorer = KKIDataQualityScorer()
    canonical = scorer.score_record(_make_clean_record(kategori_sektor="Kuliner & F&B"))
    non_canonical = scorer.score_record(_make_clean_record(kategori_sektor="Unknown Sector"))
    empty_name = scorer.score_record(_make_clean_record(nama_usaha="   "))

    assert canonical.overall_score > non_canonical.overall_score
    assert "kategori_sektor" in non_canonical.invalid_fields
    assert "NON_CANONICAL_CATEGORY" in non_canonical.reason_codes

    assert "nama_usaha" in empty_name.invalid_fields
    assert "INVALID_BUSINESS_NAME" in empty_name.reason_codes


# ---------------------------------------------------------------------------
# 3. CONSISTENCY & INFORMATIONAL DIMENSIONS TESTS
# ---------------------------------------------------------------------------


def test_consistency_coordinate_pairs_phone_and_admin_format() -> None:
    scorer = KKIDataQualityScorer()

    paired = scorer.score_record(_make_clean_record(latitude=-6.2, longitude=106.8))
    lat_only = scorer.score_record(_make_clean_record(latitude=-6.2, longitude=None))
    lon_only = scorer.score_record(_make_clean_record(latitude=None, longitude=106.8))
    raw_phone = scorer.score_record(_make_clean_record(nomor_kontak="081237409986"))
    bad_city = scorer.score_record(_make_clean_record(kabupaten_kota="Kab. Sumba Barat Daya"))
    upper_email = scorer.score_record(_make_clean_record(email="Info@GoluRade.id"))

    assert paired.dimensions["consistency"].score == 100.0
    assert lat_only.dimensions["consistency"].score < paired.dimensions["consistency"].score
    assert lon_only.dimensions["consistency"].score < paired.dimensions["consistency"].score
    assert "UNPAIRED_COORDINATES" in lat_only.reason_codes
    assert "UNPAIRED_COORDINATES" in lon_only.reason_codes

    assert "INCONSISTENT_PHONE_FORMAT" in raw_phone.reason_codes
    assert "INCONSISTENT_ADMIN_AREA_FORMAT" in bad_city.reason_codes
    assert "INCONSISTENT_EMAIL_FORMAT" in upper_email.reason_codes


def test_uniqueness_and_freshness_are_informational_unavailable() -> None:
    scorer = KKIDataQualityScorer()
    assessment = scorer.score_record(_make_clean_record())

    assert assessment.active_weight_total == 1.0
    for dim_name in ("uniqueness", "freshness"):
        dim = assessment.dimensions[dim_name]
        assert dim.weight == 0.0
        assert dim.score is None
        assert dim.status == FieldQualityStatus.UNAVAILABLE


# ---------------------------------------------------------------------------
# 4. DETERMINISM & ISOLATION TESTS
# ---------------------------------------------------------------------------


def test_determinism_repeated_and_order_independent_scoring() -> None:
    scorer_a = KKIDataQualityScorer()
    scorer_b = KKIDataQualityScorer()
    rec1 = _make_clean_record(id_umkm="R-1")
    rec2 = _make_clean_record(
        id_umkm="R-2", nomor_kontak="0812", kabupaten_kota="bandung", email=None
    )

    first = [scorer_a.score_record(rec1) for _ in range(3)]
    assert first[0] == first[1] == first[2]
    assert first[0] == scorer_b.score_record(rec1)

    _, _, metrics_fwd = scorer_a.score_batch([rec1, rec2])
    _, _, metrics_rev = scorer_b.score_batch([rec2, rec1])
    assert metrics_fwd == metrics_rev


@pytest.mark.asyncio
async def test_isolation_does_not_mutate_raw_clean_enrichment_or_matching() -> None:
    raw_docs = [_make_raw_doc()]
    existing_clean = [_make_clean_record(id_umkm="EX-1")]
    before_raw = copy.deepcopy(raw_docs)
    before_existing = copy.deepcopy(existing_clean)

    transformer_no_scorer = KKIBasicTransformer(
        enricher=KKIEnricher(),
        matcher=KKIFuzzyMatcher(),
    )
    res_base = await transformer_no_scorer.transform_batch(
        run_id="RUN-ISO-1",
        batch_id="BATCH-01",
        raw_docs=raw_docs,
        existing_clean=existing_clean,
    )

    transformer_with_scorer = KKIBasicTransformer(
        enricher=KKIEnricher(),
        matcher=KKIFuzzyMatcher(),
        scorer=KKIDataQualityScorer(),
    )
    res_scored = await transformer_with_scorer.transform_batch(
        run_id="RUN-ISO-1",
        batch_id="BATCH-01",
        raw_docs=raw_docs,
        existing_clean=existing_clean,
    )

    assert raw_docs == before_raw
    assert existing_clean == before_existing
    assert res_scored.merged_count == 0
    assert [
        log.model_dump(exclude={"timestamp_enrichment"})
        for log in res_scored.enrichment_logs
    ] == [
        log.model_dump(exclude={"timestamp_enrichment"})
        for log in res_base.enrichment_logs
    ]
    assert (
        transformer_with_scorer.last_match_results
        == transformer_no_scorer.last_match_results
    )


# ---------------------------------------------------------------------------
# 5. INTEGRATION & EDGE-CASE TESTS
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_transformer_backward_compatible_and_replaces_placeholder_when_injected() -> None:
    raw_docs = [_make_raw_doc()]

    # Backward-compatible default (`scorer=None`)
    t_default = KKIBasicTransformer()
    assert isinstance(t_default, TransformPort)
    assert list(inspect.signature(t_default.transform_batch).parameters) == [
        "run_id",
        "batch_id",
        "raw_docs",
        "existing_clean",
    ]
    res_default = await t_default.transform_batch(
        run_id="RUN-DEF", batch_id="BATCH-01", raw_docs=raw_docs, existing_clean=[]
    )
    assert res_default.clean_records[0].data_quality_score == 0.0
    assert res_default.avg_dq_score == 0.0

    # With Stage 4 enricher + Stage 6 scorer
    t_enriched_scored = KKIBasicTransformer(
        enricher=KKIEnricher(),
        scorer=KKIDataQualityScorer(),
    )
    t_plain_scored = KKIBasicTransformer(scorer=KKIDataQualityScorer())

    res_enriched = await t_enriched_scored.transform_batch(
        run_id="RUN-ES", batch_id="BATCH-01", raw_docs=raw_docs, existing_clean=[]
    )
    res_plain = await t_plain_scored.transform_batch(
        run_id="RUN-PS", batch_id="BATCH-01", raw_docs=raw_docs, existing_clean=[]
    )

    assert res_enriched.clean_records[0].data_quality_score > 0.0
    assert (
        res_enriched.clean_records[0].data_quality_score
        > res_plain.clean_records[0].data_quality_score
    )
    assert res_enriched.avg_dq_score == res_enriched.clean_records[0].data_quality_score
    assert res_enriched.phone_validity_pct == 100.0
    assert res_enriched.clean_completeness_pct == 100.0
    assert res_enriched.raw_completeness_pct == 100.0
    assert len(t_enriched_scored.last_quality_assessments) == 1
    assert isinstance(t_enriched_scored.last_quality_assessments[0], DataQualityAssessment)


@pytest.mark.asyncio
async def test_edge_cases_empty_all_rejected_and_malformed_raw_payload() -> None:
    scorer = KKIDataQualityScorer()
    transformer = KKIBasicTransformer(scorer=scorer)

    # Empty batch
    empty_res = await transformer.transform_batch(
        run_id="RUN-E", batch_id="BATCH-01", raw_docs=[], existing_clean=[]
    )
    assert empty_res.avg_dq_score == 0.0
    assert empty_res.raw_completeness_pct == 0.0
    assert empty_res.clean_completeness_pct == 0.0
    assert empty_res.phone_validity_pct == 0.0

    # All-rejected + malformed raw_data batch
    malformed_docs = [
        _make_raw_doc(source_id="kki:bad-1", raw_payload_override={"raw_data": ["bad"]}),
        _make_raw_doc(source_id="kki:bad-2", nama_usaha="   "),
    ]
    rej_res = await transformer.transform_batch(
        run_id="RUN-REJ", batch_id="BATCH-01", raw_docs=malformed_docs, existing_clean=[]
    )
    assert rej_res.clean_records == []
    assert len(rej_res.rejected_records) == 2
    assert rej_res.avg_dq_score == 0.0
    assert 0.0 <= rej_res.raw_completeness_pct <= 100.0


class _FakeScraper:
    def __init__(self, scrape_result: dict[str, Any]) -> None:
        self._scrape_result = scrape_result

    def __enter__(self) -> _FakeScraper:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        return None

    def scrape(self, max_businesses: int | None = None) -> dict[str, Any]:
        del max_businesses
        return self._scrape_result


@pytest.mark.asyncio
async def test_pipeline_orchestrator_integration_with_dqs_scorer() -> None:
    now_iso = datetime.now(timezone.utc).isoformat()
    scrape_result = {
        "batch_id": "kki-dqs-int",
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
                    "products": [],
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
            }
        ],
    }

    adapter = KKIExtractorAdapter(
        delay=0.0,
        max_businesses=5,
        scraper_factory=lambda **_: _FakeScraper(scrape_result),
    )
    transformer = KKIBasicTransformer(
        enricher=KKIEnricher(),
        matcher=KKIFuzzyMatcher(),
        scorer=KKIDataQualityScorer(),
    )
    store = HybridStoreFacade(Settings(storage_mode="sandbox"))
    orchestrator = PipelineOrchestrator(
        store=store,
        bus=EventBusOrchestrator(
            bootstrap_servers="localhost:9092",
            topic_raw="umkm.raw.events",
            kafka_enabled=False,
        ),
        ws_manager=WebSocketManager(),
        extractor=adapter,
        transformer=transformer,
    )

    response = await orchestrator.execute_micro_batch(batch_size=1, source_mode="kki_bi")

    assert response.audit.avg_dq_score == 100.0
    assert response.snapshot.avg_dq_score == 100.0
    assert response.snapshot.clean_completeness_pct == 100.0
    assert response.snapshot.phone_validity_pct == 100.0

    detail = await store.get_umkm_detail("kki:golu-rade")
    assert detail is not None
    assert detail.record.data_quality_score == 100.0


def test_tanahwari_exact_arithmetic_and_exclusion_semantics() -> None:
    tanahwari = _make_clean_record(
        id_umkm="kki:tanahwari",
        nama_usaha="Tanahwari",
        nama_pemilik="Pengelola",
        kategori_sektor="Kriya & Kerajinan",
        alamat_lengkap="Jl. Depati Amir No. 5",
        kabupaten_kota="Kota Pangkalpinang",
        provinsi="Bangka Belitung",
        nomor_kontak="+6282282299344",
        email=None,
        latitude=None,
        longitude=None,
    )
    assessment = KKIDataQualityScorer().score_record(tanahwari)

    comp = assessment.dimensions["completeness"]
    assert comp.possible_weight == 11.5
    assert comp.earned_weight == 11.0
    assert comp.score == 95.65
    assert comp.weighted_score == 43.0425

    val = assessment.dimensions["validity"]
    assert val.possible_weight == 8.0
    assert val.earned_weight == 8.0
    assert val.score == 100.0
    assert val.weighted_score == 35.0

    con = assessment.dimensions["consistency"]
    assert con.possible_weight == 3.0
    assert con.earned_weight == 3.0
    assert con.score == 100.0
    assert con.weighted_score == 20.0

    assert assessment.overall_score == 98.0
    assert assessment.grade == "A"

    # Strict exclusion invariant across all checks
    for check in assessment.field_assessments:
        if check.status in (
            FieldQualityStatus.NOT_APPLICABLE,
            FieldQualityStatus.UNAVAILABLE,
        ):
            assert check.included_in_denominator is False
        else:
            assert check.included_in_denominator is True

    comp_checks = {c.field_name: c for c in comp.checks}
    assert comp_checks["email"].status == FieldQualityStatus.MISSING
    assert comp_checks["email"].included_in_denominator is True
    assert comp_checks["latitude"].status == FieldQualityStatus.UNAVAILABLE
    assert comp_checks["latitude"].included_in_denominator is False
    assert comp_checks["longitude"].status == FieldQualityStatus.UNAVAILABLE
    assert comp_checks["longitude"].included_in_denominator is False

    val_checks = {c.field_name: c for c in val.checks}
    assert val_checks["email"].status == FieldQualityStatus.NOT_APPLICABLE
    assert val_checks["email"].included_in_denominator is False
    assert val_checks["latitude"].status == FieldQualityStatus.NOT_APPLICABLE
    assert val_checks["longitude"].status == FieldQualityStatus.NOT_APPLICABLE

    con_checks = {c.field_name: c for c in con.checks}
    assert con_checks["coordinates_pair"].status == FieldQualityStatus.NOT_APPLICABLE
    assert con_checks["coordinates_pair"].included_in_denominator is False
    assert con_checks["email"].status == FieldQualityStatus.NOT_APPLICABLE
    assert con_checks["email"].included_in_denominator is False


def test_full_record_exact_total_possible_weights() -> None:
    full_record = _make_clean_record(latitude=-6.2088, longitude=106.8456)
    assessment = KKIDataQualityScorer().score_record(full_record)

    assert assessment.dimensions["completeness"].possible_weight == 12.5
    assert assessment.dimensions["completeness"].earned_weight == 12.5
    assert assessment.dimensions["validity"].possible_weight == 10.0
    assert assessment.dimensions["validity"].earned_weight == 10.0
    assert assessment.dimensions["consistency"].possible_weight == 5.0
    assert assessment.dimensions["consistency"].earned_weight == 5.0
    assert assessment.overall_score == 100.0

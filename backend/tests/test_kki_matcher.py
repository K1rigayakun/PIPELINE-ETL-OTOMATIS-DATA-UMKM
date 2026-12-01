"""Comprehensive offline tests for Stage 5 - Fuzzy Matching & Deduplication."""

from __future__ import annotations

import copy
from datetime import datetime, timezone
from typing import Any

import pytest

from app.connectors.kki_scraper import BASE_URL, CATALOG_URL, SOURCE_NAME, SOURCE_TYPE
from app.schemas.umkm import RawUmkmDocument, UmkmCleanRecord
from app.transforms.kki_basic_transformer import KKIBasicTransformer
from app.transforms.kki_enrichment import KKIEnricher
from app.transforms.kki_matcher import (
    FieldMatchStatus,
    KKIFuzzyMatcher,
    MatchClassification,
    compare_addresses,
    compare_categories,
    compare_cities,
    compare_names,
    compare_phones,
    normalize_address,
    normalize_business_name,
    normalize_city,
)


def _make_clean_record(
    *,
    id_umkm: str = "BI-001",
    nama_usaha: str = "Golu Rade",
    nama_pemilik: str = "Soleman Wolla Mawo",
    kategori_sektor: str = "Kuliner & F&B",
    alamat_lengkap: str = "Jl. Simpang Pasar Omba Rade No. 12",
    kabupaten_kota: str = "Kabupaten Sumba Barat Daya",
    provinsi: str = "Nusa Tenggara Timur",
    nomor_kontak: str | None = "+6281237409986",
    email: str | None = "radegollu@gmail.com",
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
        data_quality_score=0.0,
        updated_at=datetime.now(timezone.utc),
        source_primary=SOURCE_NAME,
        mongo_raw_id=f"RAW-{id_umkm}",
    )


def _make_raw_doc(
    *,
    source_id: str = "kki:golu-rade",
    nama_usaha: str = "Golu Rade",
    category: str = "Pesona Kopi & Teh Nusantara",
    address: str = "Jln. Simpang Pasar Omba Rade No. 12, Kab. Sumba Barat Daya",
    region: str = "Nusa Tenggara Timur",
    phone: str | None = "+6281237409986",
    extra_raw: dict[str, Any] | None = None,
) -> RawUmkmDocument:
    now = datetime.now(timezone.utc)
    raw_data: dict[str, Any] = {
        "business_name": nama_usaha,
        "business_url": f"{BASE_URL}/umkm/{source_id.split(':')[-1]}",
        "owner_name": "Soleman Wolla Mawo",
        "category": category,
        "region": region,
        "address": address,
        "email": "radegollu@gmail.com",
        "phone_numbers": [phone] if phone else [],
    }
    if extra_raw:
        raw_data.update(extra_raw)
    return RawUmkmDocument(
        _id=f"BATCH-01:{source_id}",
        source_id=source_id,
        source_name=SOURCE_NAME,
        source_url=raw_data["business_url"],
        batch_id="BATCH-01",
        extracted_at=now,
        raw_payload={
            "nama_usaha": nama_usaha,
            "raw_data": raw_data,
            "normalized_data": {
                "business_name": nama_usaha,
                "email": "radegollu@gmail.com",
                "primary_phone_e164": phone,
            },
            "provenance": {
                "source_name": SOURCE_NAME,
                "source_type": SOURCE_TYPE,
                "source_url": raw_data["business_url"],
                "catalog_url": CATALOG_URL,
                "scraped_at": now.isoformat(),
            },
        },
    )


# ---------------------------------------------------------------------------
# 1. NORMALIZATION TESTS
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw_name", "expected"),
    [
        ("GOLU RADE", "golu rade"),
        ("  Golu\t  Rade\n ", "golu rade"),
        ("Kafe\u0301 Nusantara", "kafe nusantara"),
        ("Kafé Nusantara", "kafe nusantara"),
        ("\u201cGolu\u201d \u2014 Rade!", "golu rade"),
        ("Kopi & Teh, UD. Golu-Rade (NTT)!", "kopi teh ud golu rade ntt"),
        (None, ""),
        ("", ""),
        ("   ", ""),
        ("---", ""),
    ],
)
def test_normalize_business_name(raw_name: str | None, expected: str) -> None:
    assert normalize_business_name(raw_name) == expected


@pytest.mark.parametrize(
    ("raw_addr", "expected"),
    [
        ("Jln. Simpang Pasar Omba Rade, No. 12", "jalan simpang pasar omba rade nomor 12"),
        ("Jl Simpang Pasar Omba Rade No 12", "jalan simpang pasar omba rade nomor 12"),
        ("Gg. Mawar, Kec. Laweyan, Kab. Sukoharjo", "gang mawar kecamatan laweyan kabupaten sukoharjo"),
        ("Wilayah Surakarta", ""),
        ("-", ""),
        ("N/A", ""),
        ("", ""),
        (None, ""),
    ],
)
def test_normalize_address(raw_addr: str | None, expected: str) -> None:
    assert normalize_address(raw_addr) == expected


@pytest.mark.parametrize(
    ("raw_city", "expected"),
    [
        ("Kabupaten Sleman", ("kabupaten", "sleman")),
        ("Kab. Sleman", ("kabupaten", "sleman")),
        ("Sleman", (None, "sleman")),
        ("Kota Yogyakarta", ("kota", "yogyakarta")),
        ("Kota Adm. Jakarta Selatan", ("kota", "jakarta selatan")),
        ("", (None, "")),
        (None, (None, "")),
    ],
)
def test_normalize_city(
    raw_city: str | None, expected: tuple[str | None, str]
) -> None:
    assert normalize_city(raw_city) == expected


# ---------------------------------------------------------------------------
# 2. NAME MATCHING TESTS
# ---------------------------------------------------------------------------


def test_name_matching_exact_and_case_diff() -> None:
    st1, sim1, _ = compare_names("Golu Rade", "Golu Rade")
    st2, sim2, _ = compare_names("  GOLU   RADE ", "golu rade")
    assert st1 == FieldMatchStatus.EXACT and sim1 == 1.0
    assert st2 == FieldMatchStatus.EXACT and sim2 == 1.0


def test_name_matching_minor_typo_and_legal_prefix_variant() -> None:
    st_typo, sim_typo, _ = compare_names("Golu Rade", "Gollu Rade")
    assert st_typo == FieldMatchStatus.STRONG
    assert 0.85 <= sim_typo < 1.0

    st_trans, sim_trans, _ = compare_names("Tanahwari", "Tanahwrai")
    assert st_trans == FieldMatchStatus.STRONG
    assert 0.85 <= sim_trans < 1.0

    st_legal, sim_legal, reasons = compare_names("CV Batik Canting Mas", "Batik Canting Mas")
    assert st_legal == FieldMatchStatus.STRONG
    assert sim_legal == 0.96
    assert "LEGAL_PREFIX_VARIANT" in reasons


def test_name_matching_guards_short_similar_and_generic_names() -> None:
    st_diff, sim_diff, _ = compare_names("Golu Rade", "Kain Bentenan")
    assert st_diff == FieldMatchStatus.MISMATCH
    assert sim_diff < 0.50

    # Short names guard
    st_short, sim_short, _ = compare_names("AB", "AC")
    assert sim_short <= 0.70
    assert st_short != FieldMatchStatus.STRONG

    # Similar generic/unrelated names must not trigger STRONG
    for a, b in [
        ("Batik Jaya", "Batik Raya"),
        ("Sari Rasa", "Sari Laut"),
        ("Warung Makan Maju", "Warung Makan Sejahtera"),
        ("UD Karya Mandiri", "UD Karya Bersama"),
        ("Toko Batik Indah", "Toko Batik Mulia"),
    ]:
        st, sim, _ = compare_names(a, b)
        assert st != FieldMatchStatus.STRONG, f"False strong match on {a} vs {b} ({sim})"
        assert sim <= 0.72

    st_blank, sim_blank, _ = compare_names("", "")
    assert st_blank == FieldMatchStatus.MISSING and sim_blank == 0.0


# ---------------------------------------------------------------------------
# 3. PHONE, ADDRESS, CITY & CATEGORY SIGNAL TESTS
# ---------------------------------------------------------------------------


def test_phone_matching_and_conflict_and_invalid_guards() -> None:
    assert compare_phones("+6281237409986", "+6281237409986")[0] == FieldMatchStatus.EXACT
    assert compare_phones("0812-3740-9986", "+6281237409986")[0] == FieldMatchStatus.EXACT

    st_diff, _, conf_diff = compare_phones("+6281237409986", "+6282282299344")
    assert st_diff == FieldMatchStatus.CONFLICT
    assert "PHONE_CONFLICT" in conf_diff

    assert compare_phones(None, "+6281237409986")[0] == FieldMatchStatus.MISSING
    assert compare_phones(None, None)[0] == FieldMatchStatus.MISSING
    # Identical invalid strings must never match
    assert compare_phones("-", "-")[0] == FieldMatchStatus.MISSING
    assert compare_phones("12345", "12345")[0] == FieldMatchStatus.MISSING


def test_address_matching_and_street_number_conflict() -> None:
    st_fmt, sim_fmt, _, _ = compare_addresses(
        "Jln. Simpang Pasar Omba Rade, No. 12",
        "Jalan Simpang Pasar Omba Rade No 12",
    )
    assert st_fmt == FieldMatchStatus.EXACT and sim_fmt == 1.0

    st_sim, sim_sim, _, _ = compare_addresses(
        "Jl. Kaliurang KM 14, Kab. Sleman, DI Yogyakarta",
        "Jalan Kaliurang KM 14, Kabupaten Sleman",
    )
    assert st_sim in (FieldMatchStatus.STRONG, FieldMatchStatus.PARTIAL)
    assert sim_sim >= 0.70

    st_num, sim_num, _, conf_num = compare_addresses(
        "Jl. Malioboro No. 10, Yogyakarta",
        "Jl. Malioboro No. 99, Yogyakarta",
    )
    assert "ADDRESS_NUMBER_CONFLICT" in conf_num
    assert sim_num <= 0.65
    assert st_num != FieldMatchStatus.STRONG

    st_diff, _, _, conf_diff = compare_addresses(
        "Jl. Malioboro No. 5, Kota Yogyakarta",
        "Jl. Gatot Subroto No. 12, Kota Medan",
    )
    assert st_diff in (FieldMatchStatus.CONFLICT, FieldMatchStatus.MISMATCH)
    assert compare_addresses("", "Jl. Merdeka No. 1")[0] == FieldMatchStatus.MISSING
    assert compare_addresses(None, None)[0] == FieldMatchStatus.MISSING


def test_city_matching_prefixes_and_conflicts() -> None:
    assert compare_cities("Kabupaten Sleman", "Kabupaten Sleman")[0] == FieldMatchStatus.EXACT
    assert compare_cities("Kab. Sleman", "Kabupaten Sleman")[0] == FieldMatchStatus.EXACT
    assert compare_cities("Kabupaten Sleman", "Sleman")[0] == FieldMatchStatus.STRONG
    assert compare_cities("Kota Yogyakarta", "Yogyakarta")[0] == FieldMatchStatus.STRONG

    st_conf, _, conf_city = compare_cities("Kota Medan", "Kota Bandung")
    assert st_conf == FieldMatchStatus.CONFLICT
    assert "CITY_CONFLICT" in conf_city

    st_adm, _, conf_adm = compare_cities("Kota Bekasi", "Kabupaten Bekasi")
    assert st_adm == FieldMatchStatus.CONFLICT
    assert "CITY_ADMIN_TYPE_CONFLICT" in conf_adm

    assert compare_cities("", "Kabupaten Sleman")[0] == FieldMatchStatus.MISSING
    assert compare_cities(None, None)[0] == FieldMatchStatus.MISSING


def test_category_supporting_signal_only() -> None:
    assert compare_categories("Kuliner & F&B", "Pesona Kopi & Teh Nusantara")[0] == FieldMatchStatus.EXACT
    assert compare_categories("Kuliner & F&B", "Fashion & Wastra")[0] == FieldMatchStatus.MISMATCH
    assert compare_categories("", "Kuliner & F&B")[0] == FieldMatchStatus.MISSING


# ---------------------------------------------------------------------------
# 4. CLASSIFICATION & SAFETY RULES TESTS
# ---------------------------------------------------------------------------


def test_classification_exact_strong_possible_no_match() -> None:
    matcher = KKIFuzzyMatcher()
    existing = _make_clean_record()

    exact = matcher.compare_records(_make_clean_record(id_umkm="NEW-1"), existing)
    assert exact.classification == MatchClassification.EXACT_MATCH
    assert exact.score >= 0.85

    strong = matcher.compare_records(
        _make_clean_record(
            id_umkm="NEW-2",
            nama_usaha="Gollu Rade",
            alamat_lengkap="Jln. Pasar Omba Rade, Sumba Barat Daya",
        ),
        existing,
    )
    assert strong.classification == MatchClassification.STRONG_MATCH

    possible = matcher.compare_records(
        _make_clean_record(
            id_umkm="NEW-3",
            nama_usaha="Golu Rade",
            nomor_kontak=None,
            alamat_lengkap="",
        ),
        existing,
    )
    assert possible.classification == MatchClassification.POSSIBLE_MATCH

    no_match = matcher.compare_records(
        _make_clean_record(
            id_umkm="NEW-4",
            nama_usaha="Kain Bentenan",
            kategori_sektor="Fashion & Wastra",
            alamat_lengkap="Jl. Sam Ratulangi No. 8",
            kabupaten_kota="Kota Manado",
            nomor_kontak="+6289504953787",
        ),
        existing,
    )
    assert no_match.classification == MatchClassification.NO_MATCH


def test_safety_rules_false_positive_and_conflict_protection() -> None:
    matcher = KKIFuzzyMatcher()
    existing = _make_clean_record(
        id_umkm="EX-1",
        nama_usaha="Kopi Nusantara",
        kategori_sektor="Kuliner & F&B",
        alamat_lengkap="Jl. Merdeka No. 10",
        kabupaten_kota="Kota Medan",
        nomor_kontak="+628111111111",
    )

    # 1. Category-only match -> NO_MATCH
    cat_only = matcher.compare_records(
        _make_clean_record(
            id_umkm="N-1",
            nama_usaha="Keripik Pisang Lampung",
            kategori_sektor="Kuliner & F&B",
            alamat_lengkap="",
            kabupaten_kota="",
            nomor_kontak=None,
        ),
        existing,
    )
    assert cat_only.classification == MatchClassification.NO_MATCH

    # 2. City + category without identity -> NO_MATCH
    city_cat = matcher.compare_records(
        _make_clean_record(
            id_umkm="N-2",
            nama_usaha="Bika Ambon Zulaikha",
            kategori_sektor="Kuliner & F&B",
            alamat_lengkap="Jl. Mojopahit No. 70",
            kabupaten_kota="Kota Medan",
            nomor_kontak="+628999999999",
        ),
        existing,
    )
    assert city_cat.classification == MatchClassification.NO_MATCH

    # 3. Same name + city, conflicting valid phone -> downgraded (never EXACT_MATCH)
    phone_conf = matcher.compare_records(
        _make_clean_record(
            id_umkm="N-3",
            nama_usaha="Kopi Nusantara",
            kategori_sektor="Kuliner & F&B",
            alamat_lengkap="Jl. Merdeka No. 10",
            kabupaten_kota="Kota Medan",
            nomor_kontak="+628222222222",
        ),
        existing,
    )
    assert "PHONE_CONFLICT" in phone_conf.conflicts
    assert phone_conf.classification == MatchClassification.POSSIBLE_MATCH

    # 4. Same name, missing phone, conflicting city -> downgraded (never EXACT/STRONG)
    city_conf = matcher.compare_records(
        _make_clean_record(
            id_umkm="N-4",
            nama_usaha="Kopi Nusantara",
            kategori_sektor="Kuliner & F&B",
            alamat_lengkap="",
            kabupaten_kota="Kota Makassar",
            nomor_kontak=None,
        ),
        existing,
    )
    assert "CITY_CONFLICT" in city_conf.conflicts
    assert city_conf.classification == MatchClassification.NO_MATCH

    # 5. Same phone with conflicting business identity -> not EXACT_MATCH
    same_phone = matcher.compare_records(
        _make_clean_record(
            id_umkm="N-5",
            nama_usaha="Kain Bentenan Manado",
            kategori_sektor="Fashion & Wastra",
            alamat_lengkap="Jl. Boulevard No. 5",
            kabupaten_kota="Kota Manado",
            nomor_kontak="+628111111111",
        ),
        existing,
    )
    assert same_phone.phone_status == FieldMatchStatus.EXACT
    assert "SAME_PHONE_DIFFERENT_NAME" in same_phone.conflicts
    assert same_phone.classification == MatchClassification.POSSIBLE_MATCH


def test_multiple_ambiguous_candidates_surface_ambiguity() -> None:
    matcher = KKIFuzzyMatcher()
    cand_a = _make_clean_record(
        id_umkm="EX-A",
        nama_usaha="Batik Solo Heritage",
        kabupaten_kota="Kota Surakarta",
        alamat_lengkap="Jl. Slamet Riyadi No. 10",
        nomor_kontak="+628120000001",
    )
    cand_b = _make_clean_record(
        id_umkm="EX-B",
        nama_usaha="Batik Solo Heritage",
        kabupaten_kota="Kota Surakarta",
        alamat_lengkap="Jl. Slamet Riyadi No. 10",
        nomor_kontak="+628120000001",
    )
    incoming = _make_clean_record(
        id_umkm="IN-1",
        nama_usaha="Batik Solo Heritage",
        kabupaten_kota="Kota Surakarta",
        alamat_lengkap="Jl. Slamet Riyadi No. 10",
        nomor_kontak="+628120000001",
    )

    decision = matcher.match_record(incoming, [cand_b, cand_a])
    assert decision.is_ambiguous is True
    assert decision.classification == MatchClassification.POSSIBLE_MATCH
    assert decision.decision_status == "AMBIGUOUS_REVIEW_REQUIRED"
    assert "AMBIGUOUS_MULTIPLE_CANDIDATES" in decision.conflicts
    assert len(decision.candidates) == 2
    # Deterministic tie-break by candidate_id ascending
    assert decision.best_candidate_id == "EX-A"


# ---------------------------------------------------------------------------
# 5. INTEGRATION TESTS (TRANSFORMER + ENRICHER + IMMUTABILITY)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_integration_with_transformer_and_enricher_and_immutability() -> None:
    existing_clean = [
        _make_clean_record(
            id_umkm="EX-GOLU",
            nama_usaha="Golu Rade",
            kategori_sektor="Kuliner & F&B",
            alamat_lengkap="Jalan Simpang Pasar Omba Rade No. 12, Kab. Sumba Barat Daya",
            kabupaten_kota="Kabupaten Sumba Barat Daya",
            nomor_kontak="+6281237409986",
        ),
        _make_clean_record(
            id_umkm="EX-OTHER",
            nama_usaha="Indo Risakti",
            kategori_sektor="Kriya & Kerajinan",
            alamat_lengkap="Jl. Palagan No. 1, Kab. Sleman",
            kabupaten_kota="Kabupaten Sleman",
            nomor_kontak="+6287843126448",
        ),
    ]
    raw_docs = [
        _make_raw_doc(
            source_id="kki:golu-rade",
            nama_usaha="Golu Rade",
            category="Pesona Kopi & Teh Nusantara",
            address="Jln. Simpang Pasar Omba Rade No. 12, Kab. Sumba Barat Daya",
            phone="+6281237409986",
        ),
        _make_raw_doc(
            source_id="kki:tanahwari",
            nama_usaha="Tanahwari",
            category="Kriya",
            address="Jl. Depati Amir No. 5, Kota Pangkalpinang",
            region="Bangka Belitung",
            phone="+6282282299344",
        ),
        _make_raw_doc(
            source_id="kki:invalid",
            nama_usaha="   ",
            category="Kriya",
            address="Jl. Kosong",
            phone=None,
        ),
    ]

    before_existing = copy.deepcopy(existing_clean)
    before_raw = copy.deepcopy(raw_docs)

    transformer = KKIBasicTransformer(
        enricher=KKIEnricher(),
        matcher=KKIFuzzyMatcher(),
    )
    result = await transformer.transform_batch(
        run_id="RUN-S5",
        batch_id="BATCH-01",
        raw_docs=raw_docs,
        existing_clean=existing_clean,
    )

    # No automatic merge & strict immutability
    assert result.merged_count == 0
    assert existing_clean == before_existing
    assert raw_docs == before_raw
    assert len(result.clean_records) == 2
    assert len(result.rejected_records) == 1
    assert len(result.enrichment_logs) == 4  # 2 records x (kabupaten_kota + kategori_sektor)

    decisions = transformer.last_match_results
    assert len(decisions) == 2
    assert decisions[0].incoming_id == "kki:golu-rade"
    assert decisions[0].best_candidate_id == "EX-GOLU"
    assert decisions[0].classification == MatchClassification.EXACT_MATCH
    assert decisions[0].decision_status == "REVIEW_REQUIRED"

    assert decisions[1].incoming_id == "kki:tanahwari"
    assert decisions[1].classification == MatchClassification.NO_MATCH
    assert decisions[1].decision_status == "NO_MATCH"

    # Determinism across repeated runs
    result_repeat = await transformer.transform_batch(
        run_id="RUN-S5-R",
        batch_id="BATCH-01",
        raw_docs=raw_docs,
        existing_clean=existing_clean,
    )
    assert transformer.last_match_results == decisions
    assert len(result_repeat.clean_records) == 2


@pytest.mark.asyncio
async def test_integration_empty_existing_clean_produces_no_matches() -> None:
    raw_docs = [
        _make_raw_doc(source_id="kki:golu-rade", nama_usaha="Golu Rade"),
        _make_raw_doc(source_id="kki:tanahwari", nama_usaha="Tanahwari"),
    ]
    transformer = KKIBasicTransformer(
        enricher=KKIEnricher(),
        matcher=KKIFuzzyMatcher(),
    )

    result = await transformer.transform_batch(
        run_id="RUN-EMPTY",
        batch_id="BATCH-01",
        raw_docs=raw_docs,
        existing_clean=[],
    )

    assert len(result.clean_records) == 2
    assert result.merged_count == 0
    assert all(
        d.classification == MatchClassification.NO_MATCH
        for d in transformer.last_match_results
    )

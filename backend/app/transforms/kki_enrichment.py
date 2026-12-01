"""Deterministic Address & Category Enrichment for Stage 4 of the KKI ETL Pipeline."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from app.schemas.umkm import UmkmCleanRecord, UmkmEnrichmentLog

# Stopwords that indicate the preceding "Kota"/"Kab" word is part of a street/building/place name,
# not an administrative division prefix (e.g., "Jl. Kota Baru No. 5").
_PRECEDING_PLACE_WORDS = frozenset(
    {
        "jl",
        "jln",
        "jalan",
        "gg",
        "gang",
        "perum",
        "perumahan",
        "komp",
        "komplek",
        "kompleks",
        "ruko",
        "pasar",
        "desa",
        "kel",
        "kelurahan",
        "kampung",
        "kp",
        "blok",
    }
)

# Stopwords that must not begin an extracted regency/city name.
_LEADING_NON_REGION_WORDS = frozenset(
    {
        "no",
        "nomor",
        "rt",
        "rw",
        "prov",
        "provinsi",
        "kode",
        "pos",
        "kec",
        "kecamatan",
        "kel",
        "kelurahan",
        "desa",
        "baru",
        "wisata",
        "raya",
    }
)

# Stopwords that terminate a multi-word administrative name if encountered inline without punctuation.
_TRAILING_BOUNDARY_WORDS = frozenset(
    {
        "dan",
        "atau",
        "no",
        "rt",
        "rw",
        "km",
        "prov",
        "provinsi",
        "kode",
        "pos",
        "kec",
        "kecamatan",
        "kel",
        "kelurahan",
        "indonesia",
        "diy",
        "dki",
    }
)

_ADMIN_PREFIX_PATTERN = re.compile(
    r"(?i)\b(?P<prefix>kabupaten|kab\.?|kota)\s+"
    r"(?P<name>[A-Za-z]+(?:\s+(?!(?:dan|atau|kabupaten|kab\.?|kota|prov(?:insi)?|kec(?:amatan)?|kel(?:urahan)?|desa|no|rt|rw|km|kode|pos|indonesia|diy|dki)\b)[A-Za-z]+){0,3})"
)

# Canonical sector taxonomy aligned with the core repository (`sandbox_store.py` & `sandbox_provider.py`).
CATEGORY_ALIAS_MAP: dict[str, str] = {
    # Kuliner & F&B
    "kuliner & f&b": "Kuliner & F&B",
    "kuliner": "Kuliner & F&B",
    "f&b": "Kuliner & F&B",
    "f & b": "Kuliner & F&B",
    "food & beverage": "Kuliner & F&B",
    "food and beverage": "Kuliner & F&B",
    "makanan & minuman": "Kuliner & F&B",
    "makanan dan minuman": "Kuliner & F&B",
    "makanan": "Kuliner & F&B",
    "minuman": "Kuliner & F&B",
    "olahan pangan": "Kuliner & F&B",
    "makanan olahan": "Kuliner & F&B",
    "pesona kopi & teh nusantara": "Kuliner & F&B",
    "kopi & teh nusantara": "Kuliner & F&B",
    # Fashion & Wastra
    "fashion & wastra": "Fashion & Wastra",
    "fashion": "Fashion & Wastra",
    "fesyen": "Fashion & Wastra",
    "wastra": "Fashion & Wastra",
    "kain tradisional": "Fashion & Wastra",
    "batik": "Fashion & Wastra",
    "tenun": "Fashion & Wastra",
    "songket": "Fashion & Wastra",
    "pakaian": "Fashion & Wastra",
    "tekstil": "Fashion & Wastra",
    "busana": "Fashion & Wastra",
    # Kriya & Kerajinan
    "kriya & kerajinan": "Kriya & Kerajinan",
    "kriya": "Kriya & Kerajinan",
    "kerajinan": "Kriya & Kerajinan",
    "kerajinan tangan": "Kriya & Kerajinan",
    "craft": "Kriya & Kerajinan",
    "handicraft": "Kriya & Kerajinan",
    # Agribisnis
    "agribisnis": "Agribisnis",
    "perkebunan": "Agribisnis",
    "pertanian": "Agribisnis",
    "hasil bumi": "Agribisnis",
    "agro": "Agribisnis",
    # Jasa & Lainnya
    "jasa & lainnya": "Jasa & Lainnya",
    "jasa": "Jasa & Lainnya",
    "layanan": "Jasa & Lainnya",
}


@dataclass(frozen=True)
class FieldEnrichmentOutcome:
    """Result of enriching a single canonical field."""

    value: str
    changed: bool
    previous_value: str
    rule: str | None = None
    confidence: float = 1.0


def _normalize_whitespace(text: str) -> str:
    return " ".join(text.split())


def _title_case_admin_name(name: str) -> str:
    return " ".join(part.capitalize() for part in name.split())


def _normalize_admin_prefix(prefix: str) -> str:
    lowered = prefix.rstrip(".").lower()
    if lowered in ("kab", "kabupaten"):
        return "Kabupaten"
    return "Kota"


def _trim_boundary_words(words: list[str]) -> list[str]:
    kept: list[str] = []
    for word in words:
        if word.lower() in _TRAILING_BOUNDARY_WORDS:
            break
        kept.append(word)
    return kept


def parse_kabupaten_kota_from_address(address: str | None) -> str | None:
    """Conservatively extract `Kota <Name>` or `Kabupaten <Name>` from an Indonesian address."""
    if not isinstance(address, str):
        return None
    cleaned = _normalize_whitespace(address)
    if not cleaned:
        return None

    matches: list[str] = []
    for match in _ADMIN_PREFIX_PATTERN.finditer(cleaned):
        # Inspect the word immediately before the match to avoid street/building false positives.
        before = cleaned[: match.start()].rstrip(" .,-/")
        if before:
            prev_word = re.split(r"[\s,;]+", before)[-1].rstrip(".").lower()
            if prev_word in _PRECEDING_PLACE_WORDS:
                continue

        raw_words = match.group("name").split()
        bounded_words = _trim_boundary_words(raw_words)
        if not bounded_words:
            continue
        if bounded_words[0].lower() in _LEADING_NON_REGION_WORDS:
            continue

        canonical_prefix = _normalize_admin_prefix(match.group("prefix"))
        canonical_name = _title_case_admin_name(" ".join(bounded_words))
        matches.append(f"{canonical_prefix} {canonical_name}")

    unique_matches = list(dict.fromkeys(matches))
    if len(unique_matches) != 1:
        return None
    return unique_matches[0]


def _normalize_explicit_admin_value(raw_value: str, field_key: str) -> str | None:
    cleaned = _normalize_whitespace(raw_value)
    if not cleaned:
        return None

    prefix_match = re.match(
        r"(?i)^(kabupaten|kab\.?|kota)\s+(.+)$",
        cleaned,
    )
    if prefix_match:
        canonical_prefix = _normalize_admin_prefix(prefix_match.group(1))
        name_part = _title_case_admin_name(prefix_match.group(2))
        return f"{canonical_prefix} {name_part}"

    title_name = _title_case_admin_name(cleaned)
    if field_key in ("kota", "city"):
        return f"Kota {title_name}"
    if field_key in ("kabupaten", "regency"):
        return f"Kabupaten {title_name}"
    return title_name


def enrich_kabupaten_kota(
    raw_data: dict[str, Any],
    alamat_lengkap: str,
    existing_kabupaten_kota: str = "",
) -> FieldEnrichmentOutcome:
    """Enrich `kabupaten_kota` without overwriting an existing valid value."""
    existing_clean = _normalize_whitespace(existing_kabupaten_kota)
    if existing_clean:
        return FieldEnrichmentOutcome(
            value=existing_clean,
            changed=False,
            previous_value=existing_clean,
        )

    for key in ("kabupaten_kota", "kab_kota", "kota", "city", "kabupaten", "regency"):
        raw_val = raw_data.get(key)
        if isinstance(raw_val, str):
            normalized = _normalize_explicit_admin_value(raw_val, key)
            if normalized:
                return FieldEnrichmentOutcome(
                    value=normalized,
                    changed=True,
                    previous_value="",
                    rule=f"Explicit Structured Field ({key})",
                    confidence=1.0,
                )

    parsed = parse_kabupaten_kota_from_address(alamat_lengkap)
    if parsed:
        return FieldEnrichmentOutcome(
            value=parsed,
            changed=True,
            previous_value="",
            rule="Rule-Based Address Prefix Parser",
            confidence=0.9,
        )

    return FieldEnrichmentOutcome(value="", changed=False, previous_value="")


def enrich_kategori_sektor(raw_category: str | None) -> FieldEnrichmentOutcome:
    """Deterministically normalize category via alias mapping without guessing from business names."""
    if not isinstance(raw_category, str):
        return FieldEnrichmentOutcome(value="", changed=False, previous_value="")

    cleaned = _normalize_whitespace(raw_category)
    if not cleaned:
        return FieldEnrichmentOutcome(value="", changed=False, previous_value="")

    canonical = CATEGORY_ALIAS_MAP.get(cleaned.lower())
    if canonical is None:
        return FieldEnrichmentOutcome(
            value=cleaned,
            changed=False,
            previous_value=cleaned,
        )

    if canonical == cleaned:
        return FieldEnrichmentOutcome(
            value=canonical,
            changed=False,
            previous_value=cleaned,
        )

    return FieldEnrichmentOutcome(
        value=canonical,
        changed=True,
        previous_value=cleaned,
        rule="Canonical Category Alias Map",
        confidence=1.0,
    )


class KKIEnricher:
    """Stage 4 deterministic enricher for `kabupaten_kota` and `kategori_sektor`."""

    def enrich_record(
        self,
        *,
        run_id: str,
        record_index: int,
        record: UmkmCleanRecord,
        raw_data: dict[str, Any],
        timestamp: datetime,
    ) -> tuple[UmkmCleanRecord, list[UmkmEnrichmentLog]]:
        """Enrich a canonical `UmkmCleanRecord` and emit `UmkmEnrichmentLog` entries."""
        updates: dict[str, Any] = {}
        logs: list[UmkmEnrichmentLog] = []
        source_ref = record.source_primary or "KKI Enrichment Layer"

        city_outcome = enrich_kabupaten_kota(
            raw_data=raw_data,
            alamat_lengkap=record.alamat_lengkap,
            existing_kabupaten_kota=record.kabupaten_kota,
        )
        if city_outcome.changed and city_outcome.rule:
            updates["kabupaten_kota"] = city_outcome.value
            logs.append(
                UmkmEnrichmentLog(
                    id_log=f"ENR-{run_id}-{record_index:03d}-kabupaten_kota",
                    id_umkm=record.id_umkm,
                    nama_usaha=record.nama_usaha,
                    field_diperkaya="kabupaten_kota",
                    nilai_lama=city_outcome.previous_value or "(kosong)",
                    nilai_baru=city_outcome.value,
                    sumber_pengaya=source_ref,
                    metode_matching=city_outcome.rule,
                    confidence_score=city_outcome.confidence,
                    action_status="ENRICHED",
                    timestamp_enrichment=timestamp,
                )
            )

        sector_outcome = enrich_kategori_sektor(record.kategori_sektor)
        if sector_outcome.changed and sector_outcome.rule:
            updates["kategori_sektor"] = sector_outcome.value
            logs.append(
                UmkmEnrichmentLog(
                    id_log=f"ENR-{run_id}-{record_index:03d}-kategori_sektor",
                    id_umkm=record.id_umkm,
                    nama_usaha=record.nama_usaha,
                    field_diperkaya="kategori_sektor",
                    nilai_lama=sector_outcome.previous_value or "(kosong)",
                    nilai_baru=sector_outcome.value,
                    sumber_pengaya=source_ref,
                    metode_matching=sector_outcome.rule,
                    confidence_score=sector_outcome.confidence,
                    action_status="ENRICHED",
                    timestamp_enrichment=timestamp,
                )
            )

        enriched_record = record.model_copy(update=updates) if updates else record
        return enriched_record, logs

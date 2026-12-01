"""Stage 6 — Deterministic Data Quality Scoring (DQS) for UMKM records.

Evaluates each transformed `UmkmCleanRecord` across three active weighted dimensions:
- Completeness (45%)
- Validity (35%)
- Consistency (20%)

Uniqueness and Freshness are surfaced as informational `UNAVAILABLE` dimensions
(weight 0.0, score None) rather than applying speculative penalties.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from enum import Enum
from typing import Any

from app.connectors.kki_scraper import KKIScraper
from app.schemas.umkm import RawUmkmDocument, UmkmCleanRecord
from app.transforms.kki_enrichment import CATEGORY_ALIAS_MAP

WEIGHT_COMPLETENESS = 0.45
WEIGHT_VALIDITY = 0.35
WEIGHT_CONSISTENCY = 0.20

CANONICAL_CATEGORIES = frozenset(CATEGORY_ALIAS_MAP.values())
_PLACEHOLDERS = frozenset({"-", "--", "n/a", "na", "null", "none", "unknown", "tidak ada"})
_ADMIN_CITY_PATTERN = re.compile(
    r"^(Kota|Kabupaten)\s+[A-Z][a-z]+(?:\s+[A-Z][a-z]+)*$"
)


class FieldQualityStatus(str, Enum):
    """Granular status distinguishing valid, missing, invalid, optional, and unavailable data."""

    VALID = "VALID"
    MISSING = "MISSING"
    INVALID = "INVALID"
    NOT_APPLICABLE = "NOT_APPLICABLE"
    UNAVAILABLE = "UNAVAILABLE"


@dataclass(frozen=True)
class FieldQualityAssessment:
    """Per-field or per-check assessment inside a DQS dimension."""

    field_name: str
    dimension: str
    status: FieldQualityStatus
    weight: float
    score_contribution: float
    included_in_denominator: bool
    rule: str
    reason_code: str
    detail: str


@dataclass(frozen=True)
class DimensionScore:
    """Aggregated score for a single data quality dimension."""

    name: str
    weight: float
    score: float | None
    weighted_score: float
    status: FieldQualityStatus
    earned_weight: float
    possible_weight: float
    checks: tuple[FieldQualityAssessment, ...] = ()
    note: str = ""


@dataclass(frozen=True)
class DataQualityAssessment:
    """Full deterministic DQS breakdown for one `UmkmCleanRecord`."""

    record_id: str
    overall_score: float
    grade: str
    dimensions: dict[str, DimensionScore]
    field_assessments: tuple[FieldQualityAssessment, ...]
    missing_fields: tuple[str, ...]
    invalid_fields: tuple[str, ...]
    issues: tuple[str, ...]
    reason_codes: tuple[str, ...]
    active_weight_total: float = 1.0


def _clean_text(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    return " ".join(value.split())


def _is_placeholder(text: str) -> bool:
    return text.lower() in _PLACEHOLDERS


def _has_letter(text: str) -> bool:
    return any(ch.isalpha() for ch in text)


def _has_alnum(text: str) -> bool:
    return any(ch.isalnum() for ch in text)


def _has_digit(text: str) -> bool:
    return any(ch.isdigit() for ch in text)


def _is_finite_number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    )


def _compute_grade(score: float) -> str:
    if score >= 90.0:
        return "A"
    if score >= 80.0:
        return "B"
    if score >= 70.0:
        return "C"
    if score >= 60.0:
        return "D"
    return "F"


class KKIDataQualityScorer:
    """Deterministic, reproducible 0-100 DQS evaluator for `UmkmCleanRecord`."""

    @staticmethod
    def _evaluate_completeness(record: UmkmCleanRecord) -> DimensionScore:
        checks: list[FieldQualityAssessment] = []

        core_and_secondary: list[tuple[str, float, str]] = [
            ("nama_usaha", 2.0, "core_non_empty"),
            ("nomor_kontak", 2.0, "core_non_empty"),
            ("alamat_lengkap", 1.5, "core_non_empty"),
            ("kabupaten_kota", 1.5, "core_non_empty"),
            ("provinsi", 1.5, "core_non_empty"),
            ("kategori_sektor", 1.5, "core_non_empty"),
            ("nama_pemilik", 1.0, "secondary_non_empty"),
        ]

        for field_name, weight, rule in core_and_secondary:
            val = _clean_text(getattr(record, field_name, None))
            if val:
                checks.append(
                    FieldQualityAssessment(
                        field_name=field_name,
                        dimension="completeness",
                        status=FieldQualityStatus.VALID,
                        weight=weight,
                        score_contribution=weight,
                        included_in_denominator=True,
                        rule=rule,
                        reason_code="COMPLETENESS_PRESENT",
                        detail=f"Field `{field_name}` terisi",
                    )
                )
            else:
                checks.append(
                    FieldQualityAssessment(
                        field_name=field_name,
                        dimension="completeness",
                        status=FieldQualityStatus.MISSING,
                        weight=weight,
                        score_contribution=0.0,
                        included_in_denominator=True,
                        rule=rule,
                        reason_code=f"MISSING_{field_name.upper()}",
                        detail=f"Field `{field_name}` kosong",
                    )
                )

        # Optional email: mild weight 0.5, counted as MISSING (included in denominator) when absent
        email_val = _clean_text(record.email)
        if email_val:
            checks.append(
                FieldQualityAssessment(
                    field_name="email",
                    dimension="completeness",
                    status=FieldQualityStatus.VALID,
                    weight=0.5,
                    score_contribution=0.5,
                    included_in_denominator=True,
                    rule="optional_non_empty",
                    reason_code="COMPLETENESS_PRESENT",
                    detail="Field opsional `email` terisi",
                )
            )
        else:
            checks.append(
                FieldQualityAssessment(
                    field_name="email",
                    dimension="completeness",
                    status=FieldQualityStatus.MISSING,
                    weight=0.5,
                    score_contribution=0.0,
                    included_in_denominator=True,
                    rule="optional_non_empty",
                    reason_code="MISSING_OPTIONAL_EMAIL",
                    detail="Field opsional `email` tidak diisi",
                )
            )

        # Conditional coordinates: if BOTH are None, upstream geocoding is UNAVAILABLE
        # (excluded from denominator). If one is provided, the missing twin counts as MISSING.
        both_geo_none = record.latitude is None and record.longitude is None
        for coord_name, coord_val in (
            ("latitude", record.latitude),
            ("longitude", record.longitude),
        ):
            if both_geo_none:
                checks.append(
                    FieldQualityAssessment(
                        field_name=coord_name,
                        dimension="completeness",
                        status=FieldQualityStatus.UNAVAILABLE,
                        weight=0.5,
                        score_contribution=0.0,
                        included_in_denominator=False,
                        rule="conditional_geo_pair",
                        reason_code="GEO_UNAVAILABLE_FROM_SOURCE",
                        detail=f"Koordinat `{coord_name}` tidak tersedia dari sumber",
                    )
                )
            elif coord_val is not None:
                checks.append(
                    FieldQualityAssessment(
                        field_name=coord_name,
                        dimension="completeness",
                        status=FieldQualityStatus.VALID,
                        weight=0.5,
                        score_contribution=0.5,
                        included_in_denominator=True,
                        rule="conditional_geo_pair",
                        reason_code="COMPLETENESS_PRESENT",
                        detail=f"Field `{coord_name}` terisi",
                    )
                )
            else:
                checks.append(
                    FieldQualityAssessment(
                        field_name=coord_name,
                        dimension="completeness",
                        status=FieldQualityStatus.MISSING,
                        weight=0.5,
                        score_contribution=0.0,
                        included_in_denominator=True,
                        rule="conditional_geo_pair",
                        reason_code=f"MISSING_{coord_name.upper()}",
                        detail=f"Field `{coord_name}` kosong padahal pasangannya ada",
                    )
                )

        earned = sum(c.score_contribution for c in checks if c.included_in_denominator)
        possible = sum(c.weight for c in checks if c.included_in_denominator)
        dim_score = round((earned / possible) * 100.0, 2) if possible > 0 else 0.0
        weighted = round(dim_score * WEIGHT_COMPLETENESS, 4)

        return DimensionScore(
            name="completeness",
            weight=WEIGHT_COMPLETENESS,
            score=dim_score,
            weighted_score=weighted,
            status=FieldQualityStatus.VALID,
            earned_weight=earned,
            possible_weight=possible,
            checks=tuple(checks),
            note="Evaluates presence of 10 business attributes (metadata excluded).",
        )

    @staticmethod
    def _evaluate_validity(record: UmkmCleanRecord) -> DimensionScore:
        checks: list[FieldQualityAssessment] = []

        # Mandatory business name is always included in validity denominator
        biz_name = _clean_text(record.nama_usaha)
        biz_ok = bool(
            biz_name
            and len(biz_name) >= 2
            and _has_alnum(biz_name)
            and not _is_placeholder(biz_name)
        )
        checks.append(
            FieldQualityAssessment(
                field_name="nama_usaha",
                dimension="validity",
                status=FieldQualityStatus.VALID if biz_ok else FieldQualityStatus.INVALID,
                weight=1.5,
                score_contribution=1.5 if biz_ok else 0.0,
                included_in_denominator=True,
                rule="non_empty_business_name",
                reason_code="VALID_BUSINESS_NAME" if biz_ok else "INVALID_BUSINESS_NAME",
                detail="Nama usaha valid" if biz_ok else "Nama usaha kosong atau tidak valid",
            )
        )

        # Phone validity (strict E.164 when populated)
        phone_raw = record.nomor_kontak.strip() if isinstance(record.nomor_kontak, str) else ""
        if phone_raw:
            normalized_phone = KKIScraper.normalize_phone(phone_raw)
            phone_ok = bool(normalized_phone and normalized_phone == phone_raw)
            checks.append(
                FieldQualityAssessment(
                    field_name="nomor_kontak",
                    dimension="validity",
                    status=FieldQualityStatus.VALID if phone_ok else FieldQualityStatus.INVALID,
                    weight=2.0,
                    score_contribution=2.0 if phone_ok else 0.0,
                    included_in_denominator=True,
                    rule="e164_phone_format",
                    reason_code="VALID_PHONE_E164" if phone_ok else "INVALID_PHONE_E164",
                    detail="Nomor kontak memenuhi format E.164" if phone_ok else "Nomor kontak tidak valid / bukan E.164",
                )
            )
        else:
            checks.append(
                FieldQualityAssessment(
                    field_name="nomor_kontak",
                    dimension="validity",
                    status=FieldQualityStatus.NOT_APPLICABLE,
                    weight=2.0,
                    score_contribution=0.0,
                    included_in_denominator=False,
                    rule="e164_phone_format",
                    reason_code="NOT_APPLICABLE_ABSENT",
                    detail="Nomor kontak kosong (dinilai pada Completeness)",
                )
            )

        # Email validity (when populated)
        email_raw = _clean_text(record.email)
        if email_raw:
            email_ok = KKIScraper.normalize_email(email_raw) is not None
            checks.append(
                FieldQualityAssessment(
                    field_name="email",
                    dimension="validity",
                    status=FieldQualityStatus.VALID if email_ok else FieldQualityStatus.INVALID,
                    weight=1.0,
                    score_contribution=1.0 if email_ok else 0.0,
                    included_in_denominator=True,
                    rule="email_syntax",
                    reason_code="VALID_EMAIL" if email_ok else "INVALID_EMAIL_FORMAT",
                    detail="Format email valid" if email_ok else "Format email tidak valid",
                )
            )
        else:
            checks.append(
                FieldQualityAssessment(
                    field_name="email",
                    dimension="validity",
                    status=FieldQualityStatus.NOT_APPLICABLE,
                    weight=1.0,
                    score_contribution=0.0,
                    included_in_denominator=False,
                    rule="email_syntax",
                    reason_code="NOT_APPLICABLE_ABSENT",
                    detail="Email tidak diisi",
                )
            )

        # Category validity against canonical taxonomy (when populated)
        cat_val = _clean_text(record.kategori_sektor)
        if cat_val:
            cat_ok = cat_val in CANONICAL_CATEGORIES
            checks.append(
                FieldQualityAssessment(
                    field_name="kategori_sektor",
                    dimension="validity",
                    status=FieldQualityStatus.VALID if cat_ok else FieldQualityStatus.INVALID,
                    weight=1.0,
                    score_contribution=1.0 if cat_ok else 0.0,
                    included_in_denominator=True,
                    rule="canonical_sector_taxonomy",
                    reason_code="VALID_CANONICAL_CATEGORY" if cat_ok else "NON_CANONICAL_CATEGORY",
                    detail=(
                        "Kategori sesuai taksonomi kanonik"
                        if cat_ok
                        else f"Kategori `{cat_val}` belum sesuai taksonomi kanonik"
                    ),
                )
            )
        else:
            checks.append(
                FieldQualityAssessment(
                    field_name="kategori_sektor",
                    dimension="validity",
                    status=FieldQualityStatus.NOT_APPLICABLE,
                    weight=1.0,
                    score_contribution=0.0,
                    included_in_denominator=False,
                    rule="canonical_sector_taxonomy",
                    reason_code="NOT_APPLICABLE_ABSENT",
                    detail="Kategori kosong",
                )
            )

        # Textual domain checks (when populated)
        text_rules: list[tuple[str, float, Any]] = [
            (
                "alamat_lengkap",
                1.0,
                lambda s: len(s) >= 5 and _has_letter(s) and not _is_placeholder(s),
            ),
            (
                "kabupaten_kota",
                1.0,
                lambda s: len(s) >= 3 and _has_letter(s) and not _has_digit(s) and not _is_placeholder(s),
            ),
            (
                "provinsi",
                1.0,
                lambda s: len(s) >= 3 and _has_letter(s) and not _has_digit(s) and not _is_placeholder(s),
            ),
            (
                "nama_pemilik",
                0.5,
                lambda s: len(s) >= 2 and _has_letter(s) and not _is_placeholder(s),
            ),
        ]
        for field_name, weight, predicate in text_rules:
            val = _clean_text(getattr(record, field_name, None))
            if val:
                ok = bool(predicate(val))
                checks.append(
                    FieldQualityAssessment(
                        field_name=field_name,
                        dimension="validity",
                        status=FieldQualityStatus.VALID if ok else FieldQualityStatus.INVALID,
                        weight=weight,
                        score_contribution=weight if ok else 0.0,
                        included_in_denominator=True,
                        rule="domain_text_validity",
                        reason_code=f"VALID_{field_name.upper()}" if ok else f"INVALID_{field_name.upper()}",
                        detail=f"Field `{field_name}` valid" if ok else f"Field `{field_name}` tidak valid",
                    )
                )
            else:
                checks.append(
                    FieldQualityAssessment(
                        field_name=field_name,
                        dimension="validity",
                        status=FieldQualityStatus.NOT_APPLICABLE,
                        weight=weight,
                        score_contribution=0.0,
                        included_in_denominator=False,
                        rule="domain_text_validity",
                        reason_code="NOT_APPLICABLE_ABSENT",
                        detail=f"Field `{field_name}` kosong",
                    )
                )

        # Coordinate range checks (inclusive [-90, 90] and [-180, 180], finite)
        for coord_name, coord_val, min_v, max_v in (
            ("latitude", record.latitude, -90.0, 90.0),
            ("longitude", record.longitude, -180.0, 180.0),
        ):
            if coord_val is not None:
                ok = _is_finite_number(coord_val) and (min_v <= float(coord_val) <= max_v)
                checks.append(
                    FieldQualityAssessment(
                        field_name=coord_name,
                        dimension="validity",
                        status=FieldQualityStatus.VALID if ok else FieldQualityStatus.INVALID,
                        weight=0.5,
                        score_contribution=0.5 if ok else 0.0,
                        included_in_denominator=True,
                        rule=f"wgs84_range_{min_v}_{max_v}",
                        reason_code=f"VALID_{coord_name.upper()}" if ok else f"OUT_OF_RANGE_{coord_name.upper()}",
                        detail=f"{coord_name} valid" if ok else f"{coord_name} di luar rentang [{min_v}, {max_v}] atau non-finite",
                    )
                )
            else:
                checks.append(
                    FieldQualityAssessment(
                        field_name=coord_name,
                        dimension="validity",
                        status=FieldQualityStatus.NOT_APPLICABLE,
                        weight=0.5,
                        score_contribution=0.0,
                        included_in_denominator=False,
                        rule=f"wgs84_range_{min_v}_{max_v}",
                        reason_code="NOT_APPLICABLE_ABSENT",
                        detail=f"{coord_name} tidak tersedia",
                    )
                )

        earned = sum(c.score_contribution for c in checks if c.included_in_denominator)
        possible = sum(c.weight for c in checks if c.included_in_denominator)
        dim_score = round((earned / possible) * 100.0, 2) if possible > 0 else 0.0
        weighted = round(dim_score * WEIGHT_VALIDITY, 4)

        return DimensionScore(
            name="validity",
            weight=WEIGHT_VALIDITY,
            score=dim_score,
            weighted_score=weighted,
            status=FieldQualityStatus.VALID,
            earned_weight=earned,
            possible_weight=possible,
            checks=tuple(checks),
            note="Evaluates syntactic, domain, and WGS84 bounds on populated fields.",
        )

    @staticmethod
    def _evaluate_consistency(record: UmkmCleanRecord) -> DimensionScore:
        checks: list[FieldQualityAssessment] = []

        # 1. Paired coordinates consistency
        if record.latitude is not None or record.longitude is not None:
            paired_ok = record.latitude is not None and record.longitude is not None
            checks.append(
                FieldQualityAssessment(
                    field_name="coordinates_pair",
                    dimension="consistency",
                    status=FieldQualityStatus.VALID if paired_ok else FieldQualityStatus.INVALID,
                    weight=1.5,
                    score_contribution=1.5 if paired_ok else 0.0,
                    included_in_denominator=True,
                    rule="paired_lat_lon",
                    reason_code="CONSISTENT_COORDINATE_PAIR" if paired_ok else "UNPAIRED_COORDINATES",
                    detail=(
                        "Latitude dan longitude tersedia berpasangan"
                        if paired_ok
                        else "Koordinat tidak berpasangan (salah satu None)"
                    ),
                )
            )
        else:
            checks.append(
                FieldQualityAssessment(
                    field_name="coordinates_pair",
                    dimension="consistency",
                    status=FieldQualityStatus.NOT_APPLICABLE,
                    weight=1.5,
                    score_contribution=0.0,
                    included_in_denominator=False,
                    rule="paired_lat_lon",
                    reason_code="NOT_APPLICABLE_ABSENT",
                    detail="Koordinat tidak tersedia",
                )
            )

        # 2. Phone canonical E.164 consistency
        if isinstance(record.nomor_kontak, str) and record.nomor_kontak.strip():
            raw_phone = record.nomor_kontak
            norm_phone = KKIScraper.normalize_phone(raw_phone)
            phone_consistent = bool(norm_phone and raw_phone == norm_phone)
            checks.append(
                FieldQualityAssessment(
                    field_name="nomor_kontak",
                    dimension="consistency",
                    status=FieldQualityStatus.VALID if phone_consistent else FieldQualityStatus.INVALID,
                    weight=1.5,
                    score_contribution=1.5 if phone_consistent else 0.0,
                    included_in_denominator=True,
                    rule="canonical_e164_phone_consistency",
                    reason_code=(
                        "CONSISTENT_E164_PHONE" if phone_consistent else "INCONSISTENT_PHONE_FORMAT"
                    ),
                    detail=(
                        "Nomor kontak konsisten dengan standar E.164"
                        if phone_consistent
                        else "Nomor kontak belum dinormalisasi ke format E.164"
                    ),
                )
            )
        else:
            checks.append(
                FieldQualityAssessment(
                    field_name="nomor_kontak",
                    dimension="consistency",
                    status=FieldQualityStatus.NOT_APPLICABLE,
                    weight=1.5,
                    score_contribution=0.0,
                    included_in_denominator=False,
                    rule="canonical_e164_phone_consistency",
                    reason_code="NOT_APPLICABLE_ABSENT",
                    detail="Nomor kontak kosong",
                )
            )

        # 3. Administrative city/regency format consistency (`Kota <Name>` / `Kabupaten <Name>`)
        city_val = _clean_text(record.kabupaten_kota)
        if city_val:
            raw_city = record.kabupaten_kota
            city_consistent = bool(
                raw_city == city_val and _ADMIN_CITY_PATTERN.match(city_val)
            )
            checks.append(
                FieldQualityAssessment(
                    field_name="kabupaten_kota",
                    dimension="consistency",
                    status=FieldQualityStatus.VALID if city_consistent else FieldQualityStatus.INVALID,
                    weight=1.5,
                    score_contribution=1.5 if city_consistent else 0.0,
                    included_in_denominator=True,
                    rule="canonical_admin_prefix_format",
                    reason_code=(
                        "CONSISTENT_ADMIN_AREA_FORMAT"
                        if city_consistent
                        else "INCONSISTENT_ADMIN_AREA_FORMAT"
                    ),
                    detail=(
                        "Format kabupaten/kota sesuai standar (`Kota`/`Kabupaten` + Title Case)"
                        if city_consistent
                        else "Format kabupaten/kota belum standar"
                    ),
                )
            )
        else:
            checks.append(
                FieldQualityAssessment(
                    field_name="kabupaten_kota",
                    dimension="consistency",
                    status=FieldQualityStatus.NOT_APPLICABLE,
                    weight=1.5,
                    score_contribution=0.0,
                    included_in_denominator=False,
                    rule="canonical_admin_prefix_format",
                    reason_code="NOT_APPLICABLE_ABSENT",
                    detail="Kabupaten/kota kosong",
                )
            )

        # 4. Canonical email consistency (trimmed lowercase)
        email_clean = _clean_text(record.email)
        if email_clean and isinstance(record.email, str):
            norm_email = KKIScraper.normalize_email(record.email)
            email_consistent = bool(norm_email and record.email == norm_email)
            checks.append(
                FieldQualityAssessment(
                    field_name="email",
                    dimension="consistency",
                    status=FieldQualityStatus.VALID if email_consistent else FieldQualityStatus.INVALID,
                    weight=0.5,
                    score_contribution=0.5 if email_consistent else 0.0,
                    included_in_denominator=True,
                    rule="canonical_email_lowercase",
                    reason_code=(
                        "CONSISTENT_EMAIL_FORMAT" if email_consistent else "INCONSISTENT_EMAIL_FORMAT"
                    ),
                    detail=(
                        "Email konsisten lowercase tanpa spasi"
                        if email_consistent
                        else "Email mengandung huruf besar/spasi atau prefix mailto"
                    ),
                )
            )
        else:
            checks.append(
                FieldQualityAssessment(
                    field_name="email",
                    dimension="consistency",
                    status=FieldQualityStatus.NOT_APPLICABLE,
                    weight=0.5,
                    score_contribution=0.0,
                    included_in_denominator=False,
                    rule="canonical_email_lowercase",
                    reason_code="NOT_APPLICABLE_ABSENT",
                    detail="Email kosong",
                )
            )

        earned = sum(c.score_contribution for c in checks if c.included_in_denominator)
        possible = sum(c.weight for c in checks if c.included_in_denominator)
        dim_score = round((earned / possible) * 100.0, 2) if possible > 0 else 0.0
        weighted = round(dim_score * WEIGHT_CONSISTENCY, 4)

        return DimensionScore(
            name="consistency",
            weight=WEIGHT_CONSISTENCY,
            score=dim_score,
            weighted_score=weighted,
            status=FieldQualityStatus.VALID,
            earned_weight=earned,
            possible_weight=possible,
            checks=tuple(checks),
            note="Evaluates cross-field and canonical format consistency.",
        )

    def score_record(self, record: UmkmCleanRecord) -> DataQualityAssessment:
        """Compute deterministic 0-100 DQS and detailed field breakdown for one record."""
        comp = self._evaluate_completeness(record)
        val = self._evaluate_validity(record)
        con = self._evaluate_consistency(record)

        uniqueness = DimensionScore(
            name="uniqueness",
            weight=0.0,
            score=None,
            weighted_score=0.0,
            status=FieldQualityStatus.UNAVAILABLE,
            earned_weight=0.0,
            possible_weight=0.0,
            note="Corpus-level duplicate detection is handled separately in Stage 5 without speculative DQS penalty.",
        )
        freshness = DimensionScore(
            name="freshness",
            weight=0.0,
            score=None,
            weighted_score=0.0,
            status=FieldQualityStatus.UNAVAILABLE,
            earned_weight=0.0,
            possible_weight=0.0,
            note="Source modification timestamp is unavailable on UmkmCleanRecord (`updated_at` reflects ETL time).",
        )

        raw_overall = comp.weighted_score + val.weighted_score + con.weighted_score
        overall = round(max(0.0, min(100.0, raw_overall)), 1)

        all_checks = (*comp.checks, *val.checks, *con.checks)
        missing_fields = tuple(
            dict.fromkeys(
                c.field_name for c in comp.checks if c.status == FieldQualityStatus.MISSING
            )
        )
        invalid_fields = tuple(
            dict.fromkeys(
                c.field_name
                for c in (*val.checks, *con.checks)
                if c.status == FieldQualityStatus.INVALID
            )
        )
        issues = tuple(
            c.detail
            for c in all_checks
            if c.status in (FieldQualityStatus.MISSING, FieldQualityStatus.INVALID)
        )
        reason_codes = tuple(
            dict.fromkeys(
                c.reason_code
                for c in all_checks
                if c.status in (FieldQualityStatus.MISSING, FieldQualityStatus.INVALID)
            )
        )

        return DataQualityAssessment(
            record_id=record.id_umkm,
            overall_score=overall,
            grade=_compute_grade(overall),
            dimensions={
                "completeness": comp,
                "validity": val,
                "consistency": con,
                "uniqueness": uniqueness,
                "freshness": freshness,
            },
            field_assessments=all_checks,
            missing_fields=missing_fields,
            invalid_fields=invalid_fields,
            issues=issues,
            reason_codes=reason_codes,
            active_weight_total=round(
                WEIGHT_COMPLETENESS + WEIGHT_VALIDITY + WEIGHT_CONSISTENCY, 4
            ),
        )

    @staticmethod
    def compute_raw_completeness_pct(raw_docs: list[RawUmkmDocument]) -> float:
        """Compute average raw-field completeness (%) across `RawUmkmDocument` entries."""
        if not raw_docs:
            return 0.0

        doc_scores: list[float] = []
        for doc in raw_docs:
            payload = doc.raw_payload if isinstance(doc.raw_payload, dict) else {}
            raw_data = payload.get("raw_data") if isinstance(payload.get("raw_data"), dict) else {}

            nama = _clean_text(raw_data.get("business_name")) or _clean_text(
                payload.get("nama_usaha")
            )
            owner = _clean_text(raw_data.get("owner_name"))
            cat = _clean_text(raw_data.get("category"))
            addr = _clean_text(raw_data.get("address"))
            reg = _clean_text(raw_data.get("region"))
            email = _clean_text(raw_data.get("email"))

            phones_val = raw_data.get("phone_numbers")
            has_phone = isinstance(phones_val, list) and any(
                bool(_clean_text(item)) for item in phones_val
            )

            fields = [nama, owner, cat, addr, reg, email, "ok" if has_phone else ""]
            filled = sum(1 for item in fields if item)
            doc_scores.append((filled / len(fields)) * 100.0)

        return round(sum(doc_scores) / len(doc_scores), 1)

    def score_batch(
        self,
        clean_records: list[UmkmCleanRecord],
        raw_docs: list[RawUmkmDocument] | None = None,
    ) -> tuple[list[UmkmCleanRecord], list[DataQualityAssessment], dict[str, float]]:
        """Score a batch of `UmkmCleanRecord`s immutably and compute batch DQ metrics."""
        raw_comp_pct = self.compute_raw_completeness_pct(raw_docs or [])

        if not clean_records:
            return (
                [],
                [],
                {
                    "raw_completeness_pct": raw_comp_pct,
                    "clean_completeness_pct": 0.0,
                    "phone_validity_pct": 0.0,
                    "avg_dq_score": 0.0,
                },
            )

        scored_records: list[UmkmCleanRecord] = []
        assessments: list[DataQualityAssessment] = []
        clean_comp_scores: list[float] = []
        valid_phone_count = 0

        for record in clean_records:
            assessment = self.score_record(record)
            assessments.append(assessment)
            scored_records.append(
                record.model_copy(update={"data_quality_score": assessment.overall_score})
            )

            comp_score = assessment.dimensions["completeness"].score
            if comp_score is not None:
                clean_comp_scores.append(comp_score)

            if isinstance(record.nomor_kontak, str) and record.nomor_kontak.strip():
                norm_phone = KKIScraper.normalize_phone(record.nomor_kontak)
                if norm_phone and norm_phone == record.nomor_kontak:
                    valid_phone_count += 1

        n = len(clean_records)
        avg_clean_comp = round(sum(clean_comp_scores) / n, 1)
        phone_val_pct = round((valid_phone_count / n) * 100.0, 1)
        avg_dq = round(sum(r.data_quality_score for r in scored_records) / n, 1)

        return (
            scored_records,
            assessments,
            {
                "raw_completeness_pct": raw_comp_pct,
                "clean_completeness_pct": avg_clean_comp,
                "phone_validity_pct": phone_val_pct,
                "avg_dq_score": avg_dq,
            },
        )

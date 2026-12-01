"""Basic deterministic TransformPort implementation for KKI raw UMKM documents."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

from pydantic import ValidationError

from app.schemas.umkm import (
    RawUmkmDocument,
    RejectedRecord,
    TransformResult,
    UmkmCleanRecord,
    UmkmEnrichmentLog,
)
from app.transforms.kki_dqs import DataQualityAssessment, KKIDataQualityScorer
from app.transforms.kki_enrichment import KKIEnricher
from app.transforms.kki_matcher import EntityMatchDecision, KKIFuzzyMatcher

logger = logging.getLogger(__name__)


def _clean_str(value: Any) -> str | None:
    """Trim string whitespace and normalize blank strings or non-strings to None."""
    if not isinstance(value, str):
        return None
    stripped = value.strip()
    return stripped or None


def _extract_phone(
    normalized_data: dict[str, Any], raw_data: dict[str, Any]
) -> str | None:
    """Select the primary normalized phone number, falling back to raw phone entries."""
    primary = _clean_str(normalized_data.get("primary_phone_e164"))
    if primary:
        return primary

    normalized_list = normalized_data.get("phone_numbers_e164")
    if isinstance(normalized_list, list):
        for item in normalized_list:
            cleaned = _clean_str(item)
            if cleaned:
                return cleaned

    raw_list = raw_data.get("phone_numbers")
    if isinstance(raw_list, list):
        for item in raw_list:
            cleaned = _clean_str(item)
            if cleaned:
                return cleaned

    return None


class KKIBasicTransformer:
    """Basic production `TransformPort` mapping KKI raw documents to `UmkmCleanRecord`."""

    def __init__(
        self,
        enricher: KKIEnricher | None = None,
        matcher: KKIFuzzyMatcher | None = None,
        scorer: KKIDataQualityScorer | None = None,
    ) -> None:
        self._enricher = enricher
        self._matcher = matcher
        self._scorer = scorer
        self.last_match_results: list[EntityMatchDecision] = []
        self.last_quality_assessments: list[DataQualityAssessment] = []

    async def transform_batch(
        self,
        run_id: str,
        batch_id: str,
        raw_docs: list[RawUmkmDocument],
        existing_clean: list[UmkmCleanRecord],
    ) -> TransformResult:
        """Deterministically transform KKI `RawUmkmDocument` entries into canonical records."""
        if not run_id or not run_id.strip():
            raise ValueError("run_id must be a non-empty string")
        if not batch_id or not batch_id.strip():
            raise ValueError("batch_id must be a non-empty string")

        self.last_match_results = []
        self.last_quality_assessments = []
        now = datetime.now(timezone.utc)
        clean_records: list[UmkmCleanRecord] = []
        enrichment_logs: list[UmkmEnrichmentLog] = []
        rejected_records: list[RejectedRecord] = []

        for idx, doc in enumerate(raw_docs, start=1):
            reject_id = f"REJ-{run_id}-{idx:03d}"
            source_id_clean = _clean_str(doc.source_id)
            fallback_source_id = source_id_clean or f"unknown-{idx}"

            payload = doc.raw_payload
            if not isinstance(payload, dict):
                logger.warning(
                    "Malformed raw_payload (bukan dict) pada source_id=%s",
                    fallback_source_id,
                )
                rejected_records.append(
                    RejectedRecord(
                        reject_id=reject_id,
                        run_id=run_id,
                        source_id=fallback_source_id,
                        nama_usaha=fallback_source_id,
                        raw_reason="raw_payload bukan object/dict yang valid",
                        failed_rule="MALFORMED_RAW_PAYLOAD",
                        created_at=now,
                    )
                )
                continue

            raw_data_obj = payload.get("raw_data")
            norm_data_obj = payload.get("normalized_data")
            prov_obj = payload.get("provenance")

            if (
                (raw_data_obj is not None and not isinstance(raw_data_obj, dict))
                or (norm_data_obj is not None and not isinstance(norm_data_obj, dict))
                or (prov_obj is not None and not isinstance(prov_obj, dict))
            ):
                fallback_name = _clean_str(payload.get("nama_usaha")) or fallback_source_id
                logger.warning(
                    "Malformed nested section pada raw_payload source_id=%s",
                    fallback_source_id,
                )
                rejected_records.append(
                    RejectedRecord(
                        reject_id=reject_id,
                        run_id=run_id,
                        source_id=fallback_source_id,
                        nama_usaha=fallback_name,
                        raw_reason="Bagian raw_data, normalized_data, atau provenance tidak bertipe dict",
                        failed_rule="MALFORMED_RAW_PAYLOAD",
                        created_at=now,
                    )
                )
                continue

            raw_data: dict[str, Any] = raw_data_obj or {}
            normalized_data: dict[str, Any] = norm_data_obj or {}
            provenance: dict[str, Any] = prov_obj or {}

            if not source_id_clean:
                fallback_name = (
                    _clean_str(normalized_data.get("business_name"))
                    or _clean_str(raw_data.get("business_name"))
                    or _clean_str(payload.get("nama_usaha"))
                    or fallback_source_id
                )
                logger.warning("Missing source_id pada dokumen indeks %d", idx)
                rejected_records.append(
                    RejectedRecord(
                        reject_id=reject_id,
                        run_id=run_id,
                        source_id=fallback_source_id,
                        nama_usaha=fallback_name,
                        raw_reason="source_id kosong atau tidak valid",
                        failed_rule="MISSING_SOURCE_ID",
                        created_at=now,
                    )
                )
                continue

            nama_usaha = (
                _clean_str(normalized_data.get("business_name"))
                or _clean_str(raw_data.get("business_name"))
                or _clean_str(payload.get("nama_usaha"))
            )
            if not nama_usaha:
                logger.warning(
                    "Missing nama usaha pada dokumen source_id=%s", source_id_clean
                )
                rejected_records.append(
                    RejectedRecord(
                        reject_id=reject_id,
                        run_id=run_id,
                        source_id=source_id_clean,
                        nama_usaha=source_id_clean,
                        raw_reason="Nama usaha wajib diisi dan tidak boleh kosong",
                        failed_rule="MISSING_BUSINESS_NAME",
                        created_at=now,
                    )
                )
                continue

            try:
                record = UmkmCleanRecord(
                    id_umkm=source_id_clean,
                    nama_usaha=nama_usaha,
                    nama_pemilik=_clean_str(raw_data.get("owner_name")) or "",
                    kategori_sektor=_clean_str(raw_data.get("category")) or "",
                    alamat_lengkap=_clean_str(raw_data.get("address")) or "",
                    kabupaten_kota=_clean_str(raw_data.get("kabupaten_kota")) or "",
                    provinsi=_clean_str(raw_data.get("region")) or "",
                    nomor_kontak=_extract_phone(normalized_data, raw_data),
                    email=(
                        _clean_str(normalized_data.get("email"))
                        or _clean_str(raw_data.get("email"))
                    ),
                    latitude=None,
                    longitude=None,
                    status_kurasi_bi="Terverifikasi",
                    data_quality_score=0.0,
                    updated_at=now,
                    source_primary=(
                        _clean_str(provenance.get("source_name"))
                        or _clean_str(doc.source_name)
                        or ""
                    ),
                    mongo_raw_id=_clean_str(doc.id),
                )
            except (ValidationError, TypeError, ValueError) as exc:
                logger.error(
                    "Gagal membangun UmkmCleanRecord untuk source_id=%s: %s",
                    source_id_clean,
                    exc,
                )
                rejected_records.append(
                    RejectedRecord(
                        reject_id=reject_id,
                        run_id=run_id,
                        source_id=source_id_clean,
                        nama_usaha=nama_usaha,
                        raw_reason=f"Validasi canonical gagal: {exc}",
                        failed_rule="TRANSFORM_VALIDATION_ERROR",
                        created_at=now,
                    )
                )
                continue

            if self._enricher is not None:
                record, record_logs = self._enricher.enrich_record(
                    run_id=run_id,
                    record_index=idx,
                    record=record,
                    raw_data=raw_data,
                    timestamp=now,
                )
                enrichment_logs.extend(record_logs)

            clean_records.append(record)

        dq_metrics = {
            "raw_completeness_pct": 0.0,
            "clean_completeness_pct": 0.0,
            "phone_validity_pct": 0.0,
            "avg_dq_score": 0.0,
        }
        if self._scorer is not None:
            clean_records, self.last_quality_assessments, dq_metrics = (
                self._scorer.score_batch(clean_records, raw_docs=raw_docs)
            )

        if self._matcher is not None:
            self.last_match_results = self._matcher.match_batch(
                clean_records, existing_clean
            )

        return TransformResult(
            clean_records=clean_records,
            enrichment_logs=enrichment_logs,
            rejected_records=rejected_records,
            merged_count=0,
            raw_completeness_pct=dq_metrics["raw_completeness_pct"],
            clean_completeness_pct=dq_metrics["clean_completeness_pct"],
            phone_validity_pct=dq_metrics["phone_validity_pct"],
            avg_dq_score=dq_metrics["avg_dq_score"],
        )

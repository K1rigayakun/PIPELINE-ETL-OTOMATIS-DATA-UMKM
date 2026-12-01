"""Envelope validation and normalization prior to MongoDB bulk write."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from modules.mongodb.ingest.hashing import (
    compute_deterministic_doc_id,
    compute_entity_key,
    compute_payload_hash,
)

SCHEMA_VERSION = "1.0.0"


class EnvelopeValidationError(ValueError):
    """Raised when an input record fails mandatory provenance envelope rules."""


def _parse_utc_datetime(value: Any, field_name: str) -> datetime:
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str) and value.strip():
        normalized = value.strip().replace("Z", "+00:00")
        try:
            dt = datetime.fromisoformat(normalized)
        except ValueError as exc:
            raise EnvelopeValidationError(f"{field_name} bukan format ISO-8601 valid: {value}") from exc
    else:
        raise EnvelopeValidationError(f"{field_name} wajib ada dan bertipe datetime/ISO string")

    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _detect_partial_payload(raw_payload: dict[str, Any]) -> bool:
    """Check whether notable optional fields inside raw_payload are empty/null/'-'."""
    sektor = raw_payload.get("sektor_usaha")
    for key in ("kecamatan", "koordinat_peta", "kontak_telepon", "email"):
        if key in raw_payload and raw_payload[key] in ("", "-", None):
            return True
    if isinstance(sektor, dict) and "kegiatan_utama" in sektor and sektor["kegiatan_utama"] in ("", "-", None):
        return True
    return False


def build_raw_document(
    record: Any,
    batch_id: str,
    valid_reliabilities: set[str],
    ingested_at: datetime | None = None,
) -> dict[str, Any]:
    """Validate envelope fields and construct an immutable raw_umkm_documents document."""
    if not isinstance(record, dict):
        raise EnvelopeValidationError("Record input harus berupa JSON object / dict")

    source_id = record.get("source_id")
    if not isinstance(source_id, str) or not source_id.strip():
        raise EnvelopeValidationError("source_id kosong atau tidak bertipe string")

    source_name = record.get("source_name")
    if not isinstance(source_name, str) or not source_name.strip():
        raise EnvelopeValidationError("source_name kosong atau tidak bertipe string")

    source_url = record.get("source_url")
    if not isinstance(source_url, str) or not source_url.strip():
        raise EnvelopeValidationError("source_url kosong atau tidak bertipe string")

    data_origin = record.get("data_origin")
    if data_origin != "synthetic":
        raise EnvelopeValidationError(
            f"data_origin harus bernilai 'synthetic' (ditemukan: {data_origin!r})"
        )

    reliability = record.get("source_reliability", "unverified_manual")
    if reliability not in valid_reliabilities:
        raise EnvelopeValidationError(
            f"source_reliability '{reliability}' tidak terdaftar di mapping konfigurasi"
        )

    raw_payload = record.get("raw_payload")
    if not isinstance(raw_payload, dict) or len(raw_payload) == 0:
        raise EnvelopeValidationError("raw_payload wajib berupa JSON object tidak kosong")

    extracted_at = _parse_utc_datetime(record.get("extracted_at"), "extracted_at")
    ingest_ts = ingested_at or datetime.now(timezone.utc)

    payload_hash = compute_payload_hash(raw_payload)
    entity_key = compute_entity_key(source_name, source_id)
    doc_id = compute_deterministic_doc_id(source_name, source_id, payload_hash)

    return {
        "_id": doc_id,
        "entity_key": entity_key,
        "source_id": source_id.strip(),
        "source_name": source_name.strip(),
        "source_url": source_url.strip(),
        "source_format": str(record.get("source_format") or "unknown"),
        "extracted_at": extracted_at,
        "ingested_at": ingest_ts,
        "batch_id": batch_id,
        "payload_hash": payload_hash,
        "schema_version": SCHEMA_VERSION,
        "data_origin": "synthetic",
        "source_reliability": reliability,
        "ingest_status": "partial" if _detect_partial_payload(raw_payload) else "valid",
        "raw_payload": raw_payload,
    }

"""Deterministic ID and canonical payload hashing utilities (full 64-char SHA-256)."""

from __future__ import annotations

import hashlib
import json
from typing import Any


def compute_payload_hash(raw_payload: dict[str, Any]) -> str:
    """Return SHA-256 hex digest of canonical JSON representation of raw_payload."""
    canonical = json.dumps(
        raw_payload,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def compute_entity_key(source_name: str, source_id: str) -> str:
    """Return stable logical entity identifier across versions."""
    return f"{source_name.strip()}:{source_id.strip()}"


def compute_deterministic_doc_id(
    source_name: str,
    source_id: str,
    payload_hash: str,
) -> str:
    """Return deterministic full 64-char SHA-256 hex ID per snapshot version (fits Postgres VARCHAR(64))."""
    material = f"{source_name.strip()}|{source_id.strip()}|{payload_hash}"
    return hashlib.sha256(material.encode("utf-8")).hexdigest()

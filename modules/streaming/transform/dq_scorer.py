"""Data Quality Score Calculator (0-100) and Completeness Evaluator."""

from __future__ import annotations

import math
from typing import Any


def _valid_coords(latitude: float | None, longitude: float | None) -> bool:
    return (
        latitude is not None
        and longitude is not None
        and math.isfinite(latitude)
        and math.isfinite(longitude)
        and -90.0 <= latitude <= 90.0
        and -180.0 <= longitude <= 180.0
    )


def compute_raw_completeness(payload: dict[str, Any]) -> float:
    """Measure raw completeness percentage across key UMKM attributes."""
    fields = [
        payload.get("nama_usaha"),
        payload.get("pemilik") or payload.get("nama_pemilik"),
        payload.get("alamat") or payload.get("alamat_lengkap"),
        payload.get("kontak") or payload.get("nomor_kontak"),
        payload.get("email"),
        payload.get("lat") if payload.get("lat") is not None else payload.get("latitude"),
    ]
    present = sum(1 for f in fields if f not in (None, "", "-"))
    return round((present / len(fields)) * 100.0, 1)


def compute_clean_dq_score(
    nama_usaha: str,
    nama_pemilik: str,
    alamat_lengkap: str,
    nomor_kontak: str | None,
    phone_valid: bool,
    email: str | None,
    latitude: float | None,
    longitude: float | None,
    sektor: str,
) -> tuple[float, float]:
    """Return (clean_completeness_pct, weighted_dq_score_0_100)."""
    checks = [
        bool(nama_usaha.strip()),
        bool(nama_pemilik.strip()),
        bool(alamat_lengkap.strip()),
        bool(nomor_kontak and phone_valid),
        bool(email and "@" in email and "." in email.split("@", 1)[-1]),
        _valid_coords(latitude, longitude),
    ]
    completeness_pct = round((sum(1 for ok in checks if ok) / len(checks)) * 100.0, 1)

    score = 0.0
    score += 20.0 if checks[0] else 0.0
    score += 10.0 if checks[1] else 0.0
    score += 20.0 if checks[2] else 0.0
    score += 25.0 if checks[3] else 0.0
    score += 10.0 if checks[4] else 0.0
    score += 10.0 if checks[5] else 0.0
    score += 5.0 if bool(sektor.strip()) else 0.0

    return completeness_pct, round(min(100.0, score), 1)

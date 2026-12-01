"""Standardizers for ITU-T E.164 (+62) phone numbers, addresses, legal prefixes, and sectors."""

from __future__ import annotations

import re

E164_ID_PATTERN = re.compile(r"^\+62[1-9][0-9]{6,14}$")
LEGAL_PREFIX_PATTERN = re.compile(r"^(cv|pt|ud|pd|galeri|toko)\.?\s+", flags=re.IGNORECASE)

SECTOR_HARMONIZATION: dict[str, str] = {
    "f&b": "Kuliner & F&B",
    "kuliner": "Kuliner & F&B",
    "kuliner & f&b": "Kuliner & F&B",
    "olahan pangan": "Kuliner & F&B",
    "makanan": "Kuliner & F&B",
    "minuman": "Kuliner & F&B",
    "wastra": "Fashion & Wastra",
    "fashion": "Fashion & Wastra",
    "fashion & wastra": "Fashion & Wastra",
    "batik": "Fashion & Wastra",
    "tenun": "Fashion & Wastra",
    "kerajinan": "Kriya & Kerajinan",
    "kriya": "Kriya & Kerajinan",
    "kriya & kerajinan": "Kriya & Kerajinan",
    "perkebunan": "Agribisnis",
    "pertanian": "Agribisnis",
    "perikanan": "Agribisnis",
    "peternakan": "Agribisnis",
    "agribisnis": "Agribisnis",
    "perdagangan": "Jasa & Lainnya",
    "jasa": "Jasa & Lainnya",
    "jasa & lainnya": "Jasa & Lainnya",
}

_ADDR_REPLACEMENTS: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"\bJln\.?\s*", re.IGNORECASE), "Jl. "),
    (re.compile(r"\bJalan\s+", re.IGNORECASE), "Jl. "),
    (re.compile(r"\bKp\.?\s*", re.IGNORECASE), "Kp. "),
    (re.compile(r"\bKampung\s+", re.IGNORECASE), "Kp. "),
    (re.compile(r"\bKec\.?\s*", re.IGNORECASE), "Kec. "),
    (re.compile(r"\bKel\.?\s*", re.IGNORECASE), "Kel. "),
    (re.compile(r"\bNo\.?\s*(\d+)", re.IGNORECASE), r"No. \1"),
]


def normalize_e164_indonesia(raw_phone: str | None) -> tuple[str | None, bool]:
    """Convert raw Indonesian telephone strings (0812-xxx, 821xxx, +62...) into +62 E.164."""
    if not raw_phone:
        return None, False
    digits = re.sub(r"\D", "", str(raw_phone))
    if not digits:
        return None, False
    if digits.startswith("620"):
        digits = "62" + digits[3:]
    elif digits.startswith("62"):
        pass
    elif digits.startswith("0"):
        digits = "62" + digits[1:]
    elif digits.startswith("8") or digits.startswith("2"):
        digits = "62" + digits
    else:
        return None, False

    normalized = f"+{digits}"
    if E164_ID_PATTERN.match(normalized):
        return normalized, True
    return None, False


def normalize_address(raw_address: str | None) -> str:
    """Normalize Indonesian street abbreviations and whitespace."""
    if not raw_address:
        return ""
    text = re.sub(r"\s+", " ", raw_address.strip())
    for pat, repl in _ADDR_REPLACEMENTS:
        text = pat.sub(repl, text)
    return re.sub(r"\s+", " ", text).strip()


def harmonize_sector(raw_sector: str | None) -> str:
    """Map heterogeneous sector labels to the 5 standardized UMKM sectors."""
    key = (raw_sector or "").strip().lower()
    return SECTOR_HARMONIZATION.get(key, "Jasa & Lainnya")


def strip_legal_prefix(business_name: str) -> str:
    """Strip CV/PT/UD/PD prefixes iteratively for canonical entity matching."""
    cleaned = (business_name or "").strip().lower()
    while True:
        updated = LEGAL_PREFIX_PATTERN.sub("", cleaned).strip()
        if updated == cleaned:
            break
        cleaned = updated
    return re.sub(r"\s+", " ", cleaned)

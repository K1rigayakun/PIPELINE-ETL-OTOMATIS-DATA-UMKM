"""Fuzzy Entity Matching (>= 0.65) and Deduplication Engine using RapidFuzz."""

from __future__ import annotations

from difflib import SequenceMatcher
from typing import Any, Optional

from modules.streaming.transform.normalizer import strip_legal_prefix

try:
    from rapidfuzz import fuzz as _rapidfuzz
except ImportError:  # pragma: no cover
    _rapidfuzz = None

DEFAULT_FUZZY_THRESHOLD = 0.65


def compute_entity_similarity(name_a: str, name_b: str) -> float:
    """Compute normalized [0.0, 1.0] fuzzy token similarity after stripping CV/PT/UD prefixes."""
    norm_a = strip_legal_prefix(name_a)
    norm_b = strip_legal_prefix(name_b)
    if not norm_a or not norm_b:
        return 0.0
    if norm_a == norm_b:
        return 1.0
    if _rapidfuzz is not None:
        return round(_rapidfuzz.token_sort_ratio(norm_a, norm_b) / 100.0, 4)
    return round(SequenceMatcher(None, norm_a, norm_b).ratio(), 4)


def find_best_geographic_match(
    target_name: str,
    target_city: str,
    candidates: list[dict[str, Any]],
    threshold: float = DEFAULT_FUZZY_THRESHOLD,
) -> tuple[Optional[dict[str, Any]], float]:
    """Find best matching candidate filtered by kabupaten/kota and fuzzy threshold >= 0.65."""
    norm_city = (target_city or "").strip().lower()
    best_item: Optional[dict[str, Any]] = None
    best_score = 0.0

    for item in candidates:
        cand_city = str(item.get("kota") or item.get("kabupaten_kota") or "").strip().lower()
        if norm_city and cand_city and norm_city != cand_city:
            continue
        cand_name = str(item.get("nama_usaha") or "")
        score = compute_entity_similarity(target_name, cand_name)
        if score >= threshold and score > best_score:
            best_score = score
            best_item = item
    return best_item, round(best_score, 3)

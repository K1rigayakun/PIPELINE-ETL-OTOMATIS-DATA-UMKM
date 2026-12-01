"""Stage 5 - Deterministic Fuzzy Matching & Conservative Duplicate Detection.

Evaluates incoming `UmkmCleanRecord` instances against existing clean records
using Python stdlib (`difflib.SequenceMatcher`, `unicodedata`, `re`) and existing
domain normalizers without automatically merging ambiguous or conflicting records.
"""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from difflib import SequenceMatcher
from enum import Enum

from app.connectors.kki_scraper import KKIScraper
from app.schemas.umkm import UmkmCleanRecord
from app.transforms.kki_enrichment import enrich_kategori_sektor

_LEGAL_PREFIX_RE = re.compile(r"^(pt|cv|ud|pd)\s+(.+)$")
_STREET_NUMBER_RE = re.compile(r"\bnomor\s+(\d+[a-z]?)\b")

_ADDRESS_ABBREVIATIONS: dict[str, str] = {
    "jl": "jalan",
    "jln": "jalan",
    "gg": "gang",
    "no": "nomor",
    "kec": "kecamatan",
    "kel": "kelurahan",
    "kab": "kabupaten",
    "kp": "kampung",
    "komp": "komplek",
    "kompleks": "komplek",
    "perum": "perumahan",
}

_ADDRESS_PLACEHOLDERS = frozenset({"-", "n/a", "na", "indonesia", "kosong"})

_GENERIC_BUSINESS_TERMS = frozenset(
    {
        "warung",
        "toko",
        "ud",
        "cv",
        "pt",
        "pd",
        "umkm",
        "karya",
        "batik",
        "kopi",
        "teh",
        "sari",
        "makan",
        "usaha",
        "koperasi",
        "nusantara",
        "mandiri",
        "bersama",
        "jaya",
        "raya",
        "indah",
        "mulia",
        "sejahtera",
        "rasa",
        "laut",
    }
)

# Thresholds & weights (heuristic composite scoring, not calibrated probabilities)
WEIGHT_NAME = 0.40
WEIGHT_PHONE = 0.25
WEIGHT_ADDRESS = 0.20
WEIGHT_CITY = 0.10
WEIGHT_CATEGORY = 0.05

PENALTIES: dict[str, float] = {
    "CITY_CONFLICT": 0.25,
    "PHONE_CONFLICT": 0.15,
    "ADDRESS_CONFLICT": 0.10,
    "CITY_ADMIN_TYPE_CONFLICT": 0.08,
    "ADDRESS_NUMBER_CONFLICT": 0.08,
    "CATEGORY_MISMATCH": 0.03,
}

HARD_CONFLICTS = frozenset(
    {
        "CITY_CONFLICT",
        "CITY_ADMIN_TYPE_CONFLICT",
        "PHONE_CONFLICT",
        "ADDRESS_CONFLICT",
        "ADDRESS_NUMBER_CONFLICT",
    }
)

EXACT_MATCH_MIN_SCORE = 0.65
STRONG_MATCH_MIN_SCORE = 0.50
AMBIGUITY_SCORE_MARGIN = 0.05


class MatchClassification(str, Enum):
    """Four-tier conservative duplicate classification."""

    EXACT_MATCH = "EXACT_MATCH"
    STRONG_MATCH = "STRONG_MATCH"
    POSSIBLE_MATCH = "POSSIBLE_MATCH"
    NO_MATCH = "NO_MATCH"


class FieldMatchStatus(str, Enum):
    """Per-signal comparison status."""

    EXACT = "EXACT"
    STRONG = "STRONG"
    PARTIAL = "PARTIAL"
    MISMATCH = "MISMATCH"
    CONFLICT = "CONFLICT"
    MISSING = "MISSING"


_TIER_RANK: dict[MatchClassification, int] = {
    MatchClassification.EXACT_MATCH: 3,
    MatchClassification.STRONG_MATCH: 2,
    MatchClassification.POSSIBLE_MATCH: 1,
    MatchClassification.NO_MATCH: 0,
}


@dataclass(frozen=True)
class MatchCandidateResult:
    """Detailed deterministic comparison between an incoming record and one candidate."""

    candidate_id: str
    classification: MatchClassification
    score: float
    name_similarity: float
    name_status: FieldMatchStatus
    phone_status: FieldMatchStatus
    address_similarity: float
    address_status: FieldMatchStatus
    city_status: FieldMatchStatus
    category_status: FieldMatchStatus
    reasons: tuple[str, ...]
    conflicts: tuple[str, ...]


@dataclass(frozen=True)
class EntityMatchDecision:
    """Aggregated duplicate-detection outcome for one incoming record (no auto-merge)."""

    incoming_id: str
    classification: MatchClassification
    decision_status: str
    is_ambiguous: bool
    best_candidate_id: str | None
    best_score: float
    candidates: tuple[MatchCandidateResult, ...]
    reasons: tuple[str, ...]
    conflicts: tuple[str, ...]


# ---------------------------------------------------------------------------
# NORMALIZATION HELPERS
# ---------------------------------------------------------------------------


def _fold_unicode_and_punct(text: str | None) -> str:
    if not isinstance(text, str):
        return ""
    # Strip combining diacritics after NFKD decomposition, normalize via NFKC,
    # and replace any Unicode punctuation/symbol characters with spaces.
    nfkc = unicodedata.normalize("NFKC", text)
    no_marks = "".join(
        ch
        for ch in unicodedata.normalize("NFKD", nfkc)
        if unicodedata.category(ch) != "Mn"
    )
    normalized = unicodedata.normalize("NFKC", no_marks).casefold()
    cleaned = "".join(
        " " if unicodedata.category(ch)[0] in ("P", "S") else ch
        for ch in normalized
    )
    return " ".join(cleaned.split())


def normalize_business_name(name: str | None) -> str:
    """Normalize business name (Unicode, case, whitespace, punctuation) while keeping words."""
    return _fold_unicode_and_punct(name)


def _extract_legal_prefix(norm_name: str) -> tuple[str | None, str]:
    match = _LEGAL_PREFIX_RE.match(norm_name)
    if not match:
        return None, norm_name
    prefix, core = match.group(1), match.group(2).strip()
    if len(core.split()) >= 2 or len(core) >= 4:
        return prefix, core
    return None, norm_name


def normalize_phone_for_match(phone: str | None) -> str | None:
    """Normalize phone via `KKIScraper.normalize_phone`; invalid/missing -> None."""
    if not isinstance(phone, str):
        return None
    return KKIScraper.normalize_phone(phone)


def normalize_address(address: str | None) -> str:
    """Safely normalize formatting & Indonesian street abbreviations without stripping meaning."""
    folded = _fold_unicode_and_punct(address)
    if not folded or folded in _ADDRESS_PLACEHOLDERS or folded.startswith("wilayah "):
        return ""
    if len(folded) < 5:
        return ""

    tokens = [_ADDRESS_ABBREVIATIONS.get(tok, tok) for tok in folded.split()]
    return " ".join(tokens)


def normalize_city(city: str | None) -> tuple[str | None, str]:
    """Extract `(admin_type, core_name)` from `kabupaten_kota`."""
    folded = _fold_unicode_and_punct(city)
    if not folded or folded in ("-", "indonesia"):
        return None, ""

    kab_match = re.match(r"^(?:kabupaten|kab)\s+(.+)$", folded)
    if kab_match:
        return "kabupaten", kab_match.group(1).strip()

    kota_match = re.match(r"^(?:kota\s+adm|kota)\s+(.+)$", folded)
    if kota_match:
        return "kota", kota_match.group(1).strip()

    return None, folded


def normalize_category(category: str | None) -> str:
    """Normalize category via Stage 4 canonical alias map."""
    if not isinstance(category, str):
        return ""
    canonical = enrich_kategori_sektor(category).value.casefold()
    if not canonical or canonical == "lainnya":
        return ""
    return canonical


# ---------------------------------------------------------------------------
# FIELD COMPARISON FUNCTIONS
# ---------------------------------------------------------------------------


def _blended_text_similarity(a: str, b: str) -> float:
    tok_a = a.split()
    tok_b = b.split()
    char_ratio = SequenceMatcher(None, a, b).ratio()
    if len(tok_a) == 1 and len(tok_b) == 1:
        return char_ratio
    sort_ratio = SequenceMatcher(
        None, " ".join(sorted(tok_a)), " ".join(sorted(tok_b))
    ).ratio()
    set_a, set_b = set(tok_a), set(tok_b)
    jaccard = len(set_a & set_b) / len(set_a | set_b) if (set_a or set_b) else 0.0
    return (0.55 * char_ratio) + (0.35 * sort_ratio) + (0.10 * jaccard)


def compare_names(
    name_a: str | None, name_b: str | None
) -> tuple[FieldMatchStatus, float, tuple[str, ...]]:
    """Compare two business names with short-name and generic-term false-positive guards."""
    norm_a = normalize_business_name(name_a)
    norm_b = normalize_business_name(name_b)
    if not norm_a or not norm_b:
        return FieldMatchStatus.MISSING, 0.0, ()

    if norm_a == norm_b:
        return FieldMatchStatus.EXACT, 1.0, ("EXACT_NAME_MATCH",)

    pref_a, core_a = _extract_legal_prefix(norm_a)
    pref_b, core_b = _extract_legal_prefix(norm_b)

    # One-sided legal prefix difference (e.g., "CV Batik Canting" vs "Batik Canting")
    if (pref_a is None) != (pref_b is None) and core_a == core_b:
        return FieldMatchStatus.STRONG, 0.96, ("LEGAL_PREFIX_VARIANT",)

    comp_a, comp_b = (
        (core_a, core_b) if (pref_a is None) != (pref_b is None) else (norm_a, norm_b)
    )

    sim = _blended_text_similarity(comp_a, comp_b)

    # Short-name guard: avoid inflating 1-char edits on short acronyms/words
    toks_a, toks_b = comp_a.split(), comp_b.split()
    if (
        len(comp_a) < 4
        or len(comp_b) < 4
        or (len(toks_a) == 1 and len(toks_a[0]) <= 3)
        or (len(toks_b) == 1 and len(toks_b[0]) <= 3)
    ):
        sim = min(sim, 0.70)

    # Generic-term guard: shared generic words (Warung, Toko, Batik, UD, etc.) with distinct
    # non-generic words must not score as a strong fuzzy match.
    if len(toks_a) >= 2 and len(toks_b) >= 2:
        shared_generic = (set(toks_a) & set(toks_b)) & _GENERIC_BUSINESS_TERMS
        if shared_generic:
            dist_a = [t for t in toks_a if t not in _GENERIC_BUSINESS_TERMS]
            dist_b = [t for t in toks_b if t not in _GENERIC_BUSINESS_TERMS]
            if dist_a and dist_b:
                dist_ratio = SequenceMatcher(
                    None, " ".join(dist_a), " ".join(dist_b)
                ).ratio()
                if dist_ratio <= 0.75:
                    sim = min(sim, 0.72)
            elif not dist_a or not dist_b:
                # All tokens are generic (e.g. "Batik Jaya" vs "Batik Raya")
                non_shared_a = [t for t in toks_a if t not in toks_b]
                non_shared_b = [t for t in toks_b if t not in toks_a]
                if non_shared_a or non_shared_b:
                    rem_ratio = SequenceMatcher(
                        None, " ".join(non_shared_a), " ".join(non_shared_b)
                    ).ratio()
                    if rem_ratio <= 0.75:
                        sim = min(sim, 0.72)

    sim = round(sim, 4)
    if sim >= 0.85:
        return FieldMatchStatus.STRONG, sim, ("FUZZY_NAME_HIGH",)
    if sim >= 0.70:
        return FieldMatchStatus.PARTIAL, sim, ("FUZZY_NAME_MODERATE",)
    return FieldMatchStatus.MISMATCH, sim, ()


def compare_phones(
    phone_a: str | None, phone_b: str | None
) -> tuple[FieldMatchStatus, tuple[str, ...], tuple[str, ...]]:
    """Compare E.164 normalized phones; invalid or missing phones never match."""
    norm_a = normalize_phone_for_match(phone_a)
    norm_b = normalize_phone_for_match(phone_b)
    if norm_a is None or norm_b is None:
        return FieldMatchStatus.MISSING, (), ()
    if norm_a == norm_b:
        return FieldMatchStatus.EXACT, ("EXACT_PHONE_MATCH",), ()
    return FieldMatchStatus.CONFLICT, (), ("PHONE_CONFLICT",)


def compare_addresses(
    addr_a: str | None, addr_b: str | None
) -> tuple[FieldMatchStatus, float, tuple[str, ...], tuple[str, ...]]:
    """Compare normalized addresses while guarding against conflicting street numbers."""
    norm_a = normalize_address(addr_a)
    norm_b = normalize_address(addr_b)
    if not norm_a or not norm_b:
        return FieldMatchStatus.MISSING, 0.0, (), ()

    if norm_a == norm_b:
        return FieldMatchStatus.EXACT, 1.0, ("EXACT_ADDRESS_MATCH",), ()

    sim = _blended_text_similarity(norm_a, norm_b)
    conflicts: list[str] = []

    nums_a = {n for n in _STREET_NUMBER_RE.findall(norm_a) if len(n) < 5}
    nums_b = {n for n in _STREET_NUMBER_RE.findall(norm_b) if len(n) < 5}
    if nums_a and nums_b and not (nums_a & nums_b):
        sim = min(sim, 0.65)
        conflicts.append("ADDRESS_NUMBER_CONFLICT")

    sim = round(sim, 4)
    if sim >= 0.85:
        return FieldMatchStatus.STRONG, sim, ("STRONG_ADDRESS_MATCH",), tuple(conflicts)
    if sim >= 0.65:
        return FieldMatchStatus.PARTIAL, sim, ("PARTIAL_ADDRESS_MATCH",), tuple(conflicts)
    if sim < 0.40 and len(norm_a.split()) >= 3 and len(norm_b.split()) >= 3:
        conflicts.append("ADDRESS_CONFLICT")
        return FieldMatchStatus.CONFLICT, sim, (), tuple(dict.fromkeys(conflicts))
    return FieldMatchStatus.MISMATCH, sim, (), tuple(conflicts)


def compare_cities(
    city_a: str | None, city_b: str | None
) -> tuple[FieldMatchStatus, tuple[str, ...], tuple[str, ...]]:
    """Compare `kabupaten_kota` normalizing administrative prefixes and surfacing conflicts."""
    type_a, core_a = normalize_city(city_a)
    type_b, core_b = normalize_city(city_b)
    if not core_a or not core_b:
        return FieldMatchStatus.MISSING, (), ()

    same_core = core_a == core_b or (
        min(len(core_a), len(core_b)) >= 6
        and SequenceMatcher(None, core_a, core_b).ratio() >= 0.90
    )
    if same_core:
        if type_a == type_b:
            return FieldMatchStatus.EXACT, ("EXACT_CITY_MATCH",), ()
        if type_a is None or type_b is None:
            return FieldMatchStatus.STRONG, ("CITY_CORE_MATCH",), ()
        return FieldMatchStatus.CONFLICT, (), ("CITY_ADMIN_TYPE_CONFLICT",)

    return FieldMatchStatus.CONFLICT, (), ("CITY_CONFLICT",)


def compare_categories(
    cat_a: str | None, cat_b: str | None
) -> tuple[FieldMatchStatus, tuple[str, ...], tuple[str, ...]]:
    """Compare canonical categories as a supporting signal only."""
    norm_a = normalize_category(cat_a)
    norm_b = normalize_category(cat_b)
    if not norm_a or not norm_b:
        return FieldMatchStatus.MISSING, (), ()
    if norm_a == norm_b:
        return FieldMatchStatus.EXACT, ("CATEGORY_MATCH",), ()
    return FieldMatchStatus.MISMATCH, (), ("CATEGORY_MISMATCH",)


# ---------------------------------------------------------------------------
# MATCHER ENGINE
# ---------------------------------------------------------------------------


class KKIFuzzyMatcher:
    """Conservative, deterministic duplicate detector for `UmkmCleanRecord`s."""

    def compare_records(
        self, incoming: UmkmCleanRecord, candidate: UmkmCleanRecord
    ) -> MatchCandidateResult:
        """Compare one incoming record against one existing candidate record."""
        name_status, name_sim, name_reasons = compare_names(
            incoming.nama_usaha, candidate.nama_usaha
        )
        phone_status, phone_reasons, phone_conflicts = compare_phones(
            incoming.nomor_kontak, candidate.nomor_kontak
        )
        addr_status, addr_sim, addr_reasons, addr_conflicts = compare_addresses(
            incoming.alamat_lengkap, candidate.alamat_lengkap
        )
        city_status, city_reasons, city_conflicts = compare_cities(
            incoming.kabupaten_kota, candidate.kabupaten_kota
        )
        cat_status, cat_reasons, cat_conflicts = compare_categories(
            incoming.kategori_sektor, candidate.kategori_sektor
        )

        reasons: list[str] = [
            *name_reasons,
            *phone_reasons,
            *addr_reasons,
            *city_reasons,
            *cat_reasons,
        ]
        conflicts: list[str] = [
            *phone_conflicts,
            *addr_conflicts,
            *city_conflicts,
            *cat_conflicts,
        ]

        if name_status == FieldMatchStatus.MISSING:
            return MatchCandidateResult(
                candidate_id=candidate.id_umkm,
                classification=MatchClassification.NO_MATCH,
                score=0.0,
                name_similarity=0.0,
                name_status=name_status,
                phone_status=phone_status,
                address_similarity=addr_sim,
                address_status=addr_status,
                city_status=city_status,
                category_status=cat_status,
                reasons=(),
                conflicts=tuple(dict.fromkeys(conflicts)),
            )

        raw_score = WEIGHT_NAME * name_sim
        if phone_status == FieldMatchStatus.EXACT:
            raw_score += WEIGHT_PHONE
        if addr_sim >= 0.65:
            raw_score += WEIGHT_ADDRESS * addr_sim
        if city_status == FieldMatchStatus.EXACT:
            raw_score += WEIGHT_CITY
        elif city_status == FieldMatchStatus.STRONG:
            raw_score += 0.09
        elif "CITY_ADMIN_TYPE_CONFLICT" in conflicts:
            raw_score += 0.03
        if cat_status == FieldMatchStatus.EXACT:
            raw_score += WEIGHT_CATEGORY

        total_penalty = sum(PENALTIES.get(c, 0.0) for c in set(conflicts))
        score = round(max(0.0, min(1.0, raw_score - total_penalty)), 4)

        has_hard_conflict = any(c in HARD_CONFLICTS for c in conflicts)
        city_ok = city_status in (FieldMatchStatus.EXACT, FieldMatchStatus.STRONG)
        has_exact_corroboration = phone_status == FieldMatchStatus.EXACT or (
            addr_status == FieldMatchStatus.EXACT and city_ok
        )
        has_strong_corroboration = (
            phone_status == FieldMatchStatus.EXACT
            or (addr_sim >= 0.85 and city_ok)
            or (addr_sim >= 0.90 and city_status == FieldMatchStatus.MISSING)
        )

        if (
            phone_status == FieldMatchStatus.EXACT
            and name_sim < 0.40
            and "SAME_PHONE_DIFFERENT_NAME" not in conflicts
        ):
            conflicts.append("SAME_PHONE_DIFFERENT_NAME")

        if (
            not has_hard_conflict
            and name_status == FieldMatchStatus.EXACT
            and has_exact_corroboration
            and score >= EXACT_MATCH_MIN_SCORE
        ):
            classification = MatchClassification.EXACT_MATCH
        elif (
            not has_hard_conflict
            and name_sim >= 0.80
            and has_strong_corroboration
            and score >= STRONG_MATCH_MIN_SCORE
        ):
            classification = MatchClassification.STRONG_MATCH
        elif (
            (name_status == FieldMatchStatus.EXACT and has_exact_corroboration)
            or (name_sim >= 0.80 and has_strong_corroboration)
            or (name_sim >= 0.95 and "CITY_CONFLICT" not in conflicts)
            or (name_sim >= 0.80 and (city_ok or addr_sim >= 0.65))
            or phone_status == FieldMatchStatus.EXACT
        ):
            classification = MatchClassification.POSSIBLE_MATCH
        else:
            classification = MatchClassification.NO_MATCH

        return MatchCandidateResult(
            candidate_id=candidate.id_umkm,
            classification=classification,
            score=score,
            name_similarity=name_sim,
            name_status=name_status,
            phone_status=phone_status,
            address_similarity=addr_sim,
            address_status=addr_status,
            city_status=city_status,
            category_status=cat_status,
            reasons=tuple(dict.fromkeys(reasons)),
            conflicts=tuple(dict.fromkeys(conflicts)),
        )

    def match_record(
        self, incoming: UmkmCleanRecord, existing_clean: list[UmkmCleanRecord]
    ) -> EntityMatchDecision:
        """Evaluate an incoming record against all existing clean records without merging."""
        all_results = [
            self.compare_records(incoming, candidate) for candidate in existing_clean
        ]
        matched = [
            res
            for res in all_results
            if res.classification != MatchClassification.NO_MATCH
        ]
        matched.sort(
            key=lambda r: (-r.score, -_TIER_RANK[r.classification], r.candidate_id)
        )

        if not matched:
            return EntityMatchDecision(
                incoming_id=incoming.id_umkm,
                classification=MatchClassification.NO_MATCH,
                decision_status="NO_MATCH",
                is_ambiguous=False,
                best_candidate_id=None,
                best_score=0.0,
                candidates=(),
                reasons=(),
                conflicts=(),
            )

        top = matched[0]
        strong_tiers = (
            MatchClassification.EXACT_MATCH,
            MatchClassification.STRONG_MATCH,
        )
        strong_candidates = [m for m in matched if m.classification in strong_tiers]

        is_ambiguous = len(strong_candidates) >= 2 or (
            top.classification in strong_tiers
            and len(matched) >= 2
            and (top.score - matched[1].score) <= AMBIGUITY_SCORE_MARGIN
        )

        conflicts = list(top.conflicts)
        final_classification = top.classification
        if is_ambiguous:
            if "AMBIGUOUS_MULTIPLE_CANDIDATES" not in conflicts:
                conflicts.append("AMBIGUOUS_MULTIPLE_CANDIDATES")
            final_classification = MatchClassification.POSSIBLE_MATCH
            decision_status = "AMBIGUOUS_REVIEW_REQUIRED"
        else:
            decision_status = "REVIEW_REQUIRED"

        return EntityMatchDecision(
            incoming_id=incoming.id_umkm,
            classification=final_classification,
            decision_status=decision_status,
            is_ambiguous=is_ambiguous,
            best_candidate_id=top.candidate_id,
            best_score=top.score,
            candidates=tuple(matched),
            reasons=top.reasons,
            conflicts=tuple(dict.fromkeys(conflicts)),
        )

    def match_batch(
        self,
        incoming_records: list[UmkmCleanRecord],
        existing_clean: list[UmkmCleanRecord],
    ) -> list[EntityMatchDecision]:
        """Evaluate a batch of incoming records against `existing_clean` without mutating either."""
        return [
            self.match_record(record, existing_clean) for record in incoming_records
        ]

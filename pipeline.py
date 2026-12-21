"""
Street name mapping pipeline orchestrator.

Maps OpenStreetMap street names to official LAMAS (CBS) street IDs using
normalization, 90% fuzzy matching, and optional whole-city Laya AI resolution
for everything below 90%.
"""

from __future__ import annotations

import argparse
import inspect
import logging
import os
import re
import sys
import traceback
from enum import Enum

import pandas as pd
from rapidfuzz import fuzz
from shapely.ops import unary_union

from arabic_matching import (
    arabic_hebrew_skeleton,
    arabic_long_vowels_compatible,
    arabic_phonetic_skeleton,
    arabic_skeleton_to_hebrew_nouns,
    bare_hebrew_street_noun,
    cross_script_comparison_skeleton,
    has_arabic,
    has_arabic_article_in_hebrew,
    has_hebrew,
    hebrew_arabic_article_form,
    hebrew_noun_to_arabic_skeletons,
    is_latin_only,
    latin_arabic_to_hebrew_skeleton,
    latin_comparison_skeleton,
    latin_to_hebrew_skeleton,
    transliterate_arabic_to_hebrew,
)
from data_loader import (
    city_key,
    load_or_fetch_LAMAS,
    load_or_fetch_osm,
    normalize_city,
    safe_place_name,
    save_intermediate_df,
)
from diagnostics import calculate_diagnostics
from laya_ai_resolver import LayaAIResolver
from openrouter_ai_resolver import HybridAIResolver
from normalization import (
    DEFAULT_CONFIDENT_THRESHOLD,
    NON_STREET_FEATURE_PREFIX_RE,
    _HONORIFIC_RE,
    _is_official_mask,
    build_lamas_aliases,
    find_fuzzy_candidates,
    normalize_street_name,
    street_number_signature,
    strip_street_prefix,
)
from OSM_streets import place_name as OSM_PLACE_NAME
from settlement_names import canonical_key, settlement_identity_key

logger = logging.getLogger(__name__)

ISRAEL_BOUNDS = (29.0, 34.0, 33.7, 36.0)
_LAYA_RESOLVER: LayaAIResolver | None = None
_AI_RESOLVER: object | None = None
_AI_RESOLVER_KEY: tuple[str, str | None] | None = None
ESSENTIAL_STEPS = {"diagnostic_report"}

# Conservative AI approval guardrails (Option 3: ~95-96% precision, zero magnets)
AI_MIN_CONFIDENCE = 0.70
AI_MIN_CORE_WRATIO = 75.0
AI_MAX_RAW_HITS_PER_ID = 10
AI_MAX_APPROVED_HITS_PER_ID = 2
AI_MAX_ANCHOR_DISTANCE_M = 500.0

# The AI may replace the fuzzy top-1 candidate (an "override"), but only with
# stronger evidence than an agreement with the fuzzy candidate requires.
AI_OVERRIDE_MIN_CONFIDENCE = 0.80
AI_OVERRIDE_MIN_CORE_WRATIO = 80.0

# High-confidence OpenRouter Decisions thresholds for genuine cross-script
# translations (Arabic/Latin -> Hebrew) and semantic/acronym equivalences, plus
# softmax-calibrated thresholds when lexical alignment confirms the choice.
OPENROUTER_LEXICAL_SUBSET_MIN_CONFIDENCE = 0.4345
OPENROUTER_LEXICAL_SIMILAR_MIN_CONFIDENCE = 0.50
OPENROUTER_SPELLING_MIN_CONFIDENCE = 0.65
OPENROUTER_SPELLING_MIN_CORE_WRATIO = 70.0
OPENROUTER_CROSS_SCRIPT_TRANSLIT_MIN_CONFIDENCE = 0.60
OPENROUTER_CROSS_SCRIPT_TRANSLIT_MIN_CORE_WRATIO = 80.0
OPENROUTER_CROSS_SCRIPT_MIN_CONFIDENCE = 0.90
OPENROUTER_CROSS_SCRIPT_MIN_CORE_WRATIO = 50.0
OPENROUTER_SEMANTIC_MIN_CONFIDENCE = 0.92
OPENROUTER_SEMANTIC_MIN_CORE_WRATIO = 60.0

_FEATURE_FAMILY = {
    "כיכר": "square",
    "ככר": "square",
    "פארק": "park",
    "גן": "park",
    "גשר": "bridge",
    "טיילת": "promenade",
    "חניון": "parking",
    "צומת": "junction",
    "מחלף": "junction",
}

# Common Hebrew given / biblical / tribe names that frequently appear as
# standalone LAMAS street names ("נפתלי", "שמואל", "יחזקאל", "אבשלום", "ראובן")
# and must not be matched by AI to a full person name ("נפתלי הרץ אימבר",
# "יחזקאל קויפמן", "אבשלום פיינברג") solely via the first word.
_COMMON_HEBREW_GIVEN_NAMES = frozenset({
    "אברהם", "יצחק", "יעקב", "משה", "אהרן", "אהרון", "דוד", "שלמה",
    "שמואל", "נפתלי", "יחזקאל", "אבשלום", "ראובן", "שמעון", "לוי",
    "יהודה", "דן", "גד", "אשר", "זבולון", "יששכר", "יוסף", "בנימין",
    "אליהו", "יונה", "ישעיהו", "ירמיהו", "דניאל", "חיים", "מנחם",
    "רחל", "שרה", "רבקה", "לאה", "מרים", "אסתר", "דבורה", "רות",
    "אפרים", "עמוס", "גדעון", "עקיבא", "יגאל", "איתמר", "שאול",
})

_BIBLICAL_TITLE_SUFFIXES = frozenset({"הנביא", "המלך", "הצדיק"})

# Generic street/feature words that must not by themselves confirm a lexical subset.
_OPENROUTER_GENERIC_TOKENS = frozenset({
    "כיכר", "ככר", "פארק", "גן", "גשר", "טיילת", "הטיילת", "חניון", "צומת",
    "מחלף", "שדרות", "שד", "דרך", "רחוב", "סמטת", "סמטה", "סמ", "מבוא",
    "מעלה", "משעול", "שביל", "נתיב", "נחל", "הר", "כביש", "מדרגות",
    "שכונה", "שכונת", "שכ", "קריה", "קרית",
})

# Non-street / POI / highway-direction words: when present in OSM without appearing
# in the target LAMAS street's aliases, block relaxed confidence overrides.
_OPENROUTER_POI_TOKENS = frozenset({
    "בית", "ספר", "מרכז", "מסחרי", "תחנת", "תחנה", "רכבת", "קניון", "מיון",
    "טראומה", "אצטדיון", "מתחם", "מגדל", "גישה", "כניסה", "יציאה", "ירידה",
    "עליה", "שער", "קופת", "חולים", "דרום", "צפון", "מזרח", "מערב",
    "parking", "entry", "exit", "trail",
})


_ARABIC_SQUARE_PREFIX_RE = re.compile(r"^\s*(?:دوار|الدوار)\b")


def _core_tokens(name: str) -> list[str]:
    return strip_street_prefix(normalize_street_name(name) or "").split()


def _ktiv_tokens_match(t1: str, t2: str) -> bool:
    """True when two normalized Hebrew tokens match modulo leading 'ה' or ktiv male."""
    if t1 == t2:
        return True
    s1 = t1[1:] if len(t1) >= 4 and t1.startswith("ה") else t1
    s2 = t2[1:] if len(t2) >= 4 and t2.startswith("ה") else t2
    if s1 == s2:
        return True
    k1 = re.sub(r"(?<!^)[יו](?!$)", "", s1)
    k2 = re.sub(r"(?<!^)[יו](?!$)", "", s2)
    return len(k1) >= 3 and k1 == k2 and fuzz.ratio(t1, t2) >= 85.0


def _ktiv_align_tokens(core_osm: str, core_lamas: str) -> str:
    """Rewrite OSM tokens to their LAMAS ktiv male/haser spelling variant.

    Each OSM token absent from the LAMAS name is replaced by the single LAMAS
    token it matches under :func:`_ktiv_tokens_match` (e.g. 'ניסים' -> 'נסים'),
    so WRatio scores the names' structure instead of the spelling variance.
    Ambiguous tokens (matching several LAMAS tokens) are left unchanged.
    """
    lam_toks = core_lamas.split()
    out: list[str] = []
    for tok in core_osm.split():
        if tok in lam_toks:
            out.append(tok)
            continue
        hits = {lt for lt in lam_toks if _ktiv_tokens_match(tok, lt)}
        out.append(hits.pop() if len(hits) == 1 else tok)
    return " ".join(out)


def _consonant_spelling_match(t1: str, t2: str) -> bool:
    """True for clear Hebrew phonetic/vowel-order variants (e.g. הקלרינט <-> הקלרנית)."""
    if min(len(t1), len(t2)) < 6:
        return False
    def _skel(w: str) -> str:
        s = w[1:] if len(w) >= 4 and w.startswith("ה") else w
        s = s.replace("ט", "ת").replace("ע", "א")
        return re.sub(r"(?<!^)[אהיו]", "", s)
    return _skel(t1) == _skel(t2) and fuzz.ratio(t1, t2) >= 70.0


def _feature_family(name: str) -> str | None:
    m = NON_STREET_FEATURE_PREFIX_RE.match(name or "")
    if m:
        return _FEATURE_FAMILY.get(m.group(1))
    if _ARABIC_SQUARE_PREFIX_RE.match(name or ""):
        return "square"
    return None


def _feature_type_compatible(osm_label: str, lamas_candidates: list[str]) -> bool:
    """Require squares, bridges, parks, etc. in OSM to match the same feature family."""
    osm_fam = _feature_family(osm_label)
    if not osm_fam:
        return True
    return any(_feature_family(cand) == osm_fam for cand in lamas_candidates if cand)


def _is_given_name_only_collision(osm_label: str, lamas_candidates: list[str]) -> bool:
    """Reject AI matches that collapse a full person name to an unrelated first-name street."""
    osm_core = strip_street_prefix(normalize_street_name(osm_label) or "")
    o_words = osm_core.split()
    if len(o_words) < 2 or o_words[1] == "בן":
        return False
    if len(o_words) == 2 and o_words[-1] in _BIBLICAL_TITLE_SUFFIXES:
        return False
    first_word, last_word = o_words[0], o_words[-1]
    if first_word == last_word or first_word not in _COMMON_HEBREW_GIVEN_NAMES:
        return False
    lam_cores = [
        strip_street_prefix(normalize_street_name(c) or "")
        for c in lamas_candidates
        if c
    ]
    lam_cores = [lc for lc in lam_cores if lc]
    if not lam_cores or not all(len(lc.split()) == 1 for lc in lam_cores):
        return False
    return any(lc == first_word for lc in lam_cores) and not any(lc == last_word for lc in lam_cores)


def _is_hebrew_morphological_noun_mismatch(
    osm_label: str, lamas_candidates: list[str]
) -> bool:
    """Reject AI matches pairing a single-word Hebrew -ים noun with a -ה noun (or vice versa)."""
    osm_core = strip_street_prefix(normalize_street_name(osm_label) or "")
    if (
        not osm_core
        or " " in osm_core
        or len(osm_core) < 4
        or not has_hebrew(osm_core)
    ):
        return False
    if osm_core.endswith("ים"):
        other_suffix = "ה"
    elif osm_core.endswith("ה"):
        other_suffix = "ים"
    else:
        return False
    lam_cores = [
        strip_street_prefix(normalize_street_name(c) or "")
        for c in lamas_candidates
        if c
    ]
    lam_cores = [lc for lc in lam_cores if lc]
    if not lam_cores:
        return False
    return all(
        " " not in lc
        and len(lc) >= 4
        and has_hebrew(lc)
        and lc.endswith(other_suffix)
        for lc in lam_cores
    )


def _strip_honorific_tokens(tokens: list[str]) -> list[str]:
    """Drop honorific tokens (הרב, דר, פרופ, ...) when substantive tokens remain."""
    stripped = [tok for tok in tokens if not _HONORIFIC_RE.fullmatch(tok)]
    return stripped if stripped else tokens


def _build_projected_geometries(osm_gdf: pd.DataFrame) -> dict[str, object]:
    """Return EPSG:2039 projected geometries keyed by string osm_id."""
    if (
        osm_gdf is None
        or osm_gdf.empty
        or "osm_id" not in osm_gdf.columns
        or "geometry" not in osm_gdf.columns
    ):
        return {}
    try:
        geom_df = osm_gdf[["osm_id", "geometry"]].copy()
        geom_df = geom_df[geom_df["geometry"].notna()]
        if geom_df.empty or not hasattr(geom_df, "to_crs"):
            return {}
        if getattr(geom_df, "crs", None) is None:
            if not hasattr(geom_df, "set_crs"):
                return {}
            geom_df = geom_df.set_crs(epsg=4326)
        projected = geom_df.to_crs(epsg=2039)
        return {
            str(oid): geom
            for oid, geom in zip(projected["osm_id"], projected.geometry)
            if geom is not None and not geom.is_empty
        }
    except (ValueError, TypeError, AttributeError):
        return {}


def _tokens_subset_with_compounds(
    sub_toks: list[str], sup_toks: list[str]
) -> tuple[bool, bool]:
    """Return ``(matched, used_compound)`` allowing strict 1-to-2 or 2-to-1 joins."""
    if not sub_toks or not sup_toks:
        return False, False
    if all(any(_ktiv_tokens_match(st, ut) for ut in sup_toks) for st in sub_toks):
        return True, False

    sup_pairs = [sup_toks[j] + sup_toks[j + 1] for j in range(len(sup_toks) - 1)]
    n = len(sub_toks)
    dp = [False] * (n + 1)
    dp[0] = True
    for i in range(n):
        if not dp[i]:
            continue
        tok = sub_toks[i]
        if any(_ktiv_tokens_match(tok, ut) for ut in sup_toks):
            dp[i + 1] = True
        elif len(tok) >= 4 and any(_ktiv_tokens_match(tok, sp) for sp in sup_pairs):
            dp[i + 1] = True
        if i + 1 < n:
            joined = tok + sub_toks[i + 1]
            if len(joined) >= 4 and any(_ktiv_tokens_match(joined, ut) for ut in sup_toks):
                dp[i + 2] = True
    return dp[n], dp[n]


def _are_compatible_ai_street_variants(name_a: str, name_b: str) -> bool:
    """True when two distinct APPROVED_AI names claiming one LAMAS ID are genuine variants."""
    if not name_a or not name_b or name_a == name_b:
        return True
    if (
        has_arabic(name_a)
        or is_latin_only(name_a)
        or has_arabic(name_b)
        or is_latin_only(name_b)
    ):
        return True

    def _clean_toks(label: str) -> list[str]:
        norm = normalize_street_name(label) or ""
        core = strip_street_prefix(norm)
        core = NON_STREET_FEATURE_PREFIX_RE.sub("", core).strip()
        toks = _strip_honorific_tokens(core.split())
        out: list[str] = []
        for t in toks:
            if len(t) >= 4 and t.startswith("ה"):
                t = t[1:]
            if len(t) >= 3 and t.endswith("א"):
                t = t[:-1] + "ה"
            out.append(t)
        return out

    ta = _clean_toks(name_a)
    tb = _clean_toks(name_b)
    if not ta or not tb:
        return False
    if ta == tb or sorted(ta) == sorted(tb):
        return True
    ja, jb = "".join(ta), "".join(tb)
    if ja == jb or _ktiv_tokens_match(ja, jb):
        return True
    sub_ok_ab, _ = _tokens_subset_with_compounds(ta, tb)
    sub_ok_ba, _ = _tokens_subset_with_compounds(tb, ta)
    return sub_ok_ab or sub_ok_ba


def _openrouter_calibrated_thresholds(
    osm_label: str,
    matched_lamas_name: str,
    aliases: list[str],
    agrees: bool,
    score: float,
    is_cross_script: bool,
    base_conf: float,
    base_wratio: float,
    token_ids_by_tok: dict[str, set[str]],
) -> tuple[float, float]:
    """Return calibrated (conf, wratio) thresholds for softmax-calibrated OpenRouter decisions."""
    if not osm_label:
        return base_conf, base_wratio
    o_toks = _core_tokens(osm_label)
    if not o_toks:
        return base_conf, base_wratio

    cand_list: list[str] = []
    for cand in [matched_lamas_name, *aliases]:
        if cand and cand not in cand_list:
            cand_list.append(cand)
    cand_toks_list = [_core_tokens(c) for c in cand_list]

    # Do not relax thresholds when OSM includes non-street POI/highway words absent from LAMAS.
    if any(
        t in _OPENROUTER_POI_TOKENS and not any(t in c_toks for c_toks in cand_toks_list)
        for t in o_toks
    ):
        return base_conf, base_wratio

    # Symmetric feature-family check: a plain street must not relax thresholds to match a square/park/etc.
    off_fam = _feature_family(matched_lamas_name)
    if off_fam and _feature_family(osm_label) != off_fam:
        return base_conf, base_wratio

    if is_cross_script:
        if score >= OPENROUTER_CROSS_SCRIPT_TRANSLIT_MIN_CORE_WRATIO:
            return (
                min(base_conf, OPENROUTER_CROSS_SCRIPT_TRANSLIT_MIN_CONFIDENCE),
                min(base_wratio, OPENROUTER_CROSS_SCRIPT_TRANSLIT_MIN_CORE_WRATIO),
            )
        return base_conf, base_wratio

    joined_len = len("".join(o_toks))
    if joined_len < 2 or (not agrees and joined_len < 3):
        return base_conf, base_wratio

    # Block low-confidence overrides/sub-threshold hits on an ambiguous single-word surname
    # when multiple LAMAS streets in the city share that token and it's not an exact match.
    if len(o_toks) == 1:
        is_exact = any(o_toks == c_toks for c_toks in cand_toks_list)
        if not is_exact and len(token_ids_by_tok.get(o_toks[0], ())) > 1:
            return base_conf, base_wratio

    o_str = " ".join(o_toks)
    best_pair: tuple[float, float] | None = None
    for cand, c_toks in zip(cand_list, cand_toks_list):
        if not c_toks or len("".join(c_toks)) < 2:
            continue
        is_official_cand = cand == matched_lamas_name
        c_variants = [c_toks]
        if is_official_cand:
            stripped_c = _strip_honorific_tokens(c_toks)
            if stripped_c != c_toks:
                c_variants.append(stripped_c)

        subset_matched = False
        subset_used_compound = False
        for ct_list in c_variants:
            c_in_o, c_comp = _tokens_subset_with_compounds(ct_list, o_toks)
            o_in_c, o_comp = _tokens_subset_with_compounds(o_toks, ct_list)
            if (c_in_o or o_in_c) and (
                is_official_cand or len(o_toks) == len(ct_list)
            ):
                matched_side = ct_list if c_in_o else o_toks
                if any(tok not in _OPENROUTER_GENERIC_TOKENS for tok in matched_side):
                    subset_matched = True
                    subset_used_compound = (
                        (c_comp and o_comp)
                        if (c_in_o and o_in_c)
                        else (c_comp if c_in_o else o_comp)
                    )
                    break
        if subset_matched:
            base_subset_conf = (
                OPENROUTER_LEXICAL_SIMILAR_MIN_CONFIDENCE
                if subset_used_compound
                else OPENROUTER_LEXICAL_SUBSET_MIN_CONFIDENCE
            )
            is_primary_or_same = (
                agrees
                or is_official_cand
                or c_toks == _core_tokens(matched_lamas_name)
            )
            req_conf = (
                base_subset_conf
                if is_primary_or_same
                else max(0.55, base_subset_conf)
            )
            pair = (min(base_conf, req_conf), min(base_wratio, 75.0))
            if best_pair is None or pair < best_pair:
                best_pair = pair
            continue

        if len(o_toks) != len(c_toks):
            continue
        c_str = " ".join(c_toks)
        if min(len(o_str), len(c_str)) >= 4 and all(
            _ktiv_tokens_match(ot, ct) for ot, ct in zip(o_toks, c_toks)
        ):
            pair = (min(base_conf, OPENROUTER_LEXICAL_SUBSET_MIN_CONFIDENCE), min(base_wratio, 75.0))
        elif min(len(o_str), len(c_str)) >= 6 and all(
            _ktiv_tokens_match(ot, ct) or _consonant_spelling_match(ot, ct)
            for ot, ct in zip(o_toks, c_toks)
        ):
            pair = (
                min(base_conf, OPENROUTER_SPELLING_MIN_CONFIDENCE),
                min(base_wratio, OPENROUTER_SPELLING_MIN_CORE_WRATIO),
            )
        elif min(len(o_str), len(c_str)) >= 5 and fuzz.token_sort_ratio(o_str, c_str) >= 85.0:
            pair = (min(base_conf, OPENROUTER_LEXICAL_SIMILAR_MIN_CONFIDENCE), min(base_wratio, 75.0))
        elif (
            agrees
            and len(o_toks) == 1
            and len(c_toks) == 1
            and min(len(o_str), len(c_str)) >= 4
            and abs(len(o_str) - len(c_str)) == 1
            and (
                (o_str == c_str + "ה" and not c_str.startswith("ה"))
                or (c_str == o_str + "ה" and not o_str.startswith("ה"))
            )
        ):
            pair = (min(base_conf, OPENROUTER_LEXICAL_SIMILAR_MIN_CONFIDENCE), min(base_wratio, 88.0))
        else:
            continue
        if best_pair is None or pair < best_pair:
            best_pair = pair

    return best_pair if best_pair is not None else (base_conf, base_wratio)


def _save_step(
    df: pd.DataFrame, step_name: str, identifier: str, save_intermediates: bool
) -> None:
    """Skip bulky intermediate pickles unless explicitly requested."""
    if not save_intermediates and step_name not in ESSENTIAL_STEPS:
        return
    save_intermediate_df(df, step_name, identifier)


def _filter_lamas_by_city(
    LAMAS_df: pd.DataFrame,
    target_key: str,
    target_identity_key: str | None = None,
) -> pd.DataFrame:
    """Join LAMAS streets to a settlement without merging colliding twin names.

    Matches on ``city_identity_key`` first (keeping ``גת )קיבוץ(`` separate from
    ``ג'ת``, ``טמרה )יזרעאל(`` separate from ``טמרה``, ``איחוד`` from ``מאוחד``),
    falling back to ``city_key`` (canonical key) only when no identity-key row
    matches.
    """
    if target_identity_key and "city_identity_key" in LAMAS_df.columns:
        exact_rows = LAMAS_df[LAMAS_df["city_identity_key"] == target_identity_key]
        if not exact_rows.empty:
            return exact_rows
    rows = LAMAS_df[LAMAS_df["city_key"] == target_key]
    if not rows.empty or not target_key:
        return rows
    try:
        from rapidfuzz import fuzz, process

        keys = sorted(set(LAMAS_df["city_key"].dropna().tolist()))
        best = process.extractOne(
            target_key, keys, scorer=fuzz.ratio, score_cutoff=92
        )
        if best:
            logger.info(
                "Fuzzy city key match: '%s' -> '%s' (%.1f)",
                target_key,
                best[0],
                best[1],
            )
            return LAMAS_df[LAMAS_df["city_key"] == best[0]]
    except Exception as exc:
        logger.debug("Fuzzy city fallback unavailable: %s", exc)
    return rows


class PipelineStatus(Enum):
    SUCCESS = "SUCCESS"
    NO_DATA = "NO_DATA"
    NO_LAMAS_STREETS = "NO_LAMAS_STREETS"
    FAILURE = "FAILURE"


# Pipeline outcomes that completed correctly but have nothing to map.
NO_DATA_STATUSES = (PipelineStatus.NO_DATA, PipelineStatus.NO_LAMAS_STREETS)


def _setup_logging(level: int = logging.INFO) -> None:
    root = logging.getLogger()
    if not root.handlers:
        logging.basicConfig(
            level=level,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
        )


def _get_laya_resolver() -> LayaAIResolver | None:
    """Reuse one initialized Laya model across settlements in this process."""
    global _LAYA_RESOLVER
    if _LAYA_RESOLVER is not None:
        return _LAYA_RESOLVER

    resolver = LayaAIResolver()
    if resolver.is_available():
        _LAYA_RESOLVER = resolver
        return resolver
    return None


def _get_ai_resolver(backend: str = "auto", model: str | None = None):
    """Return the configured AI resolver (OpenRouter+fallback by default, or local Laya)."""
    global _AI_RESOLVER, _AI_RESOLVER_KEY
    selected = (backend or os.environ.get("AI_BACKEND", "auto") or "auto").strip().lower()
    if selected in {"local", "laya"}:
        return _get_laya_resolver()

    has_key = bool(os.environ.get("OPENROUTER_API_KEY", "").strip())
    if selected == "auto" and not has_key:
        logger.warning(
            "OPENROUTER_API_KEY not set; falling back automatically to local Laya resolver."
        )
        return _get_laya_resolver()

    cache_key = (selected, model)
    if _AI_RESOLVER is not None and _AI_RESOLVER_KEY == cache_key:
        return _AI_RESOLVER

    if selected == "openrouter" and not has_key:
        logger.warning(
            "AI backend 'openrouter' requested without OPENROUTER_API_KEY; "
            "using HybridAIResolver with automatic fallback to local Laya."
        )

    resolver = HybridAIResolver(local_factory=_get_laya_resolver, model=model)
    if resolver.is_available():
        _AI_RESOLVER = resolver
        _AI_RESOLVER_KEY = cache_key
        return resolver
    return None


def _clean_id(value: object) -> str:
    """Normalize an ID value to a clean string (handling None/NaN and float '.0')."""
    if value is None:
        return ""
    if isinstance(value, float) and pd.isna(value):
        return ""
    text = str(value).strip()
    if not text or text.lower() in {"none", "null", "nan", "<na>"}:
        return ""
    if text.endswith(".0") and text[:-2].lstrip("-").isdigit():
        text = text[:-2]
    return text


def _digits_compatible(osm_name: str, lamas_name: str) -> bool:
    """Reject numeric mismatches (e.g. 'גדוד 21' vs 'גדוד 22' or '5083' vs 'רח 7083')."""
    return street_number_signature(osm_name) == street_number_signature(lamas_name)


def _core_wratio(osm_name: str, lamas_name: str) -> float:
    """Compute WRatio between normalized prefix-stripped OSM and LAMAS names.

    Cross-script Arabic or Latin-Arabic OSM names are also compared via Hebrew
    transliteration / Semitic consonantal skeletons so valid multilingual Laya
    matches are not rejected with 0.0 script-mismatch scores.
    """
    norm_osm = normalize_street_name(osm_name) or ""
    norm_lamas = normalize_street_name(lamas_name) or ""
    core_osm = strip_street_prefix(norm_osm)
    core_lamas = strip_street_prefix(norm_lamas)
    if not core_osm or not core_lamas:
        return 0.0
    score = float(fuzz.WRatio(core_osm, core_lamas))

    if has_arabic(osm_name):
        he_translit = transliterate_arabic_to_hebrew(osm_name, strip_prefix=True)
        if he_translit:
            score = max(score, float(fuzz.WRatio(he_translit, core_lamas)))
            if arabic_long_vowels_compatible(he_translit, core_lamas):
                sk_osm = arabic_hebrew_skeleton(he_translit)
                sk_lam = arabic_hebrew_skeleton(core_lamas)
                if len(sk_osm.replace(" ", "")) >= 3 and len(sk_lam.replace(" ", "")) >= 3:
                    score = max(score, float(fuzz.ratio(sk_osm, sk_lam)))
                ph_osm = arabic_phonetic_skeleton(he_translit)
                ph_lam = arabic_phonetic_skeleton(core_lamas)
                if len(ph_osm.replace(" ", "")) >= 3 and ph_osm == ph_lam:
                    score = max(score, 100.0)
                if (
                    len(ph_osm) >= 4
                    and ph_osm.endswith("ה")
                    and ph_osm[:-1] == ph_lam
                ):
                    score = max(score, 95.0)
                if bare_hebrew_street_noun(core_lamas) in arabic_skeleton_to_hebrew_nouns(ph_osm):
                    score = max(score, 100.0)
    elif is_latin_only(osm_name):
        sk_osm = latin_arabic_to_hebrew_skeleton(osm_name)
        sk_lam = arabic_hebrew_skeleton(core_lamas)
        if len(sk_osm.replace(" ", "")) >= 3 and len(sk_lam.replace(" ", "")) >= 3:
            score = max(score, float(fuzz.ratio(sk_osm, sk_lam)))
            lsk_osm = latin_comparison_skeleton(sk_osm)
            lsk_lam = latin_comparison_skeleton(sk_lam)
            if len(lsk_osm.replace(" ", "")) >= 3 and len(lsk_lam.replace(" ", "")) >= 3:
                score = max(score, float(fuzz.ratio(lsk_osm, lsk_lam)))
        else:
            sk_gen = latin_to_hebrew_skeleton(osm_name)
            csk_osm = cross_script_comparison_skeleton(sk_gen)
            csk_lam = cross_script_comparison_skeleton(sk_lam)
            if len(csk_osm.replace(" ", "")) >= 3 and len(csk_lam.replace(" ", "")) >= 3:
                score = max(
                    score,
                    float(fuzz.ratio(csk_osm, csk_lam)),
                    float(fuzz.WRatio(csk_osm, csk_lam)),
                )
    elif has_hebrew(core_osm):
        if has_hebrew(core_lamas):
            # Ktiv male/haser variants ('הרב ניסים' vs 'הרב נסים יצחק', issue #50).
            aligned_osm = _ktiv_align_tokens(core_osm, core_lamas)
            if aligned_osm != core_osm:
                score = max(score, float(fuzz.WRatio(aligned_osm, core_lamas)))
            hon_osm = " ".join(_HONORIFIC_RE.sub("", core_osm).split())
            hon_lam = " ".join(_HONORIFIC_RE.sub("", core_lamas).split())
            if (
                (hon_osm != core_osm or hon_lam != core_lamas)
                and len(hon_osm.split()) >= 2
                and len(hon_lam.split()) >= 2
            ):
                score = max(score, float(fuzz.WRatio(hon_osm, hon_lam)))
        if (
            has_arabic_article_in_hebrew(core_osm, allow_attached_al=True)
            or has_arabic_article_in_hebrew(core_lamas, allow_attached_al=True)
        ):
            af_osm = hebrew_arabic_article_form(core_osm, strip_attached_al=True, strip_he_prefix=True)
            af_lam = hebrew_arabic_article_form(core_lamas, strip_attached_al=True, strip_he_prefix=True)
            if len(af_osm.replace(" ", "")) >= 3 and len(af_lam.replace(" ", "")) >= 3:
                af_ratio = float(fuzz.ratio(af_osm, af_lam))
                if af_ratio >= 80.0:
                    score = max(score, af_ratio)
        ph_lam = arabic_phonetic_skeleton(core_lamas)
        if ph_lam and ph_lam in hebrew_noun_to_arabic_skeletons(core_osm):
            score = max(score, 100.0)

    return score


def _finalize_mappings(
    candidates_df: pd.DataFrame,
    ai_decisions_df: pd.DataFrame,
    lamas_name_by_id: dict[str, str] | None = None,
    city_name: str | None = None,
    osm_names_by_id: dict[str, str] | None = None,
    min_ai_confidence: float = AI_MIN_CONFIDENCE,
    min_core_wratio: float = AI_MIN_CORE_WRATIO,
    max_raw_hits_per_id: int = AI_MAX_RAW_HITS_PER_ID,
    max_approved_hits_per_id: int = AI_MAX_APPROVED_HITS_PER_ID,
    min_override_confidence: float = AI_OVERRIDE_MIN_CONFIDENCE,
    min_override_core_wratio: float = AI_OVERRIDE_MIN_CORE_WRATIO,
    lamas_aliases_by_id: dict[str, list[str]] | None = None,
    osm_geometries_by_id: dict[str, object] | None = None,
    max_anchor_distance_m: float = AI_MAX_ANCHOR_DISTANCE_M,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Approve >=90% fuzzy matches and strictly verified Laya AI matches.

    Every unmatched street is resolved by Laya (see :func:`run_pipeline`); the
    gates below all apply to the AI *output*.  An AI suggestion is approved
    into ``final_LAMAS_id`` only if ALL hold:

    1. ``ai_confidence`` passes the threshold — 0.70 when Laya agreed with the
       top-1 fuzzy candidate (``ai_suggested_LAMAS_id == best_LAMAS_id``),
       0.80 when Laya proposes a different candidate ("override").
    2. Prefix-stripped ``WRatio`` passes the matching threshold — 75.0 for an
       agreement, 80.0 for an override — scored against the best of all
       LAMAS aliases known for the suggested id.
    3. Any digits in the OSM and LAMAS names match identically.
    4. The matched LAMAS street name is not the settlement's own name.
    5. Magnet protection (counted per unique normalized street name):
       raw AI hits on that LAMAS ID <= ``max_raw_hits_per_id`` (10) AND
       post-filter AI hits on that LAMAS ID <= ``max_approved_hits_per_id`` (2).
    """
    left = candidates_df.copy()
    right = ai_decisions_df.copy()
    left["osm_id"] = left["osm_id"].astype(str)
    if not right.empty:
        right["osm_id"] = right["osm_id"].astype(str)
    merged = left.merge(right, on="osm_id", how="left")

    is_fuzzy = merged["status"] == "CONFIDENT"
    ai_ids = merged["ai_suggested_LAMAS_id"].map(_clean_id)
    best_ids = merged["best_LAMAS_id"].map(_clean_id)
    has_ai = (~is_fuzzy) & (ai_ids != "")

    if "normalized_name" in merged.columns:
        street_keys = merged["normalized_name"].fillna("").astype(str)
    elif osm_names_by_id:
        street_keys = merged["osm_id"].map(osm_names_by_id).fillna("").astype(str)
    else:
        street_keys = pd.Series("", index=merged.index, dtype=str)
    # Fallback to osm_id if a row has no street key so grouping never collapses unrelated blanks
    street_keys_for_group = street_keys.where(street_keys != "", merged["osm_id"])

    # Count raw unique OSM street names pointing to each AI-suggested LAMAS ID
    raw_hits_by_id: dict[str, int] = {}
    if has_ai.any():
        raw_hits_by_id = (
            pd.DataFrame({"ai_id": ai_ids[has_ai], "street": street_keys_for_group[has_ai]})
            .groupby("ai_id")["street"]
            .nunique()
            .to_dict()
        )

    target_city_key = canonical_key(city_name) if city_name else ""
    confs = pd.to_numeric(merged["ai_confidence"], errors="coerce").fillna(0.0)
    ai_methods = (
        merged["ai_method"].fillna("").astype(str)
        if "ai_method" in merged.columns
        else pd.Series("", index=merged.index, dtype=str)
    )
    lamas_lookup = {_clean_id(k): v for k, v in (lamas_name_by_id or {}).items()}
    if lamas_aliases_by_id:
        aliases_lookup = {
            _clean_id(k): [str(a) for a in v if str(a).strip()]
            for k, v in lamas_aliases_by_id.items()
        }
    else:
        aliases_lookup = {k: [v] for k, v in lamas_lookup.items() if v}

    def _best_core_score(osm_label: str, lamas_id: str, display_name: str) -> float:
        """Best prefix-stripped similarity across all aliases of the LAMAS id."""
        candidates = [display_name, *aliases_lookup.get(lamas_id, [])]
        return max((_core_wratio(osm_label, name) for name in candidates), default=0.0)

    token_ids_by_tok: dict[str, set[str]] = {}
    for lid, alias_names in aliases_lookup.items():
        if target_city_key and alias_names and canonical_key(alias_names[0]) == target_city_key:
            continue
        for alias in alias_names:
            for tok in _core_tokens(alias):
                token_ids_by_tok.setdefault(tok, set()).add(lid)

    candidate_ai = pd.Series(False, index=merged.index, dtype=bool)
    reject_reasons: dict[int, str] = {}

    fuzzy_anchor_by_id: dict[str, object] = {}
    ai_street_geom_by_key: dict[tuple[str, str], object] = {}
    if osm_geometries_by_id and max_anchor_distance_m > 0:
        fuzzy_geoms_by_id: dict[str, list[object]] = {}
        for idx in merged.index[is_fuzzy]:
            fid = best_ids.at[idx]
            geom = osm_geometries_by_id.get(str(merged.at[idx, "osm_id"]))
            if fid and geom is not None:
                # Ignore historical-synonym anchors whose name is unrelated to
                # the official LAMAS street name (e.g. "פנחס ספיר" -> "הרשקוביץ").
                official_name = lamas_lookup.get(fid, "")
                anchor_label = street_keys.at[idx]
                if (
                    official_name
                    and anchor_label
                    and _core_wratio(anchor_label, official_name) < 50.0
                ):
                    continue
                fuzzy_geoms_by_id.setdefault(fid, []).append(geom)
        fuzzy_anchor_by_id = {
            lid: unary_union(geoms)
            for lid, geoms in fuzzy_geoms_by_id.items()
            if geoms
        }
        ai_geoms_by_key: dict[tuple[str, str], list[object]] = {}
        for idx in merged.index[has_ai]:
            aid = ai_ids.at[idx]
            geom = osm_geometries_by_id.get(str(merged.at[idx, "osm_id"]))
            if aid and geom is not None:
                ai_geoms_by_key.setdefault(
                    (street_keys_for_group.at[idx], aid), []
                ).append(geom)
        ai_street_geom_by_key = {
            key: unary_union(geoms)
            for key, geoms in ai_geoms_by_key.items()
            if geoms
        }

    for idx in merged.index[has_ai]:
        ai_id = ai_ids.at[idx]
        best_id = best_ids.at[idx]
        conf = float(confs.at[idx])
        osm_label = street_keys.at[idx]
        matched_lamas_name = lamas_lookup.get(ai_id) or str(merged.at[idx, "best_LAMAS_name"] or "")
        is_openrouter = ai_methods.at[idx].startswith("openrouter:")
        is_cross_script = bool(osm_label) and (has_arabic(osm_label) or is_latin_only(osm_label))

        agrees = bool(best_id) and ai_id == best_id
        conf_threshold = min_ai_confidence if agrees else min_override_confidence
        wratio_threshold = min_core_wratio if agrees else min_override_core_wratio
        score = _best_core_score(osm_label, ai_id, matched_lamas_name) if osm_label else 0.0
        if is_openrouter and bool(best_id):
            conf_threshold, wratio_threshold = _openrouter_calibrated_thresholds(
                osm_label=osm_label,
                matched_lamas_name=matched_lamas_name,
                aliases=aliases_lookup.get(ai_id, []),
                agrees=agrees,
                score=score,
                is_cross_script=is_cross_script,
                base_conf=conf_threshold,
                base_wratio=wratio_threshold,
                token_ids_by_tok=token_ids_by_tok,
            )

        anchor_geom = fuzzy_anchor_by_id.get(ai_id)
        street_geom = ai_street_geom_by_key.get(
            (street_keys_for_group.at[idx], ai_id)
        )
        anchor_dist_m = (
            float(street_geom.distance(anchor_geom))
            if anchor_geom is not None and street_geom is not None
            else None
        )

        if not best_id and not (
            is_openrouter and is_cross_script and conf >= OPENROUTER_SEMANTIC_MIN_CONFIDENCE
        ):
            reject_reasons[idx] = "no_fuzzy_candidate"
        elif anchor_dist_m is not None and anchor_dist_m > max_anchor_distance_m:
            reject_reasons[idx] = (
                f"geographic_distance({anchor_dist_m:.0f}m>{max_anchor_distance_m:.0f}m)"
            )
        elif conf < conf_threshold:
            kind = "" if agrees else "override_"
            reject_reasons[idx] = f"{kind}low_confidence({conf:.2f}<{conf_threshold:.2f})"
        elif raw_hits_by_id.get(ai_id, 0) > max_raw_hits_per_id:
            reject_reasons[idx] = f"magnet_raw_hits({raw_hits_by_id[ai_id]}>{max_raw_hits_per_id})"
        elif target_city_key and canonical_key(matched_lamas_name) == target_city_key:
            reject_reasons[idx] = "settlement_name_street"
        elif osm_label and not _digits_compatible(osm_label, matched_lamas_name):
            reject_reasons[idx] = "digit_mismatch"
        elif osm_label and not _feature_type_compatible(
            osm_label, [matched_lamas_name, *aliases_lookup.get(ai_id, [])]
        ):
            reject_reasons[idx] = "feature_type_mismatch"
        elif osm_label and _is_given_name_only_collision(
            osm_label, [matched_lamas_name, *aliases_lookup.get(ai_id, [])]
        ):
            reject_reasons[idx] = "given_name_only_match"
        elif osm_label and _is_hebrew_morphological_noun_mismatch(
            osm_label, [matched_lamas_name, *aliases_lookup.get(ai_id, [])]
        ):
            reject_reasons[idx] = "morphological_noun_mismatch"
        elif osm_label:
            allow_openrouter_semantic = is_openrouter and (
                (
                    is_cross_script
                    and (
                        conf >= OPENROUTER_SEMANTIC_MIN_CONFIDENCE
                        or (
                            conf >= OPENROUTER_CROSS_SCRIPT_MIN_CONFIDENCE
                            and score >= OPENROUTER_CROSS_SCRIPT_MIN_CORE_WRATIO
                        )
                    )
                )
                or (
                    not is_cross_script
                    and conf >= OPENROUTER_SEMANTIC_MIN_CONFIDENCE
                    and score >= OPENROUTER_SEMANTIC_MIN_CORE_WRATIO
                )
            )
            if score < wratio_threshold and not allow_openrouter_semantic:
                kind = "" if agrees else "override_"
                reject_reasons[idx] = f"{kind}low_core_wratio({score:.1f}<{wratio_threshold:.1f})"
            else:
                candidate_ai.at[idx] = True
        else:
            candidate_ai.at[idx] = True

    # Post-filter magnet check: reject any LAMAS ID still claimed by > max_approved_hits_per_id unique streets
    is_ai = candidate_ai.copy()
    if candidate_ai.any():
        post_hits_by_id = (
            pd.DataFrame(
                {"ai_id": ai_ids[candidate_ai], "street": street_keys_for_group[candidate_ai]}
            )
            .groupby("ai_id")["street"]
            .nunique()
            .to_dict()
        )
        for idx in merged.index[candidate_ai]:
            ai_id = ai_ids.at[idx]
            if post_hits_by_id.get(ai_id, 0) > max_approved_hits_per_id:
                is_ai.at[idx] = False
                reject_reasons[idx] = (
                    f"magnet_post_hits({post_hits_by_id[ai_id]}>{max_approved_hits_per_id})"
                )

    # Collision check: reject incompatible distinct AI-approved names targeting the same LAMAS ID
    # (e.g. Tiberias "לבונה" and "ליבנה" both claimed by 178 "לבנה").
    if is_ai.any():
        names_by_ai_id: dict[str, set[str]] = {}
        for idx in merged.index[is_ai]:
            names_by_ai_id.setdefault(ai_ids.at[idx], set()).add(
                street_keys_for_group.at[idx]
            )
        colliding_ids = {
            lid
            for lid, names in names_by_ai_id.items()
            if len(names) >= 2
            and any(
                not _are_compatible_ai_street_variants(a, b)
                for i, a in enumerate(sorted(names))
                for b in sorted(names)[i + 1 :]
            )
        }
        if colliding_ids:
            for idx in merged.index[is_ai]:
                if ai_ids.at[idx] in colliding_ids:
                    is_ai.at[idx] = False
                    reject_reasons[idx] = "ai_collision_multiple_osm_names"

    if reject_reasons and "ai_reasoning" in merged.columns:
        for idx, reason in reject_reasons.items():
            prev = merged.at[idx, "ai_reasoning"]
            prev_text = "" if pd.isna(prev) else str(prev).strip()
            tag = f"[filtered: {reason}]"
            if tag not in prev_text:
                merged.at[idx, "ai_reasoning"] = f"{prev_text} {tag}".strip()

    merged["mapping_status"] = "UNMATCHED"
    merged.loc[is_ai, "mapping_status"] = "APPROVED_AI"
    merged.loc[is_fuzzy, "mapping_status"] = "APPROVED_FUZZY"

    if lamas_lookup and is_ai.any():
        matched_names = ai_ids.loc[is_ai].map(lamas_lookup)
        merged.loc[is_ai, "best_LAMAS_name"] = matched_names.where(
            matched_names.notna(), merged.loc[is_ai, "best_LAMAS_name"]
        )

    approved_mask = is_fuzzy | is_ai
    approved = merged[approved_mask].copy()
    approved["final_LAMAS_id"] = (
        best_ids.loc[approved_mask]
        .where(approved["mapping_status"] == "APPROVED_FUZZY", ai_ids.loc[approved_mask])
        .astype(str)
    )
    return merged, approved


def _diagnostic_osm_columns(osm_gdf: pd.DataFrame) -> list[str]:
    """Select OSM columns carried into the diagnostic report (preserving highway tags)."""
    cols = ["osm_id", "osm_name", "normalized_name", "city", "geometry"]
    if "highway" in osm_gdf.columns:
        cols.insert(3, "highway")
    if "osm_name_original" in osm_gdf.columns:
        cols.insert(2, "osm_name_original")
    if "name:he" in osm_gdf.columns:
        cols.insert(2, "name:he")
    return [col for col in cols if col in osm_gdf.columns]


def _finalize_no_lamas_streets(
    osm_gdf: pd.DataFrame,
    city_label: str,
    file_identifier: str,
    source_provenance: dict,
    reason: str,
    save_intermediates: bool,
    skip_html: bool,
) -> PipelineStatus:
    """Complete a run when the settlement has no street-level LAMAS records.

    Writes a marked diagnostic report (``status`` column = NO_LAMAS_STREETS)
    so the settlement stays auditable, and returns the dedicated
    NO_LAMAS_STREETS status instead of a misleading "100% unmatched" run.

    No HTML page is produced: with no CBS streets there is nothing to match
    against, so a page would only show a misleading 0% coverage. These
    settlements are surfaced instead in the "settlements without results"
    dashboard (``build_no_results``), grouped under "no CBS street list". The
    single special case — a settlement whose only CBS record is its own name —
    gets a dedicated info page from ``generate_single_street_pages``.
    """
    marked_diagnostic_cols = {
        "status": PipelineStatus.NO_LAMAS_STREETS.value,
        "mapping_status": "UNMATCHED",
        "best_score": 0.0,
        "best_LAMAS_id": None,
        "best_LAMAS_name": None,
        "ai_suggested_LAMAS_id": None,
        "ai_confidence": None,
        "ai_reasoning": reason,
        "ai_method": None,
        "final_LAMAS_id": None,
    }
    diagnostic_df = osm_gdf[_diagnostic_osm_columns(osm_gdf)].copy()
    for column, value in marked_diagnostic_cols.items():
        diagnostic_df[column] = value
    _save_step(diagnostic_df, "diagnostic_report", file_identifier, save_intermediates)

    named_osm_count = int(diagnostic_df["normalized_name"].nunique())
    unmatched_names = sorted(diagnostic_df["normalized_name"].dropna().unique().tolist())
    logger.info(
        "PIPELINE COMPLETED | No street-level LAMAS records for %s — nothing to "
        "match (%d named OSM streets remain unmatched by design)",
        city_label,
        named_osm_count,
    )

    diagnostics = {
        "total_osm_streets": named_osm_count,
        "total_lamas_streets": 0,
        "confident_matches": 0,
        "ai_proposed_matches": 0,
        "ai_resolved_matches": 0,
        "geographic_review_matches": 0,
        "total_matched": 0,
        "unmatched_osm_streets": named_osm_count,
        "unmatched_osm_percentage": f"{100.0 if named_osm_count else 0.0:.1f}%",
        "unmatched_osm_street_names": unmatched_names,
        "unmatched_lamas_count": 0,
        "unmatched_lamas_percentage": "0.0%",
        "unmatched_lamas_street_names": [],
        "pipeline_status": PipelineStatus.NO_LAMAS_STREETS.value,
        "no_lamas_reason": reason,
    }

    if not skip_html:
        # Intentionally do NOT render an HTML page here. With no CBS street
        # records there is nothing to match against, so a page would only show a
        # misleading 0% coverage. These settlements are reported via
        # ``build_no_results`` (category "no_lamas_streets" / "single_street")
        # and — for the single-name case — get a dedicated info page from
        # ``generate_single_street_pages``.
        logger.info(
            "Skipping HTML page for %s: no CBS street records to map.", city_label
        )

    # Remove any stale street page left over from a previous run, so this
    # settlement does not linger in the dashboard as a misleading 0% page
    # (the single-name case gets a dedicated info page from
    # ``generate_single_street_pages`` instead).
    try:
        stale = os.path.join("HTML", f"{safe_place_name(city_label)}_roads.html")
        if os.path.exists(stale):
            os.remove(stale)
            logger.info("Removed stale page %s", stale)
    except Exception as exc:  # cleanup must never fail the run
        logger.warning("Could not remove stale page for %s: %s", city_label, exc)

    return PipelineStatus.NO_LAMAS_STREETS


def run_pipeline(
    place: str | dict | None = None,
    force_refresh: bool = False,
    use_ai: bool = False,
    skip_html: bool = False,
    output_name: str | None = None,
    use_pbf: bool = True,
    lamas_df: pd.DataFrame | None = None,
    lamas_city: str | None = None,
    save_intermediates: bool = True,
    confident_threshold: float = DEFAULT_CONFIDENT_THRESHOLD,
    ai_backend: str = "auto",
    ai_model: str | None = None,
) -> PipelineStatus:
    """Run the street-mapping pipeline for a settlement."""
    _setup_logging()
    logger.info("--- Starting Street Mapping Orchestrator ---")

    if not use_ai:
        logger.info("AI resolution is disabled for this run (use_ai=False).")

    try:
        place_obj_for_osm = place
        if isinstance(place, dict):
            chosen_place_str = place.get("display_name", "unknown_place")
        elif isinstance(place, str):
            chosen_place_str = place
            lower_place = chosen_place_str.lower()
            if (
                "israel" not in lower_place
                and "palestine" not in lower_place
                and "ישראל" not in chosen_place_str
                and "פלסטין" not in chosen_place_str
            ):
                chosen_place_str = f"{chosen_place_str}, Israel"
            place_obj_for_osm = chosen_place_str
        else:
            chosen_place_str = OSM_PLACE_NAME or "Tel Aviv-Yafo, Israel"
            place_obj_for_osm = chosen_place_str

        logger.info("Using place: %s", chosen_place_str)
        file_identifier = output_name if output_name else chosen_place_str

        LAMAS_df = (
            lamas_df.copy()
            if lamas_df is not None
            else load_or_fetch_LAMAS(force_refresh=force_refresh)
        )
        osm_gdf = load_or_fetch_osm(
            place_obj_for_osm, force_refresh=force_refresh, use_pbf=use_pbf
        )

        if osm_gdf is None or len(osm_gdf) == 0:
            logger.warning("No OSM data available for %s", chosen_place_str)
            return PipelineStatus.NO_DATA

        # Captured before any transformation: when each source was obtained.
        source_provenance = {
            "osm": dict(osm_gdf.attrs.get("provenance") or {}) or None,
            "lamas": dict(LAMAS_df.attrs.get("provenance") or {}) or None,
        }

        try:
            total_bounds = osm_gdf.total_bounds
            avg_lon = (total_bounds[0] + total_bounds[2]) / 2
            avg_lat = (total_bounds[1] + total_bounds[3]) / 2
            min_lat, min_lon, max_lat, max_lon = ISRAEL_BOUNDS
            if not (min_lat <= avg_lat <= max_lat and min_lon <= avg_lon <= max_lon):
                logger.error(
                    "Downloaded data appears outside Israel/Palestine "
                    "(avg lat=%.4f, lon=%.4f). Check settlement name.",
                    avg_lat,
                    avg_lon,
                )
                return PipelineStatus.FAILURE
        except Exception as e:
            logger.warning("Could not validate geographic location: %s", e)

        if len(osm_gdf) > 50000:
            logger.warning(
                "Downloaded %s street segments — suspiciously large for a single city.",
                len(osm_gdf),
            )

        if "city" not in osm_gdf.columns:
            osm_gdf["city"] = chosen_place_str.split(",")[0].strip()

        if "city" in LAMAS_df.columns and "city_key" not in LAMAS_df.columns:
            LAMAS_df["city"] = normalize_city(LAMAS_df["city"])
        osm_gdf["city"] = normalize_city(osm_gdf["city"])
        if lamas_city:
            osm_gdf["city"] = lamas_city
        if "city_key" not in LAMAS_df.columns:
            LAMAS_df["city_key"] = city_key(LAMAS_df["city"])
        if "city_identity_key" not in LAMAS_df.columns:
            unique_cities = LAMAS_df["city"].dropna().unique()
            id_map = {c: settlement_identity_key(c) for c in unique_cities}
            id_series = LAMAS_df["city"].map(id_map)
            if LAMAS_df["city"].isna().any():
                id_series = id_series.fillna(settlement_identity_key(None))
            LAMAS_df["city_identity_key"] = id_series
        target_city_raw = lamas_city or osm_gdf["city"].iloc[0]
        target_city_key = canonical_key(target_city_raw)
        target_city_identity_key = settlement_identity_key(target_city_raw)

        _save_step(LAMAS_df, "step1_lamas_raw", file_identifier, save_intermediates)
        _save_step(osm_gdf, "step1_osm_raw", file_identifier, save_intermediates)

    except Exception as e:
        logger.error("FATAL ERROR during Data Acquisition: %s", e)
        logger.debug(traceback.format_exc())
        return PipelineStatus.FAILURE

    logger.info("[Step 2/5] Normalizing street names...")
    osm_gdf["normalized_name"] = osm_gdf["osm_name"].apply(normalize_street_name)

    if "osm_name_original" in osm_gdf.columns:
        osm_gdf["normalized_original"] = osm_gdf["osm_name_original"].apply(
            normalize_street_name
        )
    if "name:he" in osm_gdf.columns:
        osm_gdf["normalized_name:he"] = osm_gdf["name:he"].apply(normalize_street_name)

    osm_gdf = osm_gdf.dropna(subset=["normalized_name"]).copy()

    if osm_gdf.empty:
        logger.warning(
            "OSM data for %s has no named streets after normalization.",
            chosen_place_str,
        )
        return PipelineStatus.NO_DATA

    if save_intermediates:
        LAMAS_df["normalized_name"] = LAMAS_df["LAMAS_name"].apply(normalize_street_name)
        LAMAS_df = LAMAS_df.dropna(subset=["normalized_name"]).copy()
        _save_step(LAMAS_df, "step2_lamas_normalized", file_identifier, save_intermediates)
        _save_step(osm_gdf, "step2_osm_normalized", file_identifier, save_intermediates)
        lamas_city_df = _filter_lamas_by_city(
            LAMAS_df, target_city_key, target_identity_key=target_city_identity_key
        ).copy()
    else:
        # Filter to the target settlement before normalizing street names (100x faster).
        lamas_city_df = _filter_lamas_by_city(
            LAMAS_df, target_city_key, target_identity_key=target_city_identity_key
        ).copy()
        lamas_city_df["normalized_name"] = lamas_city_df["LAMAS_name"].apply(
            normalize_street_name
        )
        lamas_city_df = lamas_city_df.dropna(subset=["normalized_name"]).copy()

    logger.info("[Step 3/5] Running Fuzzy Matching (threshold=%.1f%%)...", confident_threshold)
    osm_city_label = osm_gdf["city"].iloc[0]
    settlement_record_mask = lamas_city_df["LAMAS_name"].map(
        lambda name: bool(target_city_key)
        and pd.notna(name)
        and canonical_key(name) == target_city_key
    )
    settlement_lamas_ids = set(
        lamas_city_df.loc[settlement_record_mask, "LAMAS_id"].astype(str)
    )
    lamas_street_df = lamas_city_df[
        ~lamas_city_df["LAMAS_id"].astype(str).isin(settlement_lamas_ids)
    ]

    if lamas_street_df.empty:
        # Nothing street-level to match against: the settlement is either
        # absent from LAMAS or present only as its own-name pseudo-record.
        # Running the fuzzy/AI stages would just report a misleading
        # "100% unmatched", so bail out with a dedicated status instead.
        if lamas_city_df.empty:
            no_lamas_reason = (
                f"LAMAS contains no records for settlement '{osm_city_label}'"
            )
        else:
            no_lamas_reason = (
                f"LAMAS contains only the settlement-name record for "
                f"'{osm_city_label}' (no street-level records)"
            )
        logger.warning("%s. Nothing to match against.", no_lamas_reason)
        return _finalize_no_lamas_streets(
            osm_gdf,
            osm_city_label,
            file_identifier,
            source_provenance,
            no_lamas_reason,
            save_intermediates,
            skip_html,
        )

    logger.info(
        "Matched '%s' to %d LAMAS street records (%d street-level, canonical city key '%s')",
        osm_city_label,
        len(lamas_city_df),
        len(lamas_street_df),
        target_city_key,
    )

    candidates_df = find_fuzzy_candidates(
        osm_gdf, lamas_city_df, confident_threshold=confident_threshold
    )
    _save_step(candidates_df, "step3_candidates", file_identifier, save_intermediates)

    logger.info(
        "[Step 4/5] (Optional) Running AI street matching (%s) for <%.0f%% streets...",
        ai_backend,
        confident_threshold,
    )
    ai_results: list[dict] = []
    lamas_aliases = build_lamas_aliases(lamas_city_df)
    laya_lamas_aliases = build_lamas_aliases(
        lamas_street_df, exclude_cryptic_synonyms=True
    )
    lamas_name_by_id = {lid: names[0] for lid, names in lamas_aliases.items() if names}

    if use_ai and laya_lamas_aliases:
        osm_gdf_in_city = osm_gdf[osm_gdf["city"] == osm_city_label]
        unmatched_rows = candidates_df[
            (candidates_df["status"] != "CONFIDENT")
            & (candidates_df["osm_id"].isin(osm_gdf_in_city["osm_id"]))
        ].merge(osm_gdf_in_city[["osm_id", "normalized_name"]], on="osm_id")
        unique_unmatched = unmatched_rows.dropna(
            subset=["normalized_name"]
        ).drop_duplicates(subset=["normalized_name"])
        # Every unmatched street goes to AI: the hardest cases are exactly
        # the ones the fuzzy stage cannot propose a usable candidate for, so
        # pre-filtering by similarity would hide them from the AI forever.
        # Precision is protected by the output gates in _finalize_mappings.
        unmatched_names = [
            row.normalized_name
            for row in unique_unmatched.itertuples(index=False)
        ]
        preferred_ids = {
            str(row.normalized_name): _clean_id(getattr(row, "best_LAMAS_id", ""))
            for row in unique_unmatched.itertuples(index=False)
            if _clean_id(getattr(row, "best_LAMAS_id", ""))
        }

        if unmatched_names:
            try:
                resolver = _get_ai_resolver(backend=ai_backend, model=ai_model)
            except Exception as exc:
                logger.warning("Failed to initialize AI resolver (%s): %s", ai_backend, exc)
                resolver = None

            if resolver is not None:
                logger.info(
                    "Sending %d unmatched OSM street names (%d named streets in city) "
                    "and %d city LAMAS street ids to AI (%s)...",
                    len(unmatched_names),
                    int(osm_gdf_in_city["normalized_name"].nunique()),
                    len(laya_lamas_aliases),
                    type(resolver).__name__,
                )
                try:
                    sig = inspect.signature(resolver.resolve_city)
                    supports_pref = "preferred_ids" in sig.parameters
                except (TypeError, ValueError):
                    supports_pref = False
                if supports_pref:
                    city_decisions = resolver.resolve_city(
                        osm_city_label,
                        unmatched_names,
                        laya_lamas_aliases,
                        preferred_ids=preferred_ids,
                    )
                else:
                    city_decisions = resolver.resolve_city(
                        osm_city_label, unmatched_names, laya_lamas_aliases
                    )
                valid_ids = set(laya_lamas_aliases)
                for row in unmatched_rows.itertuples(index=False):
                    decision = city_decisions.get(row.normalized_name)
                    if not decision:
                        continue
                    lamas_id = decision.get("lamas_id")
                    reasoning = decision.get("reasoning", "")
                    if lamas_id is not None:
                        lamas_id = str(lamas_id).strip()
                        if lamas_id.lower() in {"", "none", "null", "nan"}:
                            lamas_id = None
                        elif lamas_id not in valid_ids:
                            logger.warning(
                                "AI returned LAMAS ID %s not in city '%s'; discarding.",
                                lamas_id,
                                osm_city_label,
                            )
                            reasoning = "AI returned an ID outside the city LAMAS list"
                            lamas_id = None
                    ai_results.append(
                        {
                            "osm_id": row.osm_id,
                            "ai_suggested_LAMAS_id": lamas_id,
                            "ai_confidence": decision.get("confidence"),
                            "ai_reasoning": reasoning,
                            "ai_method": decision.get("method", "local_laya"),
                        }
                    )

    ai_decisions_df = pd.DataFrame(
        ai_results,
        columns=[
            "osm_id",
            "ai_suggested_LAMAS_id",
            "ai_confidence",
            "ai_reasoning",
            "ai_method",
        ],
    )
    _save_step(ai_decisions_df, "step4_ai_decisions", file_identifier, save_intermediates)

    logger.info("[Step 5/5] Finalizing diagnostic table and outputs...")
    osm_names_by_id = dict(
        zip(osm_gdf["osm_id"].astype(str), osm_gdf["normalized_name"].fillna("").astype(str))
    )
    merged_df, final_mapping_df = _finalize_mappings(
        candidates_df,
        ai_decisions_df,
        lamas_name_by_id=lamas_name_by_id,
        city_name=osm_city_label,
        osm_names_by_id=osm_names_by_id,
        lamas_aliases_by_id=lamas_aliases,
        osm_geometries_by_id=_build_projected_geometries(osm_gdf),
    )
    merged_df["osm_id"] = merged_df["osm_id"].astype(str)
    osm_gdf["osm_id"] = osm_gdf["osm_id"].astype(str)

    diagnostic_cols = [
        "osm_id",
        "status",
        "mapping_status",
        "best_score",
        "best_LAMAS_id",
        "best_LAMAS_name",
        "ai_suggested_LAMAS_id",
        "ai_confidence",
        "ai_reasoning",
        "ai_method",
    ]
    diagnostic_df_full = osm_gdf[_diagnostic_osm_columns(osm_gdf)].merge(
        merged_df[diagnostic_cols], on="osm_id", how="left"
    )
    diagnostic_df_full = diagnostic_df_full.merge(
        final_mapping_df[["osm_id", "final_LAMAS_id"]], on="osm_id", how="left"
    )

    metadata_columns = [
        column
        for column in (
            "LAMAS_key",
            "city_code",
            "official_code",
            "street_code",
            "street_name_status",
            "is_official",
            "id_source",
        )
        if column in lamas_city_df.columns
    ]
    if "LAMAS_id" in lamas_city_df.columns and metadata_columns:
        lamas_meta_source = lamas_city_df
        official_mask = _is_official_mask(lamas_meta_source)
        if official_mask is not None:
            lamas_meta_source = (
                lamas_meta_source.assign(_is_official_sort=official_mask.to_numpy())
                .sort_values("_is_official_sort", ascending=False, kind="mergesort")
                .drop(columns=["_is_official_sort"])
            )
        meta = lamas_meta_source.drop_duplicates(subset=["LAMAS_id"])[
            ["LAMAS_id", *metadata_columns]
        ].copy()
        meta["LAMAS_id"] = meta["LAMAS_id"].astype("string")
        meta = meta.rename(
            columns={
                "LAMAS_id": "final_LAMAS_id",
                "LAMAS_key": "final_LAMAS_key",
                "city_code": "final_city_code",
                "official_code": "final_official_code",
                "street_code": "final_street_code",
                "street_name_status": "final_street_name_status",
                "is_official": "final_is_official",
                "id_source": "final_id_source",
            }
        )
        diagnostic_df_full["final_LAMAS_id"] = diagnostic_df_full[
            "final_LAMAS_id"
        ].astype("string")
        overlap = [
            column
            for column in meta.columns
            if column != "final_LAMAS_id" and column in diagnostic_df_full.columns
        ]
        diagnostic_df_full = diagnostic_df_full.drop(columns=overlap).merge(
            meta, on="final_LAMAS_id", how="left"
        )

    try:
        from border_spillover import detect_border_spillovers

        diagnostic_df_full = detect_border_spillovers(
            diagnostic_df_full, osm_city_label, LAMAS_df
        )
    except Exception as exc:
        logger.warning("Border spillover classification failed for '%s': %s", osm_city_label, exc)

    _save_step(diagnostic_df_full, "diagnostic_report", file_identifier, save_intermediates)

    named_osm_count = diagnostic_df_full["normalized_name"].nunique()
    fuzzy_matched_count = diagnostic_df_full.loc[
        diagnostic_df_full["mapping_status"] == "APPROVED_FUZZY", "normalized_name"
    ].nunique()
    ai_matched_count = diagnostic_df_full.loc[
        diagnostic_df_full["mapping_status"] == "APPROVED_AI", "normalized_name"
    ].nunique()
    spillover_count = diagnostic_df_full.loc[
        diagnostic_df_full["mapping_status"] == "BORDER_SPILLOVER", "normalized_name"
    ].nunique()
    matched_count = diagnostic_df_full.loc[
        diagnostic_df_full["final_LAMAS_id"].notna(), "normalized_name"
    ].nunique()
    unmatched_count = named_osm_count - matched_count
    logger.info(
        "PIPELINE COMPLETED | Fuzzy (>=%.0f%%): %s | AI: %s | Total matched: %s | Unmatched: %s%s",
        confident_threshold,
        fuzzy_matched_count,
        ai_matched_count,
        matched_count,
        unmatched_count,
        f" | Border spillover: {spillover_count}" if spillover_count else "",
    )

    diagnostics = calculate_diagnostics(lamas_city_df, diagnostic_df_full, osm_gdf)
    logger.info("Diagnostic Summary: %s", diagnostics)

    if not skip_html:
        try:
            from generate_html import create_html_from_gdf

            os.makedirs("HTML", exist_ok=True)
            create_html_from_gdf(
                diagnostic_df_full,
                file_identifier,
                diagnostics,
                provenance=source_provenance,
                lamas_names_by_id=lamas_name_by_id,
                lamas_aliases_by_id=lamas_aliases,
            )
        except Exception as e:
            logger.warning("Failed to generate HTML visualization: %s", e)

    return PipelineStatus.SUCCESS


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Map OSM street names to LAMAS IDs.")
    parser.add_argument("place", nargs="?", help="Settlement name")
    parser.add_argument("--refresh", action="store_true", help="Refresh downloaded data")
    parser.add_argument("--no-ai", action="store_true", help="Disable AI street resolution")
    parser.add_argument(
        "--ai-backend",
        choices=["auto", "openrouter", "local"],
        default="auto",
        help="AI resolver backend (default: auto = OpenRouter with local Laya fallback)",
    )
    parser.add_argument(
        "--ai-model",
        default=None,
        help="Override OpenRouter Decisions model ID (default: perplexity/pplx-decider-v1.3:free)",
    )
    parser.add_argument(
        "--no-pbf",
        action="store_true",
        help="Disable local PBF extraction and use live Overpass API",
    )
    parser.add_argument(
        "--output-name",
        help="Name outputs separately, e.g. for comparing runs",
    )
    parser.add_argument(
        "--lamas-city",
        help="Authoritative LAMAS settlement name used to filter street records",
    )
    parser.add_argument(
        "--no-intermediates",
        action="store_true",
        help="Skip bulky intermediate pickles (diagnostic CSV is still saved)",
    )
    args = parser.parse_args()

    status = run_pipeline(
        place=args.place,
        force_refresh=args.refresh,
        use_ai=not args.no_ai,
        use_pbf=not args.no_pbf,
        output_name=args.output_name,
        lamas_city=args.lamas_city,
        save_intermediates=not args.no_intermediates,
        ai_backend=args.ai_backend,
        ai_model=args.ai_model,
    )
    # "Nothing to map" outcomes completed correctly — not failures.
    sys.exit(0 if status in (PipelineStatus.SUCCESS, *NO_DATA_STATUSES) else 1)

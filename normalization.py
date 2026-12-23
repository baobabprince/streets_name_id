"""
Street Name Normalization and Fuzzy Matching Module.

Provides:
1. Street-name normalization (Hebrew abbreviations with or without geresh,
   Hebrew/Arabic punctuation, niqqud, Arabic letter/digit folding, whitespace)
2. Grouping all LAMAS display names / synonyms by LAMAS_id
3. Single-threshold fuzzy matching (>= 90% confident; everything below goes to AI),
   boosted by a "core name" comparison that strips street-type prefixes so
   "סמטת אורן" matches "סמ אורן" and "משעול סייפן" matches "סייפן".
"""

import logging
import re
import unicodedata
from typing import Dict, List

import numpy as np
import pandas as pd
from rapidfuzz import fuzz, process

from arabic_matching import (
    DIGIT_RE as _DIGIT_RE,
    arabic_hebrew_skeleton,
    arabic_long_vowels_compatible,
    arabic_phonetic_skeleton,
    arabic_skeleton_to_hebrew_nouns,
    bare_hebrew_street_noun,
    extract_embedded_street_number,
    has_arabic,
    has_arabic_article_in_hebrew,
    has_hebrew,
    hebrew_arabic_article_form,
    hebrew_noun_to_arabic_skeletons,
    is_arab_style_lamas_city,
    is_latin_only,
    latin_arabic_to_hebrew_skeleton,
    latin_comparison_skeleton,
    latin_to_hebrew_skeleton,
    strip_arabic_street_prefix,
    transliterate_arabic_to_hebrew,
)
from settlement_names import canonical_key

logger = logging.getLogger(__name__)

DEFAULT_CONFIDENT_THRESHOLD = 90.0
ARABIC_TRANSLIT_CONFIDENT_THRESHOLD = 92.0
LATIN_ARABIC_CONFIDENT_THRESHOLD = 95.0

# Arabic letter folding (mirrors settlement_names._ARABIC_LETTERS) so Arabic
# script OSM names compare consistently against LAMAS spellings of the same
# street.  Kept local to avoid coupling the two modules' internals.
_ARABIC_LETTERS = str.maketrans({
    "أ": "ا", "إ": "ا", "آ": "ا", "ٱ": "ا",
    "ى": "ي", "ؤ": "و", "ئ": "ي", "ة": "ه",
    "\u0640": "",  # tatweel
})

# Arabic-Indic (٠-٩) and Persian (۰-۹) digits fold to ASCII digits so that
# "١٠٠" and "100" are the same street number.
_ARABIC_DIGITS = str.maketrans({
    chr(0x0660 + i): str(i) for i in range(10)
} | {
    chr(0x06F0 + i): str(i) for i in range(10)
})

# Quote-like characters removed entirely: ASCII ' " ` , Hebrew geresh ׳ and
# gershayim ״, curly quotes, modifier apostrophes.  The LAMAS and OSM sources
# mix all of these for the same name ("הב"ח" / "הב״ח", "ר' אליעזר" / "ר׳ אליעזר").
_PUNCTUATION_RE = re.compile(
    r"[.,;:!?'\"`\u05f3\u05f4\u2018\u2019\u201c\u201d\u02bc{}\[\]]"
)

# Every dash variant, including the Hebrew maqaf (א־סלאם), becomes a space.
_HYPHENS_RE = re.compile(r"[\u05be\u2010\u2011\u2012\u2013\u2014\u2015-]")

# Leading generic interchangeable road-type prefixes, stripped (repeatedly) for
# core-name comparison.  Distinct non-street feature types (כיכר, גשר, פארק, גן,
# טיילת, חניון, צומת, מחלף) are deliberately NOT stripped here so a square,
# bridge, or park never gets matched to an unrelated street of a similar name.
STREET_PREFIX_RE = re.compile(
    r"^(?:רחוב|רח|שדרות|שדרת|שד|דרך|דר|סמטת|סמטה|סמ|משעול|שביל|"
    r"מבוא|מעלה|מעלות|רחבת|נתיב|מדרגות|מעבר(?:\s+לרחוב|\s+ל)?|שכונת)\s+"
)

# Distinct non-street feature prefixes that must match the same feature family
# on the LAMAS side rather than being stripped onto plain streets.
NON_STREET_FEATURE_PREFIX_RE = re.compile(
    r"^\s*(כיכר|ככר|גשר|פארק|גן|טיילת|חניון|צומת|מחלף)\b"
)

# Spelling variants of the same non-street feature word (for family comparison).
_FEATURE_WORD_CANON = {
    "כיכר": "כיכר", "ככר": "כיכר", "גשר": "גשר", "פארק": "פארק", "גן": "גן",
    "טיילת": "טיילת", "חניון": "חניון", "צומת": "צומת", "מחלף": "מחלף",
}

# Honorific / title tokens optional when comparing multi-word person names
# (e.g. "הרב גד מכלוף" <-> "מכלוף גד", "פרופ' אברהם אמיר" <-> "אמיר אברהם").
_HONORIFIC_RE = re.compile(r"\b(?:הרב|הרבנית|רבנית|רבי|דר|פרופ|פרופסור|ראל)\b")

# Abbreviations applied AFTER punctuation removal, so geresh/period variants
# ("סמ'", "סמ.", "שכ'", "פרופ'") are covered by the bare-word patterns below.
# "ר" and "דר" are deliberately NOT expanded: they may mean רבי/ד"ר rather
# than רחוב/דרך (e.g. "ר' אליעזר בן יעקב").
_ABBREVIATIONS = [
    (r"\bרח(\d+)\b", r"רחוב \1"),
    (r"\bרח\b", "רחוב"),
    (r"\bשד\b", "שדרות"),
    # Fused or numbered alley abbreviations in LAMAS ("אל-תווחיד סמ1" / "סמ 1" -> "סמטה 1").
    (r"\bסמט?(\d+)\b", r"סמטה \1"),
    (r"\bסמטת\s+(?=\d+\b)", "סמטה "),
    (r"\bסמט?\s+(?=\d+\b)", "סמטה "),
    (r"\bסמט\s+", "סמטת "),
    (r"\bסמ\s+", "סמטת "),
    (r"\bשכ\s+", "שכונת "),
    (r"\bכי\s+", "כיכר "),
    (r"\bככר\b", "כיכר"),
    (r"\bפרופ\b", "פרופסור"),
]


def strip_street_prefix(name: str) -> str:
    """Strip leading generic Hebrew or Arabic street-type prefixes for core-name similarity.

    Repeatedly removes a leading street-type word ("דרך נתיב האבות" ->
    "נתיב האבות" -> "האבות"; "شارع 1108" -> "1108").  Callers should run
    :func:`normalize_street_name` first so bare abbreviations ("סמ אורן") are
    already expanded.
    """
    text = (name or "").strip()
    prev = None
    while prev != text:
        prev = text
        text = STREET_PREFIX_RE.sub("", text).strip()
        text = strip_arabic_street_prefix(text)
    return text


def normalize_street_name(name):
    """Normalize a street name (any language) for matching.

    Handles: niqqud/combining-mark removal, Arabic letter and digit folding,
    Hebrew abbreviation expansion with or without geresh, Hebrew geresh and
    gershayim variants, the Hebrew maqaf, and whitespace/punctuation noise.
    """
    if pd.isna(name) or name is None:
        return None

    name = str(name).strip()
    if not name:
        return None

    # 1. Unicode hygiene: drop combining marks (niqqud, Arabic harakat) and
    #    fold Arabic letters/digits so both script variants compare equal.
    name = "".join(
        char
        for char in unicodedata.normalize("NFKD", name)
        if not unicodedata.combining(char)
    )
    name = name.translate(_ARABIC_LETTERS).translate(_ARABIC_DIGITS)

    typo_fixes = [
        (r"\bסמתט\b", "סמטת"),
    ]
    for pattern, replacement in typo_fixes:
        name = re.sub(pattern, replacement, name)

    # 2. Dashes and dots between a Hebrew letter and a multi-letter Hebrew word
    #    ("א.ד.גורדון" -> "אד גורדון", preserving fused initials like "ש.י. עגנון" -> "שי עגנון")
    #    become spaces; quote-like punctuation is removed.  This must run before
    #    abbreviation expansion so "רח'"/"שד." collapse to bare words first
    #    ("אלג׳בל" and "אלג'בל" both become "אלגבל").
    name = _HYPHENS_RE.sub(" ", name)
    name = re.sub(r"(?<=[\u0590-\u05FF])\.(?=[\u0590-\u05FF]{2,})", " ", name)
    name = _PUNCTUATION_RE.sub("", name)

    # 3. Abbreviation expansion (see _ABBREVIATIONS above).
    for pattern, replacement in _ABBREVIATIONS:
        name = re.sub(pattern, replacement, name)

    name = re.sub(r"[()]", " ", name)
    name = re.sub(r"\s+", " ", name)
    name = name.strip()

    return name if name else None


# Person-name initials written with dots or a geresh ("ש.ז. לוין", "א.ד.גורדון",
# "ש' לוין") or as a two-letter gershayim acronym ("י\"ל פרץ", "ש״י עגנון").
# * The look-behind keeps abbreviations such as "רח'", "שד." and "סמ'" out:
#   their punctuated letter is preceded by another Hebrew letter.
# * A geresh initial must be followed by whitespace, so the transliteration
#   geresh of "ז'בוטינסקי", "ג'ורג'" or "צ'רצ'יל" is never read as an initial.
_HEB_LETTERS = "\u05d0-\u05ea"
_INITIALS_BLOCK_RE = re.compile(
    rf"(?<![{_HEB_LETTERS}])"
    rf"(?:(?:[{_HEB_LETTERS}](?:\.|['\u05f3\u2019](?=\s|$))\s*)+"
    rf"|[{_HEB_LETTERS}][\"\u05f4\u201d][{_HEB_LETTERS}](?![{_HEB_LETTERS}]))"
)
# Gershayim acronyms that are titles / connectives, not given-name initials.
_NON_INITIAL_ACRONYMS = frozenset({"דר", "עש", "עי", "רח"})
# Hebrew calendar months: date names like "ה' באייר" or "י\"ד באלול" start with
# a punctuated letter/number followed by "ב<month>", never a person's surname.
_HEBREW_MONTHS = frozenset({
    "תשרי", "חשון", "חשוון", "כסלו", "כסליו", "טבת", "שבט", "אדר",
    "ניסן", "אייר", "סיון", "סיוון", "תמוז", "אב", "אלול",
})


def split_person_initials(raw_name) -> tuple[tuple[str, ...], tuple[str, ...]] | None:
    """Split a raw street label into explicit given-name initials and full words.

    ``"ש.ז. לוין"`` -> ``(("ש", "ז"), ("לוין",))``.  Only *explicitly
    punctuated* initials count, because after normalization ``"ש.ז."`` turns
    into the ordinary-looking token ``"שז"``.  The initials must form a single
    block that precedes the surname (only a street-type prefix, an honorific or
    a feature word such as כיכר may come before it), so suffixes like
    ``"כפר גנים א'"`` and transliterations like ``"ז'בוטינסקי"`` are ignored.
    A lone ``ר'`` is the honorific רבי, and ``ד"ר`` / ``ע"ש`` are not initials.
    Returns ``None`` when there are no initials or no substantive surname.
    """
    if raw_name is None or (isinstance(raw_name, float) and pd.isna(raw_name)):
        return None
    text = "".join(
        char
        for char in unicodedata.normalize("NFKD", str(raw_name))
        if not unicodedata.combining(char)
    )
    text = _HYPHENS_RE.sub(" ", text)
    blocks = [
        m
        for m in _INITIALS_BLOCK_RE.finditer(text)
        if not (
            (letters := re.findall(rf"[{_HEB_LETTERS}]", m.group(0))) == ["ר"]
            and "." not in m.group(0)
        )
        and "".join(letters) not in _NON_INITIAL_ACRONYMS
    ]
    if len(blocks) != 1:
        return None
    block = blocks[0]
    initials = tuple(re.findall(rf"[{_HEB_LETTERS}]", block.group(0)))

    def _words(fragment: str) -> List[str]:
        norm = normalize_street_name(fragment) or ""
        return [
            tok for tok in strip_street_prefix(norm).split()
            if not _HONORIFIC_RE.fullmatch(tok)
        ]

    # Street-type prefixes are only stripped before a following word, so the
    # leading fragment ("רחוב ", "שד' ") is scored with a sentinel surname.
    lead = _words(text[: block.start()] + " קקק")[:-1]
    if len(lead) > 1 or (lead and lead[0] not in _FEATURE_WORD_CANON):
        return None
    tail = _words(text[block.end():])
    if not tail or any(len(tok) < 2 for tok in tail):
        return None
    if tail[0].startswith("ב") and tail[0][1:] in _HEBREW_MONTHS:
        return None
    if not any(len(tok) >= 3 and tok not in _FEATURE_WORD_CANON for tok in tail):
        return None
    return initials, tuple(lead + tail)


def _single_ktiv(token: str) -> str:
    return token.replace("יי", "י").replace("וו", "ו")


_HEBREW_SPELLING_EQUIV: tuple[tuple[str, str], ...] = (
    ("איריס", "אירוס"),
    ("אירית", "עירית"),
    ("שבטבט", "שבשבט"),
)

_HONORIFIC_PLACE_TITLE_RE = re.compile(
    r"^(?:הצדיק|האדמור|הרבי|הגאון|הרב|החכם)\s+מ(\S{4,})$"
)


def _canonical_hebrew_spelling(text: str) -> str:
    out = text
    for src, dst in _HEBREW_SPELLING_EQUIV:
        out = out.replace(src, dst)
    return out


def initials_expand_to(
    initials: tuple[str, ...], full_tokens: tuple[str, ...], lamas_tokens: tuple[str, ...]
) -> bool:
    """True when ``initials + full_tokens`` spell out ``lamas_tokens``.

    Every full OSM word must appear in the LAMAS name, and the LAMAS words that
    remain must be exactly as many as the initials and start with them, in
    order: ``ש ז + לוין`` -> ``לוין שמעון זאב`` (or ``שמעון זאב לוין``).
    """
    if not initials or not full_tokens:
        return False
    remaining = [_single_ktiv(tok) for tok in lamas_tokens]
    for tok in full_tokens:
        folded = _single_ktiv(tok)
        if folded not in remaining:
            return False
        remaining.remove(folded)
    if len(remaining) != len(initials):
        return False
    return all(tok[:1] == ini for tok, ini in zip(remaining, initials))


# Generic street / POI words that cannot appear in a spelled-out person street
# name.  Mirrors the guards in pipeline.py without importing it (normalization
# is the lower-level module and must not create an import cycle).
_SPELLED_NAME_NON_PERSON_TOKENS = frozenset({
    *set(_FEATURE_WORD_CANON),
    "רחוב", "רח", "שדרות", "שדרת", "שד", "דרך", "סמטה", "סמטת", "סמ",
    "משעול", "שביל", "שב", "מבוא", "מעלה", "מעלות", "רחבת", "נתיב", "מדרגות", "מעבר",
    "שכונה", "שכונת", "שכ", "ש", "שיכון", "שכונים", "כביש", "קריה", "קרית",
    "בית", "עיר", "עירייה", "עיריית", "מדינה", "ארץ", "כפר", "מושב",
    "מרכז", "תחנה", "תחנת", "רכבת", "קניון", "אצטדיון", "שער",
    "כניסה", "יציאה", "גישה", "חניון", "פארק", "גן", "ככר", "כיכר",
    "גשר", "טיילת", "צומת", "מחלף", "ציר", "צמוד", "שבט", "שבטי",
    "ספר", "מסחרי", "ביס", "ביח", "ישיבה", "ישבה", "אבות", "הסת",
    "מפקדה", "מפקד", "שר", "שופט", "מרן", "מלך", "נשיא",
    "מדרכה", "אופניים", "אופנים", "מסלול", "עמק", "בקעה", "מעגל",
    "חולים", "צפון", "דרום", "מזרח", "מערב", "נחל", "גבעה", "הר",
    "נחלה", "נחלת", "ברכה", "ברכת", "חיבור", "חכם", "מעיין", "מעיינות",
    "נוף", "סובב", "ישן", "ישנה", "חדש", "חדשה", "עתיק", "עתיקה", "חוצה",
})
_PATRONYMIC_PREFIXES = frozenset({"בן", "בר", "בת", "אבן", "אבו", "איבן", "אל", "א"})
_SPELLED_SURNAME_GIVEN_NAMES = frozenset(
    _single_ktiv(w)
    for w in {
        "אברהם", "יצחק", "יעקב", "משה", "אהרן", "אהרון", "דוד", "שלמה",
        "שמואל", "נפתלי", "יחזקאל", "אבשלום", "ראובן", "שמעון", "לוי",
        "יהודה", "דן", "גד", "אשר", "זבולון", "יששכר", "יוסף", "בנימין",
        "אליהו", "יונה", "ישעיהו", "ירמיהו", "דניאל", "חיים", "מנחם",
        "רחל", "שרה", "רבקה", "לאה", "מרים", "אסתר", "דבורה", "רות",
        "אפרים", "עמוס", "גדעון", "עקיבא", "יגאל", "איתמר", "שאול",
        "אליעזר", "אריה", "חנן", "נתן", "עוזי", "מאיר", "תמר", "אורי",
        "אור", "עודד", "אלון", "ארז", "גיא", "טל", "גל", "מור", "נועם",
        "עמית", "רועי", "שי", "אבי", "זאב", "צבי", "דב", "דוב", "ברוך",
        "יהושע", "ישראל", "עובדיה", "פנחס", "אלי",
    }
)


def _is_non_person_token(tok: str) -> bool:
    """True when ``tok`` (or its prefixed form ל/ב/ה/מ + noun) is a generic street/POI word."""
    return tok in _SPELLED_NAME_NON_PERSON_TOKENS or (
        len(tok) >= 3
        and tok[0] in "לבהמ"
        and tok[1:] in _SPELLED_NAME_NON_PERSON_TOKENS
    )


def split_spelled_person_name(
    core: str, raw_name: str | None = None
) -> tuple[tuple[str, ...], str] | None:
    """Split a spelled-out ``given names + surname`` street core.

    ``"חיים הרשקוביץ"`` -> ``(("חיים",), "הרשקוביץ")``.  Only the last
    substantive token is the surname; honorifics are ignored, generic
    street/POI words, patronymics (``בן ...``), and common given names
    used as the trailing token disqualify the label.
    """
    if raw_name is not None and any(ch in str(raw_name) for ch in "/()[];"):
        return None
    toks = [tok for tok in (core or "").split() if not _HONORIFIC_RE.fullmatch(tok)]
    if not (2 <= len(toks) <= 4):
        return None
    if any(_DIGIT_RE.search(tok) or _is_non_person_token(tok) for tok in toks):
        return None
    if toks[-2] in _PATRONYMIC_PREFIXES:
        return None
    surname = _single_ktiv(toks[-1])
    given = tuple(_single_ktiv(tok) for tok in toks[:-1])
    if (
        len(surname) < 4
        or surname in _SPELLED_SURNAME_GIVEN_NAMES
        or any(len(tok) < 2 for tok in given)
    ):
        return None
    return given, surname


def street_number_signature(name: str) -> tuple[str, ...]:
    """Digit sequences in a street name, folding Arabic and Persian numerals."""
    if name is None:
        return ()
    text = unicodedata.normalize("NFKC", str(name)).translate(_ARABIC_DIGITS)
    return tuple(_DIGIT_RE.findall(text))


def _row_is_official(value: object) -> bool:
    """Return True when a LAMAS metadata cell marks the row as the official name."""
    if value is None or pd.isna(value):
        return False
    if isinstance(value, (bool, np.bool_)):
        return bool(value)
    if isinstance(value, (int, np.integer)):
        return int(value) == 1
    if isinstance(value, (float, np.floating)):
        return value == 1.0
    return str(value).strip().lower() in {"true", "1", "yes", "official"}


def _is_official_mask(lamas_df: pd.DataFrame) -> pd.Series | None:
    """Return boolean Series identifying official LAMAS rows, or None if columnless."""
    if lamas_df is None or lamas_df.empty:
        return None
    if "is_official" in lamas_df.columns and lamas_df["is_official"].notna().any():
        return lamas_df["is_official"].map(_row_is_official)
    if (
        "street_name_status" in lamas_df.columns
        and lamas_df["street_name_status"].notna().any()
    ):
        return (
            lamas_df["street_name_status"]
            .fillna("")
            .astype(str)
            .str.strip()
            .str.lower()
            .eq("official")
        )
    return None


def _is_cryptic_abbreviated_synonym(name: str) -> bool:
    """Detect abbreviated institutional/housing LAMAS synonyms (e.g. 'ב זקנים ב ל')."""
    norm = normalize_street_name(name) or ""
    core = strip_street_prefix(norm)
    core = NON_STREET_FEATURE_PREFIX_RE.sub("", core).strip()
    toks = core.split()
    if len(toks) < 3:
        return False
    single_heb = [
        idx
        for idx, tok in enumerate(toks)
        if len(tok) == 1 and "\u0590" <= tok <= "\u05FF"
    ]
    if len(single_heb) < 2 or len(single_heb) == len(toks):
        return False
    if (
        single_heb == list(range(len(single_heb)))
        and len(toks) == len(single_heb) + 1
        and len(toks[-1]) >= 2
    ):
        return False
    return True


def build_lamas_aliases(
    lamas_df: pd.DataFrame, *, exclude_cryptic_synonyms: bool = False
) -> Dict[str, List[str]]:
    """Group all LAMAS street names by LAMAS_id with official names first.

    When official-row metadata is present, synonyms are ranked by similarity
    to the official name so genuine street-name variants stay ahead of
    unrelated institutional/historical synonyms, and cryptic multi-letter
    abbreviations can be excluded for AI shortlisting/prompting.
    """
    if lamas_df is None or lamas_df.empty:
        return {}
    official_mask = _is_official_mask(lamas_df)
    official_flags = (
        official_mask.tolist() if official_mask is not None else [False] * len(lamas_df)
    )
    all_sets: Dict[str, set[str]] = {}
    official_sets: Dict[str, set[str]] = {}
    for lamas_id, raw_name, is_off in zip(
        lamas_df["LAMAS_id"].tolist(),
        lamas_df["LAMAS_name"].tolist(),
        official_flags,
    ):
        if pd.isna(lamas_id) or pd.isna(raw_name):
            continue
        text = str(raw_name).strip()
        if not text:
            continue
        lid = str(lamas_id)
        all_sets.setdefault(lid, set()).add(text)
        if is_off:
            official_sets.setdefault(lid, set()).add(text)

    aliases: Dict[str, List[str]] = {}
    for lid, all_names in all_sets.items():
        if official_mask is not None:
            official_names = sorted(official_sets.get(lid, set()))
            synonym_set = all_names - set(official_names)
            if exclude_cryptic_synonyms and official_names:
                synonym_set = {
                    s for s in synonym_set if not _is_cryptic_abbreviated_synonym(s)
                }
            if official_names:
                off_core = strip_street_prefix(
                    normalize_street_name(official_names[0]) or ""
                )
                synonym_names = sorted(
                    synonym_set,
                    key=lambda s: (
                        _is_cryptic_abbreviated_synonym(s),
                        -float(
                            fuzz.WRatio(
                                strip_street_prefix(normalize_street_name(s) or ""),
                                off_core,
                            )
                        ),
                        s,
                    ),
                )
            else:
                synonym_names = sorted(
                    synonym_set,
                    key=lambda s: (_is_cryptic_abbreviated_synonym(s), s),
                )
            aliases[lid] = official_names + synonym_names
        else:
            aliases[lid] = sorted(all_names)
    return aliases


def _blend_score_matrix(left: List[str], right: List[str]) -> np.ndarray:
    """The project's standard fuzzy blend over two name lists (cdist)."""
    matrix = (
        process.cdist(left, right, scorer=fuzz.ratio, dtype=np.float64, workers=1)
        * 0.3
    )
    matrix += (
        process.cdist(
            left, right, scorer=fuzz.token_sort_ratio, dtype=np.float64, workers=1
        )
        * 0.3
    )
    matrix += (
        process.cdist(
            left, right, scorer=fuzz.token_set_ratio, dtype=np.float64, workers=1
        )
        * 0.4
    )
    return matrix


def find_fuzzy_candidates(
    osm_gdf: pd.DataFrame,
    lamas_df: pd.DataFrame,
    confident_threshold: float = DEFAULT_CONFIDENT_THRESHOLD,
) -> pd.DataFrame:
    """Match OSM street names against city LAMAS streets with one threshold.

    Streets scoring >= ``confident_threshold`` (default 90) are marked
    ``CONFIDENT``. Every named OSM street below the threshold is marked
    ``NEEDS_AI`` so the whole city's remainder can be resolved by AI.

    The score is ``max(full_name_blend, core_name_blend)`` where the core
    blend compares names after stripping street-type prefixes.  Safeguards:

    * Among tied top scores the candidate with the strongest full-name blend
      wins, so an exact match always beats a core-level match.
    * A top-score tie that only exists after prefix stripping and spans
      several LAMAS ids ("שדרות הרצל" vs "רחוב הרצל") is demoted to NEEDS_AI
      instead of being approved arbitrarily.
    * LAMAS names identical to the settlement's own name never participate in
      the core boost, so a road named "דרך <יישוב>" cannot confidently absorb
      the settlement pseudo-record.
    """
    empty_result = lambda: pd.DataFrame(
        {
            "osm_id": osm_gdf["osm_id"].tolist(),
            "status": ["MISSING"] * len(osm_gdf),
            "best_score": [0.0] * len(osm_gdf),
            "best_LAMAS_id": [None] * len(osm_gdf),
            "best_LAMAS_name": [None] * len(osm_gdf),
        }
    )

    unique_osm_streets = osm_gdf[["normalized_name"]].drop_duplicates().dropna()
    if unique_osm_streets.empty:
        return empty_result()

    normalized_lamas_df = lamas_df.dropna(
        subset=["LAMAS_id", "normalized_name"]
    ).copy()
    if normalized_lamas_df.empty:
        return empty_result()

    normalized_lamas_df["normalized_name"] = normalized_lamas_df[
        "normalized_name"
    ].astype(str)
    normalized_lamas_df["LAMAS_id"] = normalized_lamas_df["LAMAS_id"].astype(str)

    unique_name_to_ids: Dict[str, List[str]] = {}
    display_name_by_id: Dict[str, str] = {}
    official_display_ids: set[str] = set()
    id_order: Dict[str, int] = {}
    official_mask = _is_official_mask(normalized_lamas_df)
    official_flags = (
        official_mask.tolist()
        if official_mask is not None
        else [False] * len(normalized_lamas_df)
    )
    for (lamas_id, normalized_name, display_name), is_off in zip(
        normalized_lamas_df[
            ["LAMAS_id", "normalized_name", "LAMAS_name"]
        ].itertuples(index=False, name=None),
        official_flags,
    ):
        lid = str(lamas_id)
        name = str(normalized_name)
        ids = unique_name_to_ids.setdefault(name, [])
        if lid not in ids:
            ids.append(lid)
        if pd.notna(display_name):
            disp = str(display_name).strip()
            if disp and (
                lid not in display_name_by_id
                or (is_off and lid not in official_display_ids)
            ):
                display_name_by_id[lid] = disp
                if is_off:
                    official_display_ids.add(lid)
        id_order.setdefault(lid, len(id_order))

    lamas_name_candidates = list(unique_name_to_ids)
    osm_names = unique_osm_streets["normalized_name"].astype(str).tolist()

    # Settlement own-name records (and all spelling aliases sharing their LAMAS_id,
    # e.g. 9000 "ג'ולס"/"ג'וליס") are ineligible for core-level / cross-script matching.
    settlement_key = ""
    if "city" in osm_gdf.columns and len(osm_gdf):
        settlement_key = canonical_key(osm_gdf["city"].iloc[0])
    settlement_ids: set[str] = set()
    if settlement_key:
        for name, lids in unique_name_to_ids.items():
            if canonical_key(name) == settlement_key:
                settlement_ids.update(lids)

    osm_core_names = [strip_street_prefix(name) for name in osm_names]
    lamas_core_names: List[str] = []
    for name in lamas_name_candidates:
        lids = unique_name_to_ids[name]
        if settlement_key and (
            canonical_key(name) == settlement_key
            or (settlement_ids and all(lid in settlement_ids for lid in lids))
        ):
            lamas_core_names.append("")
        else:
            lamas_core_names.append(strip_street_prefix(name))

    osm_highways_by_name: Dict[str, set[str]] = {}
    if "highway" in osm_gdf.columns:
        for norm_n, hw_val in zip(osm_gdf["normalized_name"], osm_gdf["highway"]):
            if pd.isna(norm_n) or hw_val is None or (isinstance(hw_val, float) and pd.isna(hw_val)):
                continue
            vals = hw_val if isinstance(hw_val, (list, tuple, set)) else [hw_val]
            hw_set = osm_highways_by_name.setdefault(str(norm_n), set())
            for item in vals:
                token = str(item).strip().lower()
                if token and token != "nan":
                    hw_set.add(token)

    _ALLEY_HIGHWAYS = {"footway", "steps", "pedestrian", "path", "cycleway"}
    _ROAD_HIGHWAYS = {"residential", "tertiary", "secondary", "primary", "unclassified", "living_street", "trunk"}
    _ALLEY_LAMAS_RE = re.compile(r"^(?:סמ|סמטה|סמטת|שביל|מדרגות|משעול)\b")
    _ROAD_LAMAS_RE = re.compile(r"^(?:רח|רחוב|שדרות|שדרת|שד|דרך|מבוא)\b")
    _NB_LAMAS_RE = re.compile(r"^(?:שכ|שכונת)\b")

    lid_has_alley: Dict[str, bool] = {}
    lid_has_road: Dict[str, bool] = {}
    lid_is_nb_disp: Dict[str, bool] = {}
    for lid, norm_n in normalized_lamas_df[["LAMAS_id", "normalized_name"]].itertuples(index=False, name=None):
        s_lid = str(lid)
        s_name = str(norm_n).strip()
        if _ALLEY_LAMAS_RE.match(s_name):
            lid_has_alley[s_lid] = True
        if _ROAD_LAMAS_RE.match(s_name):
            lid_has_road[s_lid] = True
    for lid, disp_n in display_name_by_id.items():
        if _NB_LAMAS_RE.match(str(disp_n).strip()):
            lid_is_nb_disp[lid] = True

    def _resolve_tied_ids_by_highway(q_name: str, q_core: str, tied_ids: set[str]) -> str | None:
        if q_name != q_core:
            return None
        hws = osm_highways_by_name.get(q_name)
        if not hws:
            return None
        if hws.issubset(_ALLEY_HIGHWAYS):
            alley_only = {
                lid for lid in tied_ids if lid_has_alley.get(lid) and not lid_has_road.get(lid)
            }
            if len(alley_only) == 1:
                return next(iter(alley_only))
        elif hws.issubset(_ROAD_HIGHWAYS):
            road_only = {
                lid for lid in tied_ids if lid_has_road.get(lid) and not lid_has_alley.get(lid)
            }
            if len(road_only) == 1:
                return next(iter(road_only))
        return None

    logger.info(
        "Fuzzy matching %s unique OSM street names against %s LAMAS names (threshold=%.1f)...",
        len(osm_names),
        len(lamas_name_candidates),
        confident_threshold,
    )

    def _score_hebrew_batch(
        batch_names: List[str], batch_cores: List[str]
    ) -> List[dict]:
        score_matrix = _blend_score_matrix(batch_names, lamas_name_candidates)
        if any(batch_cores):
            core_matrix = _blend_score_matrix(batch_cores, lamas_core_names)
        else:
            core_matrix = np.zeros_like(score_matrix)
        final_matrix = np.maximum(score_matrix, core_matrix)

        results: List[dict] = []
        for row_index, q_name in enumerate(batch_names):
            row_final = final_matrix[row_index]
            row_full = score_matrix[row_index]
            best_score = float(row_final.max())
            tied = np.flatnonzero(row_final >= best_score - 1e-9)
            tied_full_best = float(row_full[tied].max())
            finalists = tied[row_full[tied] >= tied_full_best - 1e-9]

            best_lid = min(
                (
                    lid
                    for idx in finalists
                    for lid in unique_name_to_ids[lamas_name_candidates[idx]]
                ),
                key=id_order.__getitem__,
            )

            status = "CONFIDENT" if best_score >= confident_threshold else "NEEDS_AI"
            tied_ids = {
                lid
                for idx in tied
                for lid in unique_name_to_ids[lamas_name_candidates[idx]]
            }
            if (
                status == "CONFIDENT"
                and len(tied_ids) > 1
                and tied_full_best < confident_threshold
            ):
                resolved_lid = None
                if not _NB_LAMAS_RE.match(q_name):
                    non_nb = {lid for lid in tied_ids if not lid_is_nb_disp.get(lid)}
                    if len(non_nb) == 1:
                        resolved_lid = next(iter(non_nb))
                if resolved_lid is None:
                    resolved_lid = _resolve_tied_ids_by_highway(
                        q_name, batch_cores[row_index], tied_ids
                    )
                if resolved_lid is not None:
                    best_lid = resolved_lid
                else:
                    # The tie exists only after prefix stripping and spans several
                    # LAMAS ids — ambiguous; defer to AI/review instead of guessing.
                    status = "NEEDS_AI"
                    logger.debug(
                        "Ambiguous core-level match for '%s' across %d LAMAS ids; "
                        "deferring to AI.",
                        q_name,
                        len(tied_ids),
                    )

            best_lamas_name = display_name_by_id.get(
                best_lid, lamas_name_candidates[finalists[0]]
            )
            results.append(
                {
                    "status": status,
                    "best_score": best_score,
                    "best_LAMAS_id": best_lid,
                    "best_LAMAS_name": best_lamas_name,
                }
            )
        return results

    street_name_results: Dict[str, dict] = {}
    batch_size = 128
    for batch_start in range(0, len(osm_names), batch_size):
        batch_names = osm_names[batch_start : batch_start + batch_size]
        batch_cores = osm_core_names[batch_start : batch_start + batch_size]
        for osm_name, res in zip(
            batch_names, _score_hebrew_batch(batch_names, batch_cores)
        ):
            street_name_results[osm_name] = res

    # Cross-script Arabic / Latin-Arabic / Hebrew-Arabic-article / embedded-number
    # rescue pass for streets still below confident_threshold.
    unresolved_osm = [
        name for name, res in street_name_results.items() if res["status"] != "CONFIDENT"
    ]
    if unresolved_osm:
        raw_by_norm: Dict[str, str] = {}
        if "osm_name" in osm_gdf.columns:
            for norm_n, raw_n in zip(osm_gdf["normalized_name"], osm_gdf["osm_name"]):
                if pd.notna(norm_n) and pd.notna(raw_n) and str(norm_n) not in raw_by_norm:
                    raw_by_norm[str(norm_n)] = str(raw_n)
        orig_by_norm: Dict[str, str] = {}
        if "osm_name_original" in osm_gdf.columns:
            for norm_n, orig_n in zip(osm_gdf["normalized_name"], osm_gdf["osm_name_original"]):
                if pd.notna(norm_n) and pd.notna(orig_n) and str(norm_n) not in orig_by_norm:
                    orig_by_norm[str(norm_n)] = str(orig_n)
        # Every distinct raw label per normalized name: punctuation such as the
        # dots in "ש.ז. לוין" is lost by normalization ("שז לוין") but is the
        # only evidence that the label carries person-name initials.
        raws_by_norm: Dict[str, List[str]] = {}
        for raw_col in ("osm_name", "osm_name_original"):
            if raw_col not in osm_gdf.columns:
                continue
            for norm_n, raw_n in zip(osm_gdf["normalized_name"], osm_gdf[raw_col]):
                if pd.isna(norm_n) or pd.isna(raw_n):
                    continue
                bucket = raws_by_norm.setdefault(str(norm_n), [])
                if str(raw_n) not in bucket:
                    bucket.append(str(raw_n))

        non_settlement_lamas = [
            (name, core)
            for name, core in zip(lamas_name_candidates, lamas_core_names)
            if core  # settlement own-name records were blanked out above
        ]
        is_arab_city = is_arab_style_lamas_city([name for name, _ in non_settlement_lamas])

        raw_city = (
            str(osm_gdf["city"].iloc[0]).strip()
            if "city" in osm_gdf.columns
            and len(osm_gdf)
            and pd.notna(osm_gdf["city"].iloc[0])
            else ""
        )
        raw_city_parts = (
            [raw_city, *re.split(r"[-–—]", raw_city)]
            if any(sep in raw_city for sep in ("-", "–", "—"))
            else [raw_city]
        )
        constituent_suffixes: List[str] = sorted(
            {
                norm_part
                for part in raw_city_parts
                if (norm_part := normalize_street_name(part.strip()))
                and has_hebrew(norm_part)
                and len(norm_part) >= 3
            },
            key=len,
            reverse=True,
        )
        is_merged_city = (
            any(sep in raw_city for sep in ("-", "–", "—"))
            and len(constituent_suffixes) >= 2
        )

        # Precompute LAMAS lookup structures once per city.
        exact_core_to_ids: Dict[str, set[str]] = {}
        sorted_toks_to_ids: Dict[tuple[str, ...], set[str]] = {}
        hon_ktiv_toks_to_ids: Dict[tuple[str, ...], set[str]] = {}
        single_ktiv_to_ids: Dict[str, set[str]] = {}
        single_he_article_to_ids: Dict[str, set[str]] = {}
        spelling_equiv_to_ids: Dict[str, set[str]] = {}
        honorific_place_to_ids: Dict[str, set[str]] = {}
        definite_har_to_ids: Dict[str, set[str]] = {}
        constituent_base_to_ids: Dict[str, set[str]] = {}
        num_to_ids: Dict[str, set[str]] = {}
        skel_entries: Dict[str, List[tuple[str, str, List[str]]]] = {}
        phon_entries: Dict[str, List[tuple[str, str, List[str], bool]]] = {}
        phon_loanword_entries: Dict[str, List[tuple[str, List[str]]]] = {}
        bare_he_entries: Dict[str, List[tuple[str, List[str]]]] = {}
        lat_skel_entries: Dict[str, List[tuple[str, List[str]]]] = {}
        art_strict: Dict[str, List[tuple[str, bool, List[str], str]]] = {}
        art_attached: Dict[str, List[tuple[str, bool, List[str]]]] = {}
        lcores_by_id: Dict[str, List[str]] = {}
        lnames_by_id: Dict[str, List[str]] = {}
        # Person-name words (honorifics removed) of every official name *and*
        # synonym, indexed by each ktiv-folded word, for initials expansion.
        initials_index: Dict[str, List[tuple[str, tuple[str, ...], str | None]]] = {}
        person_aliases_by_id: Dict[str, List[tuple[str, ...]]] = {}
        person_token_to_ids: Dict[str, set[str]] = {}
        bare_person_alias_to_ids: Dict[str, set[str]] = {}
        bare_official_person_index: Dict[tuple[tuple[str, ...], str | None], set[str]] = {}

        def _hon_ktiv_tokens(text: str) -> tuple[str, ...]:
            cleaned = re.sub(r"\s+", " ", _HONORIFIC_RE.sub("", text)).strip()
            cleaned = cleaned.replace("יי", "י").replace("וו", "ו")
            return tuple(sorted(cleaned.split()))

        for lname, lcore in non_settlement_lamas:
            lids = unique_name_to_ids[lname]
            l_digs = _DIGIT_RE.findall(lcore)
            exact_core_to_ids.setdefault(lcore, set()).update(lids)
            l_toks = tuple(sorted(lcore.split()))
            if len(l_toks) >= 2:
                sorted_toks_to_ids.setdefault(l_toks, set()).update(lids)
            l_hk = _hon_ktiv_tokens(lcore)
            if len(l_hk) >= 2:
                hon_ktiv_toks_to_ids.setdefault(l_hk, set()).update(lids)
            if (
                not l_digs
                and " " not in lcore
                and len(lcore) >= 3
                and has_hebrew(lcore)
                and not NON_STREET_FEATURE_PREFIX_RE.match(lname)
                and not NON_STREET_FEATURE_PREFIX_RE.match(lcore)
            ):
                l_single_ktiv = lcore.replace("יי", "י").replace("וו", "ו")
                if len(l_single_ktiv) >= 3:
                    single_ktiv_to_ids.setdefault(l_single_ktiv, set()).update(lids)
            if (
                not l_digs
                and has_hebrew(lcore)
                and not NON_STREET_FEATURE_PREFIX_RE.match(lname)
                and not NON_STREET_FEATURE_PREFIX_RE.match(lcore)
            ):
                if " " not in lcore:
                    l_stem = (
                        lcore[1:]
                        if (len(lcore) >= 5 and lcore.startswith("ה"))
                        else lcore
                    )
                    if len(l_stem) >= 4:
                        single_he_article_to_ids.setdefault(l_stem, set()).update(lids)
                    if len(lcore) >= 5 and lcore.startswith("ה"):
                        definite_har_to_ids.setdefault(lcore, set()).update(lids)
                else:
                    m_place = _HONORIFIC_PLACE_TITLE_RE.match(lcore)
                    if m_place:
                        honorific_place_to_ids.setdefault(m_place.group(1), set()).update(lids)
                if any(src in lcore or dst in lcore for src, dst in _HEBREW_SPELLING_EQUIV):
                    l_canon = _canonical_hebrew_spelling(lcore)
                    spelling_equiv_to_ids.setdefault(l_canon, set()).update(lids)
                    if " " not in l_canon and len(l_canon) >= 5 and l_canon.startswith("ה"):
                        spelling_equiv_to_ids.setdefault(l_canon[1:], set()).update(lids)
                if constituent_suffixes:
                    constituent_base_to_ids.setdefault(lcore, set()).update(lids)
                    for suffix in constituent_suffixes:
                        if lcore.endswith(" " + suffix):
                            lbase = lcore[: -(len(suffix) + 1)].strip()
                            if len(lbase) >= 3:
                                constituent_base_to_ids.setdefault(lbase, set()).update(lids)
            if not l_digs and has_hebrew(lcore):
                l_person = tuple(
                    tok for tok in lcore.split() if not _HONORIFIC_RE.fullmatch(tok)
                )
                l_feat = NON_STREET_FEATURE_PREFIX_RE.match(lname)
                l_feat_word = _FEATURE_WORD_CANON.get(l_feat.group(1)) if l_feat else None
                if l_person:
                    folded_person = tuple(_single_ktiv(tok) for tok in l_person)
                    for lid in lids:
                        person_aliases_by_id.setdefault(lid, []).append(folded_person)
                    if len(folded_person) == 1:
                        bare_person_alias_to_ids.setdefault(
                            folded_person[0], set()
                        ).update(lids)
                    for tok in set(folded_person):
                        person_token_to_ids.setdefault(tok, set()).update(lids)
                if len(l_person) >= 2:
                    for tok in set(l_person):
                        for lid in lids:
                            initials_index.setdefault(_single_ktiv(tok), []).append(
                                (lid, l_person, l_feat_word)
                            )
            for lid in lids:
                lcores_by_id.setdefault(lid, []).append(lcore)
                lnames_by_id.setdefault(lid, []).append(lname)
            if re.fullmatch(r"\d{3,4}", lcore):
                num_to_ids.setdefault(lcore, set()).update(lids)
            l_has_ar_art = has_arabic_article_in_hebrew(
                lcore, allow_attached_al=is_arab_city
            )
            lsk = arabic_hebrew_skeleton(lcore)
            if lsk and len(lsk.replace(" ", "")) >= 3:
                for lid in lids:
                    skel_entries.setdefault(lsk, []).append((lid, lcore, l_digs))
                llsk = latin_comparison_skeleton(lsk)
                if llsk and len(llsk.replace(" ", "")) >= 3:
                    for lid in lids:
                        lat_skel_entries.setdefault(llsk, []).append((lid, l_digs))
            # For Arabic square/roundabout names ("ساحة ترشيحا" -> "כיכר תרשיחא"),
            # also index the כיכר-stripped skeleton in skel_entries.
            lcore_no_sq = re.sub(r"^(?:כיכר|ככר)\s+", "", lcore).strip()
            if lcore_no_sq != lcore:
                lsk_sq = arabic_hebrew_skeleton(lcore_no_sq)
                if lsk_sq and len(lsk_sq.replace(" ", "")) >= 3:
                    for lid in lids:
                        skel_entries.setdefault(lsk_sq, []).append((lid, lcore_no_sq, l_digs))
            lph = arabic_phonetic_skeleton(lcore)
            if lph and len(lph.replace(" ", "")) >= 3:
                for lid in lids:
                    phon_entries.setdefault(lph, []).append((lid, lcore, l_digs, l_has_ar_art))
                if " " not in lph and len(lph) >= 5 and ("ק" in lph or "כ" in lph):
                    lph_k = lph.replace("ק", "כ")
                    for lid in lids:
                        phon_loanword_entries.setdefault(lph_k, []).append((lid, l_digs))
            lbare = bare_hebrew_street_noun(lcore)
            if lbare and len(lbare.replace(" ", "")) >= 2:
                for lid in lids:
                    bare_he_entries.setdefault(lbare, []).append((lid, l_digs))
            af_strict = hebrew_arabic_article_form(lcore, strip_attached_al=False)
            if af_strict and len(af_strict.replace(" ", "")) >= 3:
                # Preserve the literal (non-vowel-folded) article-stripped form so
                # mixed cities don't equate unrelated Hebrew words like תקוה vs תקווא.
                lit_lcore = re.sub(r"(?:^|\s)(?:אל|א)(?=\s)", " ", lcore).strip()
                lit_lcore = re.sub(r"\s+", " ", lit_lcore)
                for lid in lids:
                    art_strict.setdefault(af_strict, []).append(
                        (lid, l_has_ar_art, l_digs, lit_lcore)
                    )
            if is_arab_city:
                af_att = hebrew_arabic_article_form(
                    lcore, strip_attached_al=True, strip_he_prefix=True
                )
                if af_att and len(af_att.replace(" ", "")) >= 3:
                    for lid in lids:
                        art_attached.setdefault(af_att, []).append((lid, l_has_ar_art, l_digs))
        skel_items = list(skel_entries.items())
        lat_skel_items = list(lat_skel_entries.items())

        def _pick_best_lid(lids: set[str]) -> str:
            return min(lids, key=id_order.__getitem__)

        def _is_neighborhood_id(lid: str) -> bool:
            disp = str(display_name_by_id.get(lid, "")).strip()
            return bool(re.match(r"^(?:שכ|שכונת)\b", disp))

        def _is_spelled_neighborhood_id(lid: str) -> bool:
            disp = str(display_name_by_id.get(lid, "")).strip()
            if re.match(r"^(?:שכ|שכונת|ש)\b", disp):
                return True
            if re.match(r"^(?:רח|רחוב|שדרות|שדרת|שד|דרך|סמ|סמטה|סמטת)\b", disp):
                return False
            return any(
                re.match(r"^(?:שכ|שכונת|ש)\s+", nm.strip())
                for nm in lnames_by_id.get(lid, [])
            )

        for lid, disp_name in display_name_by_id.items():
            if lid in settlement_ids or _is_neighborhood_id(lid):
                continue
            d_norm = normalize_street_name(disp_name) or ""
            d_core = strip_street_prefix(d_norm)
            if not d_core or _DIGIT_RE.findall(d_core) or not has_hebrew(d_core):
                continue
            d_person = tuple(
                _single_ktiv(tok)
                for tok in d_core.split()
                if not _HONORIFIC_RE.fullmatch(tok)
            )
            if not d_person:
                continue
            d_feat = NON_STREET_FEATURE_PREFIX_RE.match(d_norm)
            d_feat_word = _FEATURE_WORD_CANON.get(d_feat.group(1)) if d_feat else None
            bare_official_person_index.setdefault((d_person, d_feat_word), set()).add(lid)

        def _is_square_id(lid: str) -> bool:
            return any(
                re.match(r"^(?:כיכר|ככר)\b", nm.strip())
                for nm in lnames_by_id.get(lid, [])
            )

        def _disambiguate_arabic_tie(
            raw_ar: str, he_tr: str, tied_lids: set[str]
        ) -> set[str]:
            """Break cross-ID skeleton ties using street-type and exact-transliteration signals."""
            cands = set(tied_lids)
            raw_words = re.sub(r"\s+", " ", raw_ar.strip()).split()
            first_ar = raw_words[0].replace("ة", "ه") if raw_words else ""

            # 1. Square/roundabout prefix in Arabic prefers כיכר/ככר in LAMAS.
            if first_ar in {"ساحه", "الساحه", "ميدان", "الميدان", "دوار", "الدوار"}:
                sq = {lid for lid in cands if _is_square_id(lid)}
                if sq and len(sq) < len(cands):
                    cands = sq

            # 2. Roads/streets (not حي/حارة) prefer street records over neighborhood (שכ) records.
            if len(cands) > 1 and first_ar not in {"حي", "الحي", "حاره", "الحاره"}:
                non_nb = {lid for lid in cands if not _is_neighborhood_id(lid)}
                if non_nb and len(non_nb) < len(cands):
                    cands = non_nb

            # 3. Prefer a unique candidate with clearly higher un-stripped Hebrew fidelity
            #    (preserves vowels and צ vs ס so e.g. אלסהל beats צה"ל, אלסעדיה beats סעידה).
            if len(cands) > 1:
                tr_form = hebrew_arabic_article_form(he_tr, strip_attached_al=True)
                if tr_form:
                    lid_scores: List[tuple[float, str]] = []
                    for lid in cands:
                        best_f = max(
                            (
                                float(
                                    fuzz.ratio(
                                        tr_form,
                                        hebrew_arabic_article_form(
                                            lc, strip_attached_al=True
                                        ),
                                    )
                                )
                                for lc in lcores_by_id.get(lid, [])
                            ),
                            default=0.0,
                        )
                        lid_scores.append((best_f, lid))
                    lid_scores.sort(key=lambda x: x[0], reverse=True)
                    if (
                        len(lid_scores) >= 2
                        and lid_scores[0][0] >= 95.0
                        and lid_scores[0][0] - lid_scores[1][0] >= 6.0
                    ):
                        return {lid_scores[0][1]}
            return cands

        def _match_arabic_raw(raw_ar: str) -> dict | None:
            """Match an Arabic-script street name against LAMAS Hebrew candidates."""
            he_translit = transliterate_arabic_to_hebrew(raw_ar, strip_prefix=True)
            sk = arabic_hebrew_skeleton(he_translit)
            t_digs = _DIGIT_RE.findall(he_translit)
            best_sc = 0.0
            best_lids: set[str] = set()
            if sk and len(sk.replace(" ", "")) >= 3:
                for lsk, entries in skel_items:
                    sc = float(fuzz.ratio(sk, lsk))
                    if sc < max(best_sc - 1e-9, 75.0):
                        continue
                    valid_lids = {
                        lid for lid, lcore, l_digs in entries
                        if l_digs == t_digs
                        and arabic_long_vowels_compatible(he_translit, lcore)
                    }
                    if not valid_lids:
                        continue
                    if sc > best_sc + 1e-9:
                        best_sc = sc
                        best_lids = valid_lids
                    elif abs(sc - best_sc) <= 1e-9:
                        best_lids |= valid_lids
                if len(best_lids) > 1 and best_sc >= ARABIC_TRANSLIT_CONFIDENT_THRESHOLD:
                    best_lids = _disambiguate_arabic_tie(raw_ar, he_translit, best_lids)
                if best_lids and best_sc >= ARABIC_TRANSLIT_CONFIDENT_THRESHOLD and len(best_lids) == 1:
                    lid = _pick_best_lid(best_lids)
                    return {
                        "status": "CONFIDENT",
                        "best_score": best_sc,
                        "best_LAMAS_id": lid,
                        "best_LAMAS_name": display_name_by_id.get(lid, ""),
                    }

            # 2b. Exact Arabic-to-Hebrew phonetic skeleton match (ט<->ת, ח<->כ, interior א),
            #     plus trailing feminine -ה (e.g. نتاف -> נטאף, البيرة -> אלביארה, الزيتونة -> אלזיתון).
            ph = arabic_phonetic_skeleton(he_translit)
            if ph and len(ph.replace(" ", "")) >= 3:
                ph_lids = {
                    lid
                    for lid, lcore, l_digs, _ in phon_entries.get(ph, [])
                    if l_digs == t_digs
                    and arabic_long_vowels_compatible(he_translit, lcore)
                }
                if len(ph_lids) > 1:
                    ph_lids = _disambiguate_arabic_tie(raw_ar, he_translit, ph_lids)
                if len(ph_lids) == 1:
                    lid = _pick_best_lid(ph_lids)
                    return {
                        "status": "CONFIDENT",
                        "best_score": 100.0,
                        "best_LAMAS_id": lid,
                        "best_LAMAS_name": display_name_by_id.get(lid, ""),
                    }
                if len(ph) >= 4 and ph.endswith("ה"):
                    fem_lids = {
                        lid
                        for lid, lcore, l_digs, _ in phon_entries.get(ph[:-1], [])
                        if l_digs == t_digs
                        and arabic_long_vowels_compatible(he_translit, lcore)
                    }
                    if len(fem_lids) > 1:
                        fem_lids = _disambiguate_arabic_tie(raw_ar, he_translit, fem_lids)
                    if len(fem_lids) == 1:
                        lid = _pick_best_lid(fem_lids)
                        return {
                            "status": "CONFIDENT",
                            "best_score": 95.0,
                            "best_LAMAS_id": lid,
                            "best_LAMAS_name": display_name_by_id.get(lid, ""),
                        }

                # 2b2. Long single-word foreign loanword fallback folding ק<->כ
                #      (e.g. شارع كونتيكت -> כנתכת <-> קונטיקט -> קנתקת).
                if " " not in ph and len(ph) >= 5 and ("ק" in ph or "כ" in ph):
                    ph_k = ph.replace("ק", "כ")
                    loan_lids = {
                        lid
                        for lid, l_digs in phon_loanword_entries.get(ph_k, [])
                        if l_digs == t_digs
                    } - settlement_ids
                    if len(loan_lids) == 1:
                        lid = _pick_best_lid(loan_lids)
                        return {
                            "status": "CONFIDENT",
                            "best_score": 95.0,
                            "best_LAMAS_id": lid,
                            "best_LAMAS_name": display_name_by_id.get(lid, ""),
                        }

                # 2c. Curated Arabic -> Hebrew street-noun translation (e.g. شارع السلام -> דרך השלום).
                he_nouns = arabic_skeleton_to_hebrew_nouns(ph)
                if he_nouns and not t_digs:
                    gloss_lids = {
                        lid
                        for he_n in he_nouns
                        for lid, l_digs in bare_he_entries.get(he_n, [])
                        if l_digs == t_digs
                    }
                    if len(gloss_lids) > 1:
                        gloss_lids = _disambiguate_arabic_tie(raw_ar, he_translit, gloss_lids)
                    if len(gloss_lids) == 1:
                        lid = _pick_best_lid(gloss_lids)
                        return {
                            "status": "CONFIDENT",
                            "best_score": 100.0,
                            "best_LAMAS_id": lid,
                            "best_LAMAS_name": display_name_by_id.get(lid, ""),
                        }

            if best_lids:
                lid = _pick_best_lid(best_lids)
                return {
                    "status": "NEEDS_AI",
                    "best_score": best_sc,
                    "best_LAMAS_id": lid,
                    "best_LAMAS_name": display_name_by_id.get(lid, ""),
                }
            return None

        def _match_latin_raw(raw_lat: str, digs: List[str]) -> dict | None:
            """Match a Latin-transliterated Arabic or Hebrew street name against LAMAS Hebrew."""
            sk = latin_arabic_to_hebrew_skeleton(raw_lat)
            best_sc = 0.0
            best_lids: set[str] = set()
            if sk and len(sk.replace(" ", "")) >= 3:
                for lsk, entries in skel_items:
                    sc = float(fuzz.ratio(sk, lsk))
                    if sc < max(best_sc - 1e-9, 80.0):
                        continue
                    valid_lids = {
                        lid for lid, _lcore, l_digs in entries if l_digs == digs
                    }
                    if not valid_lids:
                        continue
                    if sc > best_sc + 1e-9:
                        best_sc = sc
                        best_lids = valid_lids
                    elif abs(sc - best_sc) <= 1e-9:
                        best_lids |= valid_lids

                # Also compare after folding Latin-indistinguishable ע<->א / ט<->ת / ח<->כ
                # (e.g. "Utman ben afan" -> "עותמאן בן עפאן").
                lsk_q = latin_comparison_skeleton(sk)
                if lsk_q and len(lsk_q.replace(" ", "")) >= 4:
                    for llsk, entries in lat_skel_items:
                        sc = float(fuzz.ratio(lsk_q, llsk))
                        if sc < max(best_sc - 1e-9, LATIN_ARABIC_CONFIDENT_THRESHOLD):
                            continue
                        valid_lids = {lid for lid, l_digs in entries if l_digs == digs}
                        if not valid_lids:
                            continue
                        if sc > best_sc + 1e-9:
                            best_sc = sc
                            best_lids = valid_lids
                        elif abs(sc - best_sc) <= 1e-9:
                            best_lids |= valid_lids

            if not best_lids:
                # Fallback for Latin-transliterated Hebrew street names (no Arabic marker),
                # requiring an exact, unique skeleton match of length >= 4 (plus v->ב).
                lsk_he = latin_to_hebrew_skeleton(raw_lat)
                if lsk_he and len(lsk_he.replace(" ", "")) >= 4:
                    sk_candidates = [lsk_he]
                    if "v" in raw_lat.lower() and "ו" in lsk_he:
                        sk_candidates.append(lsk_he.replace("ו", "ב"))
                    for sk_c in sk_candidates:
                        cand_lids = {
                            lid
                            for lid, _lcore, l_digs in skel_entries.get(sk_c, [])
                            if l_digs == digs
                        } - settlement_ids
                        if len(cand_lids) == 1:
                            lid = next(iter(cand_lids))
                            return {
                                "status": "CONFIDENT",
                                "best_score": 95.0,
                                "best_LAMAS_id": lid,
                                "best_LAMAS_name": display_name_by_id.get(lid, ""),
                            }
                return None
            lid = _pick_best_lid(best_lids)
            is_conf = (
                best_sc >= LATIN_ARABIC_CONFIDENT_THRESHOLD
                and len(best_lids) == 1
            )
            return {
                "status": "CONFIDENT" if is_conf else "NEEDS_AI",
                "best_score": best_sc,
                "best_LAMAS_id": lid,
                "best_LAMAS_name": display_name_by_id.get(lid, ""),
            }

        for osm_name in unresolved_osm:
            raw_name = raw_by_norm.get(osm_name, osm_name)
            orig_name = orig_by_norm.get(osm_name, "")
            osm_core = strip_street_prefix(osm_name)
            osm_digs = _DIGIT_RE.findall(osm_name)

            # 0a. Semicolon-delimited dual OSM names (e.g. "שדרות ויצמן;ויצמן" -> "שד ויצמן").
            if ";" in raw_name:
                semi_lids: set[str] = set()
                for part in raw_name.split(";"):
                    part_norm = normalize_street_name(part)
                    if not part_norm:
                        continue
                    part_core = strip_street_prefix(part_norm)
                    if part_core in exact_core_to_ids:
                        semi_lids |= exact_core_to_ids[part_core]
                if len(semi_lids) == 1:
                    lid = next(iter(semi_lids))
                    street_name_results[osm_name] = {
                        "status": "CONFIDENT",
                        "best_score": 100.0,
                        "best_LAMAS_id": lid,
                        "best_LAMAS_name": display_name_by_id.get(lid, ""),
                    }
                    continue

            # 0b. Exact multi-word reorder ("דוד רמז" <-> "רמז דוד", "יוסף ספיר" <-> "ספיר יוסף")
            #     and honorific + ktiv (יי/וו) exact multi-word reorder ("הרב גד מכלוף" <-> "מכלוף גד").
            if has_hebrew(osm_core):
                o_toks = tuple(sorted(osm_core.split()))
                if len(o_toks) >= 2 and o_toks in sorted_toks_to_ids:
                    cand_ids = sorted_toks_to_ids[o_toks]
                    if len(cand_ids) == 1:
                        lid = next(iter(cand_ids))
                        street_name_results[osm_name] = {
                            "status": "CONFIDENT",
                            "best_score": 100.0,
                            "best_LAMAS_id": lid,
                            "best_LAMAS_name": display_name_by_id.get(lid, ""),
                        }
                        continue
                o_hk = _hon_ktiv_tokens(osm_core)
                if len(o_hk) >= 2 and o_hk in hon_ktiv_toks_to_ids:
                    cand_ids = hon_ktiv_toks_to_ids[o_hk]
                    if len(cand_ids) == 1:
                        lid = next(iter(cand_ids))
                        street_name_results[osm_name] = {
                            "status": "CONFIDENT",
                            "best_score": 100.0,
                            "best_LAMAS_id": lid,
                            "best_LAMAS_name": display_name_by_id.get(lid, ""),
                        }
                        continue
                if (
                    not osm_digs
                    and " " not in osm_core
                    and len(osm_core) >= 3
                    and not NON_STREET_FEATURE_PREFIX_RE.match(raw_name)
                    and not NON_STREET_FEATURE_PREFIX_RE.match(osm_core)
                ):
                    o_single_ktiv = osm_core.replace("יי", "י").replace("וו", "ו")
                    if len(o_single_ktiv) >= 3 and o_single_ktiv in single_ktiv_to_ids:
                        cand_ids = single_ktiv_to_ids[o_single_ktiv]
                        if len(cand_ids) == 1:
                            lid = next(iter(cand_ids))
                            street_name_results[osm_name] = {
                                "status": "CONFIDENT",
                                "best_score": 95.0,
                                "best_LAMAS_id": lid,
                                "best_LAMAS_name": display_name_by_id.get(lid, ""),
                            }
                            continue
                # Single-word leading-ה definite-article rescue (e.g. "חרות" <-> "החרות").
                if (
                    not osm_digs
                    and " " not in osm_core
                    and len(osm_core) >= 4
                    and not NON_STREET_FEATURE_PREFIX_RE.match(raw_name)
                    and not NON_STREET_FEATURE_PREFIX_RE.match(osm_core)
                ):
                    o_stem = (
                        osm_core[1:]
                        if (len(osm_core) >= 5 and osm_core.startswith("ה"))
                        else osm_core
                    )
                    if len(o_stem) >= 4 and o_stem in single_he_article_to_ids:
                        cand_ids = single_he_article_to_ids[o_stem] - settlement_ids
                        if len(cand_ids) == 1:
                            lid = next(iter(cand_ids))
                            street_name_results[osm_name] = {
                                "status": "CONFIDENT",
                                "best_score": max(
                                    95.0, street_name_results[osm_name]["best_score"]
                                ),
                                "best_LAMAS_id": lid,
                                "best_LAMAS_name": display_name_by_id.get(lid, ""),
                            }
                            continue
                # Hebrew botanical spelling doublet rescue (e.g. "איריס" <-> "אירוס").
                if (
                    not osm_digs
                    and not NON_STREET_FEATURE_PREFIX_RE.match(raw_name)
                    and not NON_STREET_FEATURE_PREFIX_RE.match(osm_core)
                    and any(
                        src in osm_core or dst in osm_core
                        for src, dst in _HEBREW_SPELLING_EQUIV
                    )
                ):
                    o_canon = _canonical_hebrew_spelling(osm_core)
                    eq_keys = [o_canon]
                    if " " not in o_canon and len(o_canon) >= 5 and o_canon.startswith("ה"):
                        eq_keys.append(o_canon[1:])
                    eq_matched = False
                    for eq_key in eq_keys:
                        cand_ids = spelling_equiv_to_ids.get(eq_key, set()) - settlement_ids
                        if len(cand_ids) == 1:
                            lid = next(iter(cand_ids))
                            street_name_results[osm_name] = {
                                "status": "CONFIDENT",
                                "best_score": max(
                                    95.0, street_name_results[osm_name]["best_score"]
                                ),
                                "best_LAMAS_id": lid,
                                "best_LAMAS_name": display_name_by_id.get(lid, ""),
                            }
                            eq_matched = True
                            break
                    if eq_matched:
                        continue
                # Title+place rescue (e.g. "שטפנשט" -> unique "הצדיק משטפנשט").
                if (
                    not osm_digs
                    and " " not in osm_core
                    and len(osm_core) >= 4
                    and not NON_STREET_FEATURE_PREFIX_RE.match(raw_name)
                    and not NON_STREET_FEATURE_PREFIX_RE.match(osm_core)
                ):
                    cand_ids = honorific_place_to_ids.get(osm_core, set()) - settlement_ids
                    if len(cand_ids) == 1:
                        lid = next(iter(cand_ids))
                        street_name_results[osm_name] = {
                            "status": "CONFIDENT",
                            "best_score": max(
                                95.0, street_name_results[osm_name]["best_score"]
                            ),
                            "best_LAMAS_id": lid,
                            "best_LAMAS_name": display_name_by_id.get(lid, ""),
                        }
                        continue
                # Definite region/mountain prefix rescue (e.g. "הר השומרון" -> unique "השומרון").
                if (
                    not osm_digs
                    and osm_core.startswith("הר ")
                    and not NON_STREET_FEATURE_PREFIX_RE.match(raw_name)
                    and not NON_STREET_FEATURE_PREFIX_RE.match(osm_core)
                ):
                    har_target = osm_core[3:].strip()
                    if (
                        " " not in har_target
                        and len(har_target) >= 5
                        and har_target.startswith("ה")
                        and osm_core not in exact_core_to_ids
                    ):
                        cand_ids = definite_har_to_ids.get(har_target, set()) - settlement_ids
                        if len(cand_ids) == 1:
                            lid = next(iter(cand_ids))
                            street_name_results[osm_name] = {
                                "status": "CONFIDENT",
                                "best_score": max(
                                    95.0, street_name_results[osm_name]["best_score"]
                                ),
                                "best_LAMAS_id": lid,
                                "best_LAMAS_name": display_name_by_id.get(lid, ""),
                            }
                            continue
                # "נוף <X>" -> unique bare "<X>" when no "נוף <X>" exists in LAMAS
                # (e.g. בני יהודה "נוף גולן" -> "גולן", "נוף תבור" -> "תבור").
                if (
                    not osm_digs
                    and osm_core.startswith("נוף ")
                    and osm_core not in exact_core_to_ids
                    and not NON_STREET_FEATURE_PREFIX_RE.match(raw_name)
                    and not NON_STREET_FEATURE_PREFIX_RE.match(osm_core)
                ):
                    nof_target = osm_core[4:].strip()
                    if " " not in nof_target and len(nof_target) >= 3:
                        cand_ids = exact_core_to_ids.get(nof_target, set()) - settlement_ids
                        if len(cand_ids) == 1:
                            lid = next(iter(cand_ids))
                            street_name_results[osm_name] = {
                                "status": "CONFIDENT",
                                "best_score": max(
                                    95.0, street_name_results[osm_name]["best_score"]
                                ),
                                "best_LAMAS_id": lid,
                                "best_LAMAS_name": display_name_by_id.get(lid, ""),
                            }
                            continue

            # 0c. Person-name initials expanded against official names and LAMAS
            #     synonyms ("ש.ז. לוין" -> "לוין שמעון זאב" / synonym "לוין שמעון"
            #     for "ש. לוין").  The surname must be spelled out in full, the
            #     initials must match the remaining given names one-to-one and
            #     in order, and exactly one LAMAS id may qualify city-wide.
            if not osm_digs and has_hebrew(osm_core):
                o_feat = NON_STREET_FEATURE_PREFIX_RE.match(osm_name)
                o_feat_word = _FEATURE_WORD_CANON.get(o_feat.group(1)) if o_feat else None
                init_lids: set[str] = set()
                parsed_splits: List[tuple[tuple[str, ...], tuple[str, ...]]] = []
                for raw_label in raws_by_norm.get(osm_name, [raw_name]):
                    split = split_person_initials(raw_label)
                    if not split:
                        continue
                    parsed_splits.append(split)
                    initials, full_toks = split
                    for lid, l_person, l_feat_word in initials_index.get(
                        _single_ktiv(full_toks[0]), []
                    ):
                        if l_feat_word == o_feat_word and initials_expand_to(
                            initials, full_toks, l_person
                        ):
                            init_lids.add(lid)
                init_lids -= settlement_ids
                if not init_lids and parsed_splits:
                    bare_lids: set[str] = set()
                    for _initials, full_toks in parsed_splits:
                        folded_full = tuple(_single_ktiv(t) for t in full_toks)
                        for lid in bare_official_person_index.get(
                            (folded_full, o_feat_word), set()
                        ):
                            has_conflicting_alias = any(
                                len(a_toks) > len(folded_full)
                                and all(tok in a_toks for tok in folded_full)
                                for a_toks in person_aliases_by_id.get(lid, [])
                            )
                            if not has_conflicting_alias:
                                bare_lids.add(lid)
                    bare_lids -= settlement_ids
                    if bare_lids:
                        init_lids = bare_lids
                    else:
                        combo_lids: set[str] = set()
                        for initials, full_toks in parsed_splits:
                            folded_full = tuple(_single_ktiv(t) for t in full_toks)
                            init_tok = (_single_ktiv("".join(initials)),)
                            if o_feat_word is not None:
                                init_tok = (o_feat_word, *init_tok)
                            for lid, aliases in person_aliases_by_id.items():
                                if lid in settlement_ids or _is_neighborhood_id(lid):
                                    continue
                                if init_tok in aliases and folded_full in aliases:
                                    has_conflicting_alias = any(
                                        len(a_toks) > len(folded_full)
                                        and all(tok in a_toks for tok in folded_full)
                                        for a_toks in aliases
                                    )
                                    if not has_conflicting_alias:
                                        combo_lids.add(lid)
                        init_lids = combo_lids
                if len(init_lids) == 1:
                    lid = next(iter(init_lids))
                    street_name_results[osm_name] = {
                        "status": "CONFIDENT",
                        "best_score": max(
                            95.0, street_name_results[osm_name]["best_score"]
                        ),
                        "best_LAMAS_id": lid,
                        "best_LAMAS_name": display_name_by_id.get(lid, ""),
                    }
                    continue

                # 0d. Spelled-out person name -> unique bare official surname
                #     (issue #54: "חיים הרשקוביץ" -> LAMAS "הרשקוביץ" 28:180).
                #     The surname must belong to exactly one street LAMAS id in
                #     the entire settlement (not just among single-word streets),
                #     that id must carry the bare official surname and at least
                #     one genuinely multi-word person-name alias, and no rival
                #     street may hold a bare alias matching a given name.
                if not init_lids and not parsed_splits and o_feat_word is None:
                    raw_labels = raws_by_norm.get(osm_name, [raw_name])
                    has_compound_punct = any(
                        ch in str(lbl) for lbl in raw_labels for ch in "/()[];"
                    )
                    spelled = (
                        None
                        if has_compound_punct
                        else split_spelled_person_name(osm_core, raw_name=raw_name)
                    )
                    if spelled is not None:
                        given_tokens, surname = spelled
                        surname_holders = {
                            lid
                            for lid in person_token_to_ids.get(surname, set())
                            if lid not in settlement_ids
                            and not _is_spelled_neighborhood_id(lid)
                        }
                        if len(surname_holders) == 1:
                            lid = next(iter(surname_holders))
                            is_bare_official = lid in bare_official_person_index.get(
                                ((surname,), None), set()
                            )
                            has_rival_given = any(
                                other_lid not in settlement_ids
                                and not _is_spelled_neighborhood_id(other_lid)
                                for gt in given_tokens
                                for other_lid in bare_person_alias_to_ids.get(gt, set())
                                if other_lid != lid
                            )
                            aliases = person_aliases_by_id.get(lid, [])
                            has_person_alias = any(
                                surname in alias
                                and any(
                                    t != surname
                                    and len(t) >= 2
                                    and not _is_non_person_token(t)
                                    for t in alias
                                )
                                for alias in aliases
                            )
                            if (
                                is_bare_official
                                and not has_rival_given
                                and has_person_alias
                            ):
                                street_name_results[osm_name] = {
                                    "status": "CONFIDENT",
                                    "best_score": max(
                                        95.0,
                                        street_name_results[osm_name]["best_score"],
                                    ),
                                    "best_LAMAS_id": lid,
                                    "best_LAMAS_name": display_name_by_id.get(lid, ""),
                                }
                                continue
                    # Known Hebrew given name(s) + unique bare official surname
                    # (including 2-3 letter famous surnames such as "דוד רמז" -> "רמז",
                    # "משה הס" -> "הס"), plus reversed 2-token order ("מזא\"ה יעקב" -> "מזא\"ה"),
                    # without requiring a pre-existing alias.
                    if not has_compound_punct:
                        p_toks = [
                            tok
                            for tok in osm_core.split()
                            if not _HONORIFIC_RE.fullmatch(tok)
                        ]
                        person_candidates: List[tuple[tuple[str, ...], str, int]] = []
                        if (
                            2 <= len(p_toks) <= 3
                            and not any(_is_non_person_token(t) for t in p_toks)
                            and p_toks[-2] not in _PATRONYMIC_PREFIXES
                        ):
                            person_candidates.append(
                                (tuple(_single_ktiv(t) for t in p_toks[:-1]), _single_ktiv(p_toks[-1]), 2)
                            )
                        if (
                            len(p_toks) == 2
                            and not any(_is_non_person_token(t) for t in p_toks)
                            and p_toks[0] not in _PATRONYMIC_PREFIXES
                        ):
                            person_candidates.append(
                                ((_single_ktiv(p_toks[1]),), _single_ktiv(p_toks[0]), 3)
                            )
                        person_matched = False
                        for p_given, p_sur, min_sur_len in person_candidates:
                            if (
                                len(p_sur) >= min_sur_len
                                and p_sur not in _SPELLED_SURNAME_GIVEN_NAMES
                                and not (len(p_sur) >= 4 and p_sur.startswith("ה"))
                                and all(t in _SPELLED_SURNAME_GIVEN_NAMES for t in p_given)
                            ):
                                sur_holders = {
                                    lid
                                    for lid in person_token_to_ids.get(p_sur, set())
                                    if lid not in settlement_ids
                                    and not _is_spelled_neighborhood_id(lid)
                                }
                                if len(sur_holders) == 1:
                                    lid = next(iter(sur_holders))
                                    is_bare_off = lid in bare_official_person_index.get(
                                        ((p_sur,), None), set()
                                    )
                                    has_rival_g = any(
                                        other_lid not in settlement_ids
                                        and not _is_spelled_neighborhood_id(other_lid)
                                        for gt in p_given
                                        for other_lid in bare_official_person_index.get(
                                            ((gt,), None), set()
                                        )
                                        if other_lid != lid
                                    )
                                    if is_bare_off and (len(p_sur) >= 4 or not has_rival_g):
                                        street_name_results[osm_name] = {
                                            "status": "CONFIDENT",
                                            "best_score": max(
                                                95.0,
                                                street_name_results[osm_name]["best_score"],
                                            ),
                                            "best_LAMAS_id": lid,
                                            "best_LAMAS_name": display_name_by_id.get(lid, ""),
                                        }
                                        person_matched = True
                                        break
                        if person_matched:
                            continue

            # 0e. Merged-municipality constituent suffix and "<street> <num> <constituent>"
            #     rescue (e.g. "כליל החורש 23 גבעת עדה" -> "כליל החורש",
            #     or "הגפן" -> "הגפן צורן" when unique across the merged city).
            if (
                has_hebrew(osm_core)
                and constituent_suffixes
                and not NON_STREET_FEATURE_PREFIX_RE.match(raw_name)
                and not NON_STREET_FEATURE_PREFIX_RE.match(osm_core)
            ):
                dir_a_matched = False
                for suffix in constituent_suffixes:
                    if not osm_core.endswith(" " + suffix):
                        continue
                    stripped = osm_core[: -(len(suffix) + 1)].strip()
                    if stripped and not _DIGIT_RE.search(stripped) and len(stripped) >= 3:
                        cand_ids = constituent_base_to_ids.get(stripped, set()) - settlement_ids
                        if len(cand_ids) == 1:
                            lid = next(iter(cand_ids))
                            street_name_results[osm_name] = {
                                "status": "CONFIDENT",
                                "best_score": max(
                                    95.0, street_name_results[osm_name]["best_score"]
                                ),
                                "best_LAMAS_id": lid,
                                "best_LAMAS_name": display_name_by_id.get(lid, ""),
                            }
                            dir_a_matched = True
                            break
                    else:
                        m_addr = re.match(r"^(.+?)\s+\d{1,3}$", stripped)
                        if m_addr:
                            base = m_addr.group(1).strip()
                            if (
                                len(base) >= 3
                                and not _DIGIT_RE.search(base)
                                and not NON_STREET_FEATURE_PREFIX_RE.match(base)
                            ):
                                cand_ids = constituent_base_to_ids.get(base, set()) - settlement_ids
                                if len(cand_ids) == 1:
                                    lid = next(iter(cand_ids))
                                    street_name_results[osm_name] = {
                                        "status": "CONFIDENT",
                                        "best_score": max(
                                            95.0, street_name_results[osm_name]["best_score"]
                                        ),
                                        "best_LAMAS_id": lid,
                                        "best_LAMAS_name": display_name_by_id.get(lid, ""),
                                    }
                                    dir_a_matched = True
                                    break
                if dir_a_matched:
                    continue
                if is_merged_city and not osm_digs and len(osm_core) >= 3:
                    cand_ids = constituent_base_to_ids.get(osm_core, set()) - settlement_ids
                    if len(cand_ids) == 1:
                        lid = next(iter(cand_ids))
                        street_name_results[osm_name] = {
                            "status": "CONFIDENT",
                            "best_score": max(
                                95.0, street_name_results[osm_name]["best_score"]
                            ),
                            "best_LAMAS_id": lid,
                            "best_LAMAS_name": display_name_by_id.get(lid, ""),
                        }
                        continue

            # 1. Unique embedded 3-4 digit street number (e.g. "المدينة القديمة - 6171" -> "רח 6171").
            embedded_num = extract_embedded_street_number(raw_name)
            if embedded_num and embedded_num in num_to_ids:
                cand_ids = num_to_ids[embedded_num]
                if len(cand_ids) == 1:
                    lid = next(iter(cand_ids))
                    street_name_results[osm_name] = {
                        "status": "CONFIDENT",
                        "best_score": 100.0,
                        "best_LAMAS_id": lid,
                        "best_LAMAS_name": display_name_by_id.get(lid, embedded_num),
                    }
                    continue

            # 2. Arabic-script OSM -> LAMAS Hebrew via Semitic consonantal / phonetic skeleton.
            if has_arabic(raw_name):
                ar_res = _match_arabic_raw(raw_name)
                if ar_res and (
                    ar_res["status"] == "CONFIDENT"
                    or ar_res["best_score"] > street_name_results[osm_name]["best_score"]
                ):
                    street_name_results[osm_name] = ar_res
                continue

            # 3. Latin-transliterated Arabic OSM -> LAMAS Hebrew.
            if is_latin_only(raw_name):
                lat_res = _match_latin_raw(raw_name, osm_digs)
                if lat_res and (
                    lat_res["status"] == "CONFIDENT"
                    or lat_res["best_score"] > street_name_results[osm_name]["best_score"]
                ):
                    street_name_results[osm_name] = lat_res
                continue

            # 4. Hebrew-script OSM rescue pass:
            #    4a/4b: Arabic definite-article normalization
            #    4c: fallback to Arabic/Latin osm_name_original (e.g. name:he="כביש אלבלסם",
            #        original="شارع البلسم" -> LAMAS "אלבלסם")
            #    4d: Arab-city Hebrew phonetic equivalence (אלבטיכה -> אלבטיח'ה, אלביירה -> אלביארה)
            #    4e: Arab-city bilingual street-noun glossary (הנמל -> אלמינא, האלמוגים -> אלמורג'אן)
            if has_hebrew(osm_core):
                osm_has_ar_art = has_arabic_article_in_hebrew(
                    osm_core, allow_attached_al=is_arab_city
                )
                matched_lids: set[str] = set()
                # 4a. Spaced Arabic article normalization (works in every city, incl. mixed cities).
                af_s = hebrew_arabic_article_form(osm_core, strip_attached_al=False)
                if af_s and len(af_s.replace(" ", "")) >= 3 and af_s in art_strict:
                    lit_osm = re.sub(r"(?:^|\s)(?:אל|א)(?=\s)", " ", osm_core).strip()
                    lit_osm = re.sub(r"\s+", " ", lit_osm)
                    for lid, l_has_ar, l_digs, lit_lcore in art_strict[af_s]:
                        if l_digs != osm_digs or not (osm_has_ar_art or l_has_ar):
                            continue
                        # In mixed/Jewish cities, if OSM has no Arabic article (e.g. "דרך תקוה"),
                        # require literal match after article removal so it won't fold into "אלתקווא".
                        if not is_arab_city and not osm_has_ar_art and lit_osm != lit_lcore:
                            continue
                        matched_lids.add(lid)
                # 4b. Attached אל / Hebrew ה<->אל article normalization in Arab-style cities.
                if not matched_lids and is_arab_city:
                    af_a = hebrew_arabic_article_form(
                        osm_core, strip_attached_al=True, strip_he_prefix=True
                    )
                    if af_a and len(af_a.replace(" ", "")) >= 3 and af_a in art_attached:
                        matched_lids.update(
                            lid for lid, l_has_ar, l_digs in art_attached[af_a]
                            if l_digs == osm_digs and (osm_has_ar_art or l_has_ar)
                        )
                # 4b2. In mixed cities (e.g. East Jerusalem), when OSM carries an explicit
                #      spaced Arabic article ("א-נור סמטה 4", "סבאח אל-מג'ד סמטה 1",
                #      "אל-מדינה אל-מנורה סמטה 8"), allow exact Semitic skeleton matching
                #      against LAMAS (unifying attached אל, צ<->ס, and short vowels).
                if not matched_lids and not is_arab_city and has_arabic_article_in_hebrew(
                    osm_core, allow_attached_al=False
                ):
                    sk_he = arabic_hebrew_skeleton(osm_core)
                    if (
                        sk_he
                        and " " in sk_he
                        and len(sk_he.replace(" ", "")) >= 4
                        and sk_he in skel_entries
                    ):
                        matched_lids.update(
                            lid
                            for lid, lcore, l_digs in skel_entries[sk_he]
                            if l_digs == osm_digs
                            and arabic_long_vowels_compatible(osm_core, lcore)
                        )
                if len(matched_lids) == 1:
                    lid = next(iter(matched_lids))
                    street_name_results[osm_name] = {
                        "status": "CONFIDENT",
                        "best_score": 100.0,
                        "best_LAMAS_id": lid,
                        "best_LAMAS_name": display_name_by_id.get(lid, ""),
                    }
                    continue

                # 4c. Original Arabic/Latin/Hebrew OSM `name` fallback when `name:he` did not match
                # (e.g. name="אלכסנדר איג" matches LAMAS directly even if name:he="אלכסנדר הייג").
                if orig_name and orig_name != raw_name:
                    if has_arabic(orig_name):
                        orig_res = _match_arabic_raw(orig_name)
                        if orig_res and orig_res["status"] == "CONFIDENT":
                            street_name_results[osm_name] = orig_res
                            continue
                    elif is_latin_only(orig_name):
                        orig_lat = _match_latin_raw(orig_name, _DIGIT_RE.findall(orig_name))
                        if orig_lat and orig_lat["status"] == "CONFIDENT":
                            street_name_results[osm_name] = orig_lat
                            continue
                    elif has_hebrew(orig_name) and (
                        not NON_STREET_FEATURE_PREFIX_RE.match(raw_name)
                        or NON_STREET_FEATURE_PREFIX_RE.match(orig_name)
                    ):
                        orig_norm = normalize_street_name(orig_name)
                        if orig_norm:
                            orig_core = strip_street_prefix(orig_norm)
                            orig_res = _score_hebrew_batch([orig_norm], [orig_core])[0]
                            if (
                                orig_res["status"] == "CONFIDENT"
                                and orig_res["best_LAMAS_id"] not in settlement_ids
                                and (not osm_digs or _DIGIT_RE.findall(orig_norm) == osm_digs)
                            ):
                                street_name_results[osm_name] = orig_res
                                continue

                # 4d & 4e: Arab-style cities only (never touch highways like כביש החוף).
                if is_arab_city and not re.match(r"^\s*כביש\b", raw_name):
                    # 4d. Exact Arabic-transliterated Hebrew phonetic match (requires Arabic article).
                    ph_he = arabic_phonetic_skeleton(osm_core)
                    if ph_he and len(ph_he.replace(" ", "")) >= 3 and ph_he in phon_entries:
                        ph_lids = {
                            lid
                            for lid, _lcore, l_digs, l_has_ar in phon_entries[ph_he]
                            if l_digs == osm_digs and (osm_has_ar_art or l_has_ar)
                        }
                        if len(ph_lids) == 1:
                            lid = next(iter(ph_lids))
                            street_name_results[osm_name] = {
                                "status": "CONFIDENT",
                                "best_score": 100.0,
                                "best_LAMAS_id": lid,
                                "best_LAMAS_name": display_name_by_id.get(lid, ""),
                            }
                            continue

                    # 4e. Bilingual Hebrew-translation -> Arabic-transliteration street noun.
                    ar_targets = hebrew_noun_to_arabic_skeletons(osm_core)
                    if ar_targets and not osm_digs:
                        gloss_lids = {
                            lid
                            for target_ph in ar_targets
                            for lid, _lcore, l_digs, _ in phon_entries.get(target_ph, [])
                            if l_digs == osm_digs
                        }
                        if len(gloss_lids) == 1:
                            lid = next(iter(gloss_lids))
                            street_name_results[osm_name] = {
                                "status": "CONFIDENT",
                                "best_score": 100.0,
                                "best_LAMAS_id": lid,
                                "best_LAMAS_name": display_name_by_id.get(lid, ""),
                            }

    results = []
    for osm_id, osm_name in zip(osm_gdf["osm_id"], osm_gdf["normalized_name"]):
        if pd.isna(osm_name) or osm_name not in street_name_results:
            results.append(
                {
                    "osm_id": osm_id,
                    "status": "MISSING",
                    "best_score": 0.0,
                    "best_LAMAS_id": None,
                    "best_LAMAS_name": None,
                }
            )
        else:
            result = street_name_results[osm_name].copy()
            result["osm_id"] = osm_id
            results.append(result)

    candidates_df = pd.DataFrame(results)
    status_counts = candidates_df["status"].value_counts()
    name_statuses = [entry["status"] for entry in street_name_results.values()]
    logger.info(
        "Fuzzy matching complete: CONFIDENT=%s, NEEDS_AI=%s, MISSING=%s segments "
        "(unique street names: CONFIDENT=%d, NEEDS_AI=%d)",
        status_counts.get("CONFIDENT", 0),
        status_counts.get("NEEDS_AI", 0),
        status_counts.get("MISSING", 0),
        name_statuses.count("CONFIDENT"),
        name_statuses.count("NEEDS_AI"),
    )
    return candidates_df

#!/usr/bin/env python3
"""Export one lean consolidated OSM ↔ LAMAS CSV and publish GitHub Releases.

Reads all per-settlement ``diagnostic_report_*.csv`` files from ``data/``,
enriches records with authoritative official street names and settlement codes
from LAMAS (``data/LAMAS_data.pkl`` or ``cache/lamas_data.csv``), and includes
unmatched official LAMAS streets (including settlements in ``no_results.json``
that have official LAMAS streets without named OSM streets).

Outputs written to ``dist/`` (gitignored):

- ``osm_lamas_streets.csv``   Single lean consolidated segment-level table
                              covering all matched and unmatched results plus
                              concise diagnostic details (UTF-8 with BOM)
- ``release_manifest.json``   Counts, provenance, schema, and SHA-256 checksum
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import math
import pickle
import re
import shutil
import subprocess
import tempfile
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Optional, Sequence

from settlement_names import canonical_key, settlement_identity_key

ROOT = Path(__file__).resolve().parent
DEFAULT_DATA_DIR = ROOT / "data"
DEFAULT_OUT_DIR = ROOT / "dist"
DEFAULT_LAMAS_PKL = DEFAULT_DATA_DIR / "LAMAS_data.pkl"
DEFAULT_LAMAS_CSV = ROOT / "cache" / "lamas_data.csv"
DEFAULT_NO_RESULTS_JSON = ROOT / "no_results.json"
DEFAULT_REPO = "baobabprince/streets_name_id"

CONSOLIDATED_CSV_NAME = "osm_lamas_streets.csv"
MATCHED_CSV_NAME = CONSOLIDATED_CSV_NAME
MANIFEST_NAME = "release_manifest.json"
LEGACY_EXPORT_FILES = (
    "osm_lamas_streets.csv.gz",
    "osm_lamas_streets_by_street.csv",
    "lamas_unmatched_streets.csv",
    "osm_lamas_streets_all.csv.gz",
)

CONSOLIDATED_FIELDNAMES = [
    "lamas_city_name",
    "lamas_city_code",
    "osm_id",
    "osm_name",
    "osm_name_original",
    "lamas_street_name",
    "lamas_street_id",
    "lamas_key",
    "match_status",
    "match_score",
    "ai_confidence",
    "detail",
]
SEGMENT_FIELDNAMES = CONSOLIDATED_FIELDNAMES

_OSM_ID_RE = re.compile(r"^([wrn])?(\d+)$", re.IGNORECASE)
_OSM_KIND_MAP = {"w": "way", "r": "relation", "n": "node"}
_MISSING_TEXT = {"", "none", "nan", "<na>", "nat"}
_APPROVED_STATUSES = {"APPROVED_FUZZY", "APPROVED_AI"}
_UNMATCHED_PRIORITY = {
    "BORDER_SPILLOVER": 2,
    "UNMATCHED": 1,
    "NO_LAMAS_STREETS": 0,
}
_STATUS_SORT_ORDER = {
    "APPROVED_FUZZY": 0,
    "APPROVED_AI": 1,
    "UNMATCHED": 2,
    "BORDER_SPILLOVER": 3,
    "NO_LAMAS_STREETS": 4,
    "UNMATCHED_LAMAS": 5,
}


@dataclass
class LamasLookups:
    """Authoritative LAMAS official street names and settlement code lookups."""

    official_name_by_key: dict[str, str] = field(default_factory=dict)
    official_name_by_city_id: dict[tuple[str, str], str] = field(default_factory=dict)
    city_code_by_city: dict[str, str] = field(default_factory=dict)
    city_code_by_identity_key: dict[str, str] = field(default_factory=dict)
    city_code_by_canonical_key: dict[str, str] = field(default_factory=dict)
    official_streets: list[dict[str, str]] = field(default_factory=list)


def _clean(value: Any) -> str:
    """Return single-line stripped text, normalizing null-like markers to empty string."""
    if value is None:
        return ""
    if isinstance(value, float) and math.isnan(value):
        return ""
    text = re.sub(r"[\r\n]+", " ", str(value)).strip()
    if text.lower() in _MISSING_TEXT:
        return ""
    return text


def _clean_id(value: Any) -> str:
    """Clean an identifier value, stripping a trailing '.0' from numeric strings."""
    text = _clean(value)
    if text.endswith(".0") and text[:-2].isdigit():
        return text[:-2]
    return text


def _is_truthy(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    return _clean(value).lower() in {"true", "1", "yes"}


def _format_float(value: Any, decimals: int) -> str:
    text = _clean(value)
    if not text:
        return ""
    try:
        number = float(text)
    except (TypeError, ValueError):
        return ""
    if math.isnan(number) or math.isinf(number):
        return ""
    return f"{number:.{decimals}f}"


def _parse_float(value: Any) -> Optional[float]:
    text = _clean(value)
    if not text:
        return None
    try:
        number = float(text)
    except (TypeError, ValueError):
        return None
    if math.isnan(number) or math.isinf(number):
        return None
    return number


def parse_osm_id(raw: Any) -> tuple[str, str]:
    """Normalize an OSM element ID and classify its element type.

    Matches the convention in ``assets/report-tools.js``: bare numeric IDs
    default to ``way`` (``w<id>``), while synthetic ``u-v-key`` graph edge IDs
    from Overpass fallbacks are tagged as ``osmnx_edge``.
    """
    text = _clean(raw)
    if not text:
        return "", "osmnx_edge"
    match = _OSM_ID_RE.match(text)
    if match:
        prefix = (match.group(1) or "w").lower()
        digits = match.group(2)
        return f"{prefix}{digits}", _OSM_KIND_MAP[prefix]
    return text, "osmnx_edge"


def _empty_consolidated_row(**overrides: str) -> dict[str, str]:
    row = {field: "" for field in CONSOLIDATED_FIELDNAMES}
    row.update(overrides)
    return row


def _ingest_lamas_records(records: Iterable[Mapping[str, Any]]) -> LamasLookups:
    lookups = LamasLookups()
    fallback_by_key: dict[str, str] = {}
    fallback_by_city_id: dict[tuple[str, str], str] = {}
    official_streets_by_key: dict[str, dict[str, str]] = {}
    fallback_streets_by_key: dict[str, dict[str, str]] = {}
    pseudo_keys: set[str] = set()

    for row in records:
        city = _clean(row.get("city") or row.get("city_name"))
        city_code = _clean_id(row.get("city_code"))
        street_id = _clean_id(row.get("LAMAS_id") or row.get("official_code"))
        street_name = _clean(row.get("LAMAS_name") or row.get("street_name"))
        lamas_key = _clean(row.get("LAMAS_key"))
        if not lamas_key and city_code and street_id:
            lamas_key = f"{city_code}:{street_id}"

        id_key = settlement_identity_key(city) if city else ""
        canon_key = canonical_key(city) if city else ""
        if city and city_code:
            lookups.city_code_by_city.setdefault(city, city_code)
            if id_key:
                lookups.city_code_by_identity_key.setdefault(id_key, city_code)
            if canon_key:
                lookups.city_code_by_canonical_key.setdefault(canon_key, city_code)

        if not street_name:
            continue

        status_text = _clean(row.get("street_name_status")).lower()
        is_official = (
            _is_truthy(row.get("is_official"))
            if "is_official" in row and _clean(row.get("is_official")) != ""
            else status_text == "official"
        )
        if lamas_key:
            if is_official:
                lookups.official_name_by_key.setdefault(lamas_key, street_name)
            else:
                fallback_by_key.setdefault(lamas_key, street_name)
        if city_code and street_id:
            pair = (city_code, street_id)
            if is_official:
                lookups.official_name_by_city_id.setdefault(pair, street_name)
            else:
                fallback_by_city_id.setdefault(pair, street_name)

        if city and street_id:
            street_key = lamas_key or (
                f"{city_code}:{street_id}" if city_code else f"{id_key}:{street_id}"
            )
            if canon_key and canonical_key(street_name) == canon_key:
                pseudo_keys.add(street_key)
            rec = {
                "lamas_city_name": city,
                "lamas_city_code": city_code,
                "lamas_street_name": street_name,
                "lamas_street_id": street_id,
                "lamas_key": lamas_key,
            }
            if is_official:
                official_streets_by_key.setdefault(street_key, rec)
            else:
                fallback_streets_by_key.setdefault(street_key, rec)

    for key, name in fallback_by_key.items():
        lookups.official_name_by_key.setdefault(key, name)
    for pair, name in fallback_by_city_id.items():
        lookups.official_name_by_city_id.setdefault(pair, name)

    street_recs: list[dict[str, str]] = []
    for sk in dict.fromkeys([*official_streets_by_key, *fallback_streets_by_key]):
        if sk in pseudo_keys:
            continue
        rec = dict(official_streets_by_key.get(sk) or fallback_streets_by_key[sk])
        if not rec["lamas_city_code"]:
            rec["lamas_city_code"] = _resolve_city_code(rec["lamas_city_name"], lookups)
        if not rec["lamas_key"] and rec["lamas_city_code"]:
            rec["lamas_key"] = f"{rec['lamas_city_code']}:{rec['lamas_street_id']}"
        street_recs.append(rec)
    street_recs.sort(
        key=lambda r: (
            r["lamas_city_name"],
            r["lamas_street_name"],
            r["lamas_street_id"],
        )
    )
    lookups.official_streets = street_recs
    return lookups


def load_lamas_lookups(
    lamas_pkl: Optional[Path | str] = DEFAULT_LAMAS_PKL,
    lamas_csv: Optional[Path | str] = DEFAULT_LAMAS_CSV,
) -> LamasLookups:
    """Load official street names and city codes from cached LAMAS sources."""
    pkl_path = Path(lamas_pkl) if lamas_pkl else None
    if pkl_path and pkl_path.exists():
        try:
            df = pickle.loads(pkl_path.read_bytes())
            if hasattr(df, "columns") and hasattr(df, "itertuples"):
                cols = list(df.columns)
                records = (
                    dict(zip(cols, vals))
                    for vals in df.itertuples(index=False, name=None)
                )
                return _ingest_lamas_records(records)
        except Exception:
            # Fall back to CSV if pandas is absent or pickle cannot be read.
            pass

    csv_path = Path(lamas_csv) if lamas_csv else None
    if csv_path and csv_path.exists():
        with csv_path.open("r", encoding="utf-8-sig", newline="") as handle:
            return _ingest_lamas_records(csv.DictReader(handle))

    return LamasLookups()


def _resolve_city_code(city_name: str, lookups: LamasLookups) -> str:
    if not city_name:
        return ""
    if city_name in lookups.city_code_by_city:
        return lookups.city_code_by_city[city_name]
    id_key = settlement_identity_key(city_name)
    if id_key and id_key in lookups.city_code_by_identity_key:
        return lookups.city_code_by_identity_key[id_key]
    canon_key = canonical_key(city_name)
    if canon_key and canon_key in lookups.city_code_by_canonical_key:
        return lookups.city_code_by_canonical_key[canon_key]
    return ""


def _resolve_official_street_name(
    city_code: str,
    street_id: str,
    lookups: LamasLookups,
    lamas_key: str = "",
) -> str:
    if not street_id:
        return ""
    key = lamas_key or (f"{city_code}:{street_id}" if city_code else "")
    if key and key in lookups.official_name_by_key:
        return lookups.official_name_by_key[key]
    if city_code and (city_code, street_id) in lookups.official_name_by_city_id:
        return lookups.official_name_by_city_id[(city_code, street_id)]
    return ""


def _build_spillover_detail(raw: Mapping[str, Any]) -> str:
    spill_city = _clean(raw.get("spillover_city"))
    spill_id = _clean_id(raw.get("spillover_LAMAS_id"))
    spill_name = _clean(raw.get("spillover_LAMAS_name"))
    spill_pct = _format_float(raw.get("spillover_in_city_pct"), 1)

    street_bits = [
        bit for bit in (spill_name, f"[{spill_id}]" if spill_id else "") if bit
    ]
    street_str = " ".join(street_bits)
    pct_str = f"({spill_pct}%)" if spill_pct else ""
    right = " ".join(bit for bit in (street_str, pct_str) if bit)

    if spill_city and right:
        return f"גלישה מיישוב {spill_city}: {right}"
    if spill_city:
        return f"גלישה מיישוב {spill_city}"
    if right:
        return f"גלישת גבול מוניציפלי: {right}"
    return "גלישת גבול מוניציפלי"


def _build_unmatched_detail(
    raw: Mapping[str, Any],
    city_code: str,
    lookups: LamasLookups,
) -> str:
    parts: list[str] = []
    cand_name = _clean(raw.get("best_LAMAS_name"))
    cand_id = _clean_id(raw.get("best_LAMAS_id"))
    if cand_name or cand_id:
        cand_bits = [
            bit for bit in (cand_name, f"[{cand_id}]" if cand_id else "") if bit
        ]
        parts.append(f"מועמד קרוב: {' '.join(cand_bits)}")

    ai_sugg_id = _clean_id(raw.get("ai_suggested_LAMAS_id"))
    if ai_sugg_id:
        ai_name = _resolve_official_street_name(city_code, ai_sugg_id, lookups)
        ai_bits = [bit for bit in (ai_name, f"[{ai_sugg_id}]") if bit]
        parts.append(f"הצעת AI שנדחתה: {' '.join(ai_bits)}")

    ai_reasoning = _clean(raw.get("ai_reasoning"))
    if ai_reasoning:
        parts.append(ai_reasoning)
    return "; ".join(parts)


def _normalize_segment_row(
    raw: Mapping[str, Any],
    fallback_city: str,
    lookups: LamasLookups,
) -> dict[str, str]:
    osm_id, _ = parse_osm_id(raw.get("osm_id"))
    osm_name = _clean(raw.get("osm_name")) or _clean(raw.get("name:he"))
    raw_orig = _clean(raw.get("osm_name_original"))
    osm_name_original = raw_orig if (raw_orig and raw_orig != osm_name) else ""

    lamas_city_name = _clean(raw.get("city")) or fallback_city
    lamas_street_id = _clean_id(raw.get("final_LAMAS_id"))
    lamas_city_code = _clean_id(raw.get("final_city_code")) or _resolve_city_code(
        lamas_city_name, lookups
    )
    best_cand_name = _clean(raw.get("best_LAMAS_name"))

    if lamas_street_id:
        lamas_key = _clean(raw.get("final_LAMAS_key"))
        if not lamas_key and lamas_city_code:
            lamas_key = f"{lamas_city_code}:{lamas_street_id}"

        lamas_street_name = (
            _resolve_official_street_name(
                lamas_city_code, lamas_street_id, lookups, lamas_key
            )
            or best_cand_name
        )

        raw_mapping_status = _clean(raw.get("mapping_status"))
        if raw_mapping_status in _APPROVED_STATUSES:
            match_status = raw_mapping_status
        elif _clean_id(raw.get("ai_suggested_LAMAS_id")) == lamas_street_id:
            match_status = "APPROVED_AI"
        else:
            match_status = "APPROVED_FUZZY"

        match_score = _format_float(raw.get("best_score"), 1)
        if match_status == "APPROVED_AI":
            ai_confidence = _format_float(raw.get("ai_confidence"), 3)
            detail = _clean(raw.get("ai_reasoning")) or _clean(raw.get("ai_method"))
        else:
            ai_confidence = ""
            detail = (
                f"כינוי למ״ס: {best_cand_name}"
                if best_cand_name and best_cand_name != lamas_street_name
                else ""
            )
    else:
        lamas_key = ""
        lamas_street_name = ""
        raw_status = _clean(raw.get("status"))
        raw_mapping_status = _clean(raw.get("mapping_status"))
        if raw_status == "NO_LAMAS_STREETS":
            match_status = "NO_LAMAS_STREETS"
        elif raw_mapping_status == "BORDER_SPILLOVER":
            match_status = "BORDER_SPILLOVER"
        else:
            match_status = "UNMATCHED"

        if match_status == "NO_LAMAS_STREETS":
            match_score = ""
            ai_confidence = ""
            detail = _clean(raw.get("ai_reasoning")) or "אין רשימת רחובות בלמ״ס"
        elif match_status == "BORDER_SPILLOVER":
            match_score = _format_float(raw.get("best_score"), 1)
            ai_confidence = _format_float(raw.get("ai_confidence"), 3)
            detail = _build_spillover_detail(raw)
        else:
            match_score = _format_float(raw.get("best_score"), 1)
            ai_confidence = _format_float(raw.get("ai_confidence"), 3)
            detail = _build_unmatched_detail(raw, lamas_city_code, lookups)

    return _empty_consolidated_row(
        lamas_city_name=lamas_city_name,
        lamas_city_code=lamas_city_code,
        osm_id=osm_id,
        osm_name=osm_name,
        osm_name_original=osm_name_original,
        lamas_street_name=lamas_street_name,
        lamas_street_id=lamas_street_id,
        lamas_key=lamas_key,
        match_status=match_status,
        match_score=match_score,
        ai_confidence=ai_confidence,
        detail=detail,
    )


def _row_rank(row: Mapping[str, str]) -> tuple[int, int, float]:
    matched = 1 if row.get("match_status") in _APPROVED_STATUSES else 0
    status_prio = (
        2
        if row.get("match_status") == "APPROVED_FUZZY"
        else (1 if matched else _UNMATCHED_PRIORITY.get(row.get("match_status", ""), 0))
    )
    score = _parse_float(row.get("match_score"))
    return (matched, status_prio, score if score is not None else -1.0)


def collect_segments(
    data_dir: Path | str = DEFAULT_DATA_DIR,
    lookups: Optional[LamasLookups] = None,
) -> tuple[list[dict[str, str]], dict[str, Any]]:
    """Read and normalize all ``diagnostic_report_*.csv`` files in ``data_dir``."""
    data_path = Path(data_dir)
    report_files = sorted(data_path.glob("diagnostic_report_*.csv"))
    if not report_files:
        raise FileNotFoundError(
            f"No diagnostic_report_*.csv files found in {data_path}"
        )

    if lookups is None:
        lookups = load_lamas_lookups(
            lamas_pkl=data_path / "LAMAS_data.pkl",
            lamas_csv=DEFAULT_LAMAS_CSV,
        )

    deduped: dict[tuple[str, str], dict[str, str]] = {}
    fallback_rows: list[dict[str, str]] = []
    raw_row_count = 0

    for fp in report_files:
        fallback_city = fp.stem.removeprefix("diagnostic_report_").replace("_", " ")
        with fp.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            for raw in reader:
                raw_row_count += 1
                norm = _normalize_segment_row(raw, fallback_city, lookups)
                city_key = norm["lamas_city_code"] or norm["lamas_city_name"]
                if not norm["osm_id"]:
                    fallback_rows.append(norm)
                    continue
                dedupe_key = (norm["osm_id"], city_key)
                existing = deduped.get(dedupe_key)
                if existing is None or _row_rank(norm) > _row_rank(existing):
                    deduped[dedupe_key] = norm

    all_rows = list(deduped.values()) + fallback_rows
    all_rows.sort(
        key=lambda r: (
            r["lamas_city_name"],
            _STATUS_SORT_ORDER.get(r["match_status"], 9),
            r["lamas_street_name"],
            r["osm_name"],
            r["osm_id"],
        )
    )
    meta = {
        "diagnostic_files": len(report_files),
        "raw_rows": raw_row_count,
        "deduplicated_rows": len(all_rows),
    }
    return all_rows, meta


def _load_no_results(path: Optional[Path | str]) -> list[dict[str, Any]]:
    if not path:
        return []
    fp = Path(path)
    if not fp.exists():
        return []
    try:
        payload = json.loads(fp.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    if not isinstance(payload, list):
        return []
    return [item for item in payload if isinstance(item, dict)]


def _no_results_detail(item: Mapping[str, Any]) -> str:
    cat = _clean(item.get("category"))
    reason = _clean(item.get("reason"))
    detail = _clean(item.get("detail"))
    if cat == "no_named_streets":
        return "אין רחובות בעלי שם ב-OSM"
    if cat == "no_osm_streets":
        return "אין נתוני רחובות ב-OSM"
    if cat == "unresolved":
        if detail:
            return f"יישוב לא זוהה ב-OSM ({detail})"
        return "יישוב לא זוהה ב-OSM"
    return reason


def collect_unmatched_lamas_streets(
    osm_rows: Sequence[Mapping[str, str]],
    matched_rows: Sequence[Mapping[str, str]],
    lookups: LamasLookups,
    no_results_items: Optional[Sequence[Mapping[str, Any]]] = None,
) -> list[dict[str, str]]:
    """Return unmatched official LAMAS streets for processed and no-results settlements."""
    diag_city_by_code: dict[str, str] = {}
    diag_city_by_id_key: dict[str, str] = {}
    for row in osm_rows:
        city_name = _clean(row.get("lamas_city_name"))
        city_code = _clean_id(row.get("lamas_city_code"))
        if city_code and city_name:
            diag_city_by_code.setdefault(city_code, city_name)
        id_key = settlement_identity_key(city_name) if city_name else ""
        if id_key and city_name:
            diag_city_by_id_key.setdefault(id_key, city_name)

    no_results_by_id_key: dict[str, Mapping[str, Any]] = {}
    for item in no_results_items or ():
        if not isinstance(item, Mapping):
            continue
        name = _clean(item.get("name"))
        if not name:
            continue
        id_key = settlement_identity_key(name)
        if id_key and id_key not in diag_city_by_id_key:
            no_results_by_id_key.setdefault(id_key, item)

    matched_keys = {r["lamas_key"] for r in matched_rows if r.get("lamas_key")}
    matched_code_id = {
        (r["lamas_city_code"], r["lamas_street_id"])
        for r in matched_rows
        if r.get("lamas_city_code") and r.get("lamas_street_id")
    }
    matched_idkey_id = {
        (settlement_identity_key(r["lamas_city_name"]), r["lamas_street_id"])
        for r in matched_rows
        if r.get("lamas_city_name") and r.get("lamas_street_id")
    }

    out: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for rec in lookups.official_streets:
        city_name = _clean(rec.get("lamas_city_name"))
        city_code = _clean_id(rec.get("lamas_city_code")) or _resolve_city_code(
            city_name, lookups
        )
        street_id = _clean_id(rec.get("lamas_street_id"))
        street_name = _clean(rec.get("lamas_street_name"))
        lamas_key = _clean(rec.get("lamas_key")) or (
            f"{city_code}:{street_id}" if city_code and street_id else ""
        )
        id_key = settlement_identity_key(city_name) if city_name else ""

        diag_city = diag_city_by_code.get(city_code) or diag_city_by_id_key.get(id_key)
        if diag_city:
            if lamas_key and lamas_key in matched_keys:
                continue
            if city_code and (city_code, street_id) in matched_code_id:
                continue
            if id_key and (id_key, street_id) in matched_idkey_id:
                continue
            display_city = diag_city
            detail = ""
        elif id_key and id_key in no_results_by_id_key:
            nr_item = no_results_by_id_key[id_key]
            display_city = _clean(nr_item.get("name")) or city_name
            detail = _no_results_detail(nr_item)
        else:
            continue

        if not display_city or not street_id or not street_name:
            continue

        dedupe_key = (lamas_key or f"{city_code or id_key}:{street_id}", street_id)
        if dedupe_key in seen:
            continue
        seen.add(dedupe_key)

        out.append(
            _empty_consolidated_row(
                lamas_city_name=display_city,
                lamas_city_code=city_code,
                lamas_street_name=street_name,
                lamas_street_id=street_id,
                lamas_key=lamas_key,
                match_status="UNMATCHED_LAMAS",
                detail=detail,
            )
        )

    out.sort(
        key=lambda r: (
            r["lamas_city_name"],
            r["lamas_street_name"],
            r["lamas_street_id"],
        )
    )
    return out


def _render_csv_bytes(
    rows: Sequence[Mapping[str, str]],
    fieldnames: Sequence[str],
) -> bytes:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=fieldnames, lineterminator="\n")
    writer.writeheader()
    for row in rows:
        writer.writerow(row)
    return buf.getvalue().encode("utf-8-sig")


def _write_csv_file(
    path: Path,
    rows: Sequence[Mapping[str, str]],
    fieldnames: Sequence[str],
) -> dict[str, Any]:
    raw = _render_csv_bytes(rows, fieldnames)
    path.write_bytes(raw)
    return {
        "filename": path.name,
        "rows": len(rows),
        "size_bytes": len(raw),
        "sha256": hashlib.sha256(raw).hexdigest(),
    }


def _read_provenance(data_dir: Path) -> dict[str, Any]:
    prov: dict[str, Any] = {}
    for key, filename in (
        ("osm", "israel_named_streets.pkl.provenance.json"),
        ("lamas", "LAMAS_data.pkl.provenance.json"),
    ):
        fp = data_dir / filename
        if fp.exists():
            try:
                prov[key] = json.loads(fp.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                pass
    return prov


def export_all(
    data_dir: Path | str = DEFAULT_DATA_DIR,
    out_dir: Path | str = DEFAULT_OUT_DIR,
    lamas_pkl: Optional[Path | str] = None,
    lamas_csv: Optional[Path | str] = DEFAULT_LAMAS_CSV,
    no_results_path: Optional[Path | str] = None,
    include_no_results: Optional[bool] = None,
) -> dict[str, Any]:
    """Build the single consolidated CSV export and ``release_manifest.json`` under ``out_dir``."""
    data_path = Path(data_dir)
    out_path = Path(out_dir)
    out_path.mkdir(parents=True, exist_ok=True)

    resolved_pkl = Path(lamas_pkl) if lamas_pkl is not None else data_path / "LAMAS_data.pkl"
    lookups = load_lamas_lookups(lamas_pkl=resolved_pkl, lamas_csv=lamas_csv)

    osm_rows, meta = collect_segments(data_dir=data_path, lookups=lookups)
    matched_rows = [r for r in osm_rows if r["match_status"] in _APPROVED_STATUSES]

    if include_no_results is False:
        no_results_items: list[dict[str, Any]] = []
    elif no_results_path is not None:
        no_results_items = _load_no_results(no_results_path)
    elif include_no_results is True or data_path.resolve() == DEFAULT_DATA_DIR.resolve():
        no_results_items = _load_no_results(DEFAULT_NO_RESULTS_JSON)
    else:
        no_results_items = []

    unmatched_lamas_rows = collect_unmatched_lamas_streets(
        osm_rows,
        matched_rows,
        lookups,
        no_results_items=no_results_items,
    )

    all_rows = list(osm_rows) + unmatched_lamas_rows
    all_rows.sort(
        key=lambda r: (
            r["lamas_city_name"],
            _STATUS_SORT_ORDER.get(r["match_status"], 9),
            r["lamas_street_name"],
            r["osm_name"],
            r["osm_id"],
            r["lamas_street_id"],
        )
    )

    for legacy_name in LEGACY_EXPORT_FILES:
        legacy_path = out_path / legacy_name
        if legacy_path.exists():
            legacy_path.unlink()

    consolidated_meta = _write_csv_file(
        out_path / CONSOLIDATED_CSV_NAME,
        all_rows,
        CONSOLIDATED_FIELDNAMES,
    )

    status_counts = Counter(r["match_status"] for r in osm_rows)
    osm_type_counts_matched = Counter(
        parse_osm_id(r["osm_id"])[1] for r in matched_rows
    )
    settlements_total = len({r["lamas_city_name"] for r in all_rows if r["lamas_city_name"]})
    settlements_with_matches = len(
        {r["lamas_city_name"] for r in matched_rows if r["lamas_city_name"]}
    )
    diag_iks = {
        settlement_identity_key(r["lamas_city_name"])
        for r in osm_rows
        if r["lamas_city_name"]
    }
    no_results_iks = {
        settlement_identity_key(_clean(item.get("name")))
        for item in no_results_items
        if _clean(item.get("name"))
    } - diag_iks
    no_results_settlements_included = len(
        {
            settlement_identity_key(r["lamas_city_name"])
            for r in unmatched_lamas_rows
            if r["lamas_city_name"]
            and settlement_identity_key(r["lamas_city_name"]) in no_results_iks
        }
    )
    unique_matched_streets = len(
        {
            (
                r["lamas_city_code"],
                r["lamas_city_name"],
                r["osm_name"],
                r["lamas_street_id"],
                r["lamas_key"],
                r["lamas_street_name"],
                r["match_status"],
            )
            for r in matched_rows
        }
    )
    unique_lamas_keys = len({r["lamas_key"] for r in matched_rows if r["lamas_key"]})

    summary = {
        "diagnostic_files": meta["diagnostic_files"],
        "no_results_settlements_included": no_results_settlements_included,
        "settlements_total": settlements_total,
        "settlements_with_matches": settlements_with_matches,
        "total_rows": len(all_rows),
        "total_segments": len(osm_rows),
        "matched_segments": len(matched_rows),
        "matched_fuzzy_segments": status_counts.get("APPROVED_FUZZY", 0),
        "matched_ai_segments": status_counts.get("APPROVED_AI", 0),
        "unmatched_segments": status_counts.get("UNMATCHED", 0),
        "border_spillover_segments": status_counts.get("BORDER_SPILLOVER", 0),
        "no_lamas_streets_segments": status_counts.get("NO_LAMAS_STREETS", 0),
        "unmatched_lamas_streets": len(unmatched_lamas_rows),
        "unmatched_lamas_settlements": len(
            {r["lamas_city_name"] for r in unmatched_lamas_rows if r["lamas_city_name"]}
        ),
        "all_export_rows": len(all_rows),
        "matched_unique_streets": unique_matched_streets,
        "matched_unique_lamas_keys": unique_lamas_keys,
        "matched_osm_types": dict(sorted(osm_type_counts_matched.items())),
    }

    manifest = {
        "schema_version": 2,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "provenance": _read_provenance(data_path),
        "summary": summary,
        "columns": {
            "consolidated_file": list(CONSOLIDATED_FIELDNAMES),
        },
        "files": [
            consolidated_meta,
        ],
    }

    manifest_path = out_path / MANIFEST_NAME
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    return manifest


def _fmt_size(num_bytes: int) -> str:
    if num_bytes >= 1024 * 1024:
        return f"{num_bytes / (1024 * 1024):.2f} MB"
    return f"{num_bytes / 1024:.1f} KB"


def build_release_notes(
    manifest: Mapping[str, Any],
    tag: str,
    repo: str = DEFAULT_REPO,
) -> str:
    """Render concise Hebrew + English release notes from ``manifest``."""
    summary = manifest.get("summary") or {}
    files = manifest.get("files") or []
    prov = manifest.get("provenance") or {}
    osm_prov = prov.get("osm") or {}
    lamas_prov = prov.get("lamas") or {}

    osm_snapshot = osm_prov.get("osm_snapshot_at") or osm_prov.get("retrieved_at") or "—"
    lamas_fetched = lamas_prov.get("retrieved_at") or "—"

    file_descriptions = {
        CONSOLIDATED_CSV_NAME: (
            "טבלה מרכזת אחת (12 עמודות) — כל מקטעי OSM המותאמים והלא-מותאמים "
            "ורחובות למ״ס ללא התאמה, כולל פירוט תמציתי (UTF-8 עם BOM לאקסל/GIS)"
        ),
    }

    lines = [
        f"## טבלת השורה התחתונה המרוכזת — התאמות רחובות OSM ↔ למ״ס (`{tag}`)",
        "",
        "קובץ CSV אחד מרוכז ורזה (12 עמודות) הכולל את כל התוצאות — איפה שהיו התאמות ואיפה שלא היו:",
        f"https://github.com/{repo}/releases/latest/download/{CONSOLIDATED_CSV_NAME}",
        "",
        "### סיכום נתונים",
        "",
        "| מדד | ערך |",
        "| --- | ---: |",
        f"| יישובים שנכללו | {summary.get('settlements_total', 0):,} |",
        f"| יישובים עם התאמות | {summary.get('settlements_with_matches', 0):,} |",
        f"| סה״כ שורות בטבלה (`{CONSOLIDATED_CSV_NAME}`) | {summary.get('total_rows', summary.get('all_export_rows', 0)):,} |",
        f"| מקטעי OSM שנבדקו | {summary.get('total_segments', 0):,} |",
        f"| מקטעי OSM מותאמים | {summary.get('matched_segments', 0):,} |",
        f"| התאמות דומות/מדויקות (`APPROVED_FUZZY`) | {summary.get('matched_fuzzy_segments', 0):,} |",
        f"| התאמות בסיוע AI (`APPROVED_AI`) | {summary.get('matched_ai_segments', 0):,} |",
        f"| רחובות ייחודיים מותאמים | {summary.get('matched_unique_streets', 0):,} |",
        f"| מזהי למ״ס ייחודיים (`lamas_key`) | {summary.get('matched_unique_lamas_keys', 0):,} |",
        f"| מקטעי OSM ללא התאמה (`UNMATCHED`) | {summary.get('unmatched_segments', 0):,} |",
        f"| רחובות למ״ס ללא התאמה ב־OSM (`UNMATCHED_LAMAS`) | {summary.get('unmatched_lamas_streets', 0):,} |",
        f"| גלישות גבול מוניציפלי (`BORDER_SPILLOVER`) | {summary.get('border_spillover_segments', 0):,} |",
        f"| יישובים ללא רחובות בלמ״ס (`NO_LAMAS_STREETS`) | {summary.get('no_lamas_streets_segments', 0):,} |",
        "",
        "### קובץ מצורף",
        "",
        "| קובץ | תיאור | שורות | גודל |",
        "| --- | --- | ---: | ---: |",
    ]
    for entry in files:
        fname = entry["filename"]
        desc = file_descriptions.get(fname, fname)
        lines.append(
            f"| `{fname}` | {desc} | {entry['rows']:,} | {_fmt_size(entry['size_bytes'])} |"
        )

    lines.extend(
        [
            "",
            f"### מבנה העמודות (`{CONSOLIDATED_CSV_NAME}`)",
            "",
            "| עמודה | תיאור |",
            "| --- | --- |",
            "| `lamas_city_name` | שם היישוב הרשמי בלמ״ס |",
            "| `lamas_city_code` | סמל היישוב בלמ״ס (נדרש יחד עם מזהה הרחוב כי מזהי רחוב אינם ייחודיים ארצית) |",
            "| `osm_id` | מזהה רכיב OSM (`w123456` / `r...` / `n...`, או `u-v-key` ב־fallback; ריק בשורות `UNMATCHED_LAMAS`) |",
            "| `osm_name` | שם הרחוב ב־OSM (בעדיפות לשם העברי `name:he`) |",
            "| `osm_name_original` | השם המקורי בתג `name` ב־OSM — ממולא רק כשהוא שונה מ־`osm_name` (ערבית/לועזית) |",
            "| `lamas_street_name` | שם הרחוב הרשמי בלמ״ס (`is_official=True`) |",
            "| `lamas_street_id` | סמל הרחוב הרשמי בלמ״ס (`official_code`; ריק כשאין התאמה ל־OSM) |",
            "| `lamas_key` | מפתח ייחודי ארצי `city_code:official_code` |",
            "| `match_status` | `APPROVED_FUZZY` / `APPROVED_AI` / `UNMATCHED` / `BORDER_SPILLOVER` / `NO_LAMAS_STREETS` / `UNMATCHED_LAMAS` |",
            "| `match_score` | ציון השוואת השמות מול המועמד הקרוב ביותר (0–100) |",
            "| `ai_confidence` | רמת הביטחון של מודל ה־AI (0–1) |",
            "| `detail` | פירוט תמציתי רק כשיש מידע נוסף (כינוי למ״ס, נימוק AI, מועמד קרוב, הצעת AI שנדחתה, גלישת גבול או סיבת חוסר) |",
            "",
            "### מקורות ואימות (Provenance & Checksums)",
            "",
            f"- **OSM snapshot:** `{osm_snapshot}`",
            f"- **LAMAS fetch (`data.gov.il`):** `{lamas_fetched}`",
            f"- **Generated at (UTC):** `{manifest.get('generated_at', '')}`",
            "",
            "```text",
        ]
    )
    for entry in files:
        lines.append(f"{entry['sha256']}  {entry['filename']}")
    lines.extend(
        [
            "```",
            "",
            "> הערה: התוצאות הן הצעות התאמה אלגוריתמיות לבדיקה ולא ייבוא אוטומטי ל־OpenStreetMap.",
            "",
        ]
    )
    return "\n".join(lines)


def _detect_repo_slug(cwd: Path = ROOT) -> str:
    try:
        proc = subprocess.run(
            ["git", "remote", "get-url", "origin"],
            cwd=cwd,
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode == 0:
            url = proc.stdout.strip()
            m = re.search(r"github\.com[:/]([^/]+/[^/.]+?)(?:\.git)?$", url)
            if m:
                return m.group(1)
    except OSError:
        pass
    return DEFAULT_REPO


def _release_assets(manifest: Mapping[str, Any], out_dir: Path) -> list[Path]:
    names = [entry["filename"] for entry in manifest.get("files") or []]
    assets: list[Path] = []
    missing: list[str] = []
    for name in names:
        asset_path = out_dir / name
        if asset_path.exists():
            assets.append(asset_path)
        else:
            missing.append(str(asset_path))
    if missing:
        raise FileNotFoundError(
            "Missing release asset(s): " + ", ".join(missing)
        )
    return assets


def _run_gh(cmd: Sequence[str], cwd: Path = ROOT) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        list(cmd),
        cwd=cwd,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        detail = proc.stderr.strip() or proc.stdout.strip() or f"exit code {proc.returncode}"
        raise RuntimeError(f"Command {' '.join(cmd[:3])} failed: {detail}")
    return proc


def _default_release_tag(
    tag_prefix: str = "data",
    now: Optional[datetime] = None,
) -> str:
    ts = (now or datetime.now(timezone.utc)).strftime("%Y-%m-%d-%H%M%S")
    prefix = tag_prefix.strip() or "data"
    return f"{prefix}-{ts}"


def publish_github_release(
    manifest: Mapping[str, Any],
    out_dir: Path | str = DEFAULT_OUT_DIR,
    *,
    tag: Optional[str] = None,
    tag_prefix: str = "data",
    title: Optional[str] = None,
    repo: Optional[str] = None,
    target: Optional[str] = None,
    draft: bool = False,
    prerelease: bool = False,
    allow_update: bool = False,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Create a new GitHub Release (or update when ``allow_update=True``) with the consolidated CSV."""
    if draft and prerelease:
        raise ValueError("Cannot mark a GitHub Release as both --draft and --prerelease")

    if not dry_run and not shutil.which("gh"):
        raise RuntimeError(
            "GitHub CLI ('gh') is required to publish releases, but was not found on PATH."
        )

    out_path = Path(out_dir)
    notes_repo = repo or _detect_repo_slug()
    assets = _release_assets(manifest, out_path)
    repo_args = ["--repo", repo] if repo else []
    flag_args = (
        ["--draft"]
        if draft
        else (["--prerelease"] if prerelease else ["--latest"])
    )

    if tag is None:
        base_tag = _default_release_tag(tag_prefix)
        resolved_tag = base_tag
        if not dry_run:
            suffix = 2
            while True:
                view_proc = subprocess.run(
                    ["gh", "release", "view", resolved_tag, *repo_args],
                    cwd=ROOT,
                    capture_output=True,
                    text=True,
                    check=False,
                )
                if view_proc.returncode != 0:
                    break
                resolved_tag = f"{base_tag}-{suffix}"
                suffix += 1
        explicit_tag = False
    else:
        resolved_tag = tag
        explicit_tag = True

    resolved_title = title or f"התאמות רחובות OSM ↔ למ״ס ({resolved_tag}) | OSM-LAMAS Street IDs"
    notes = build_release_notes(manifest, resolved_tag, repo=notes_repo)

    if dry_run:
        asset_strs = [str(p) for p in assets]
        create_cmd = [
            "gh",
            "release",
            "create",
            resolved_tag,
            *asset_strs,
            "--title",
            resolved_title,
            "--notes-file",
            "<notes.md>",
            *(["--target", target] if target else []),
            *flag_args,
            *repo_args,
        ]
        print("[dry-run] Planned release command:", " ".join(create_cmd))
        print("[dry-run] Release notes preview:\n" + notes)
        return {
            "tag": resolved_tag,
            "title": resolved_title,
            "action": "dry_run",
            "url": f"https://github.com/{notes_repo}/releases/tag/{resolved_tag}",
            "assets": [p.name for p in assets],
        }

    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", suffix=".md", delete=False
    ) as tmp:
        tmp.write(notes)
        notes_file = Path(tmp.name)

    try:
        asset_strs = [str(p) for p in assets]
        should_update = False
        if explicit_tag:
            view_proc = subprocess.run(
                ["gh", "release", "view", resolved_tag, *repo_args],
                cwd=ROOT,
                capture_output=True,
                text=True,
                check=False,
            )
            if view_proc.returncode == 0:
                if not allow_update:
                    raise RuntimeError(
                        f"GitHub Release '{resolved_tag}' already exists; "
                        "omit --tag to create a new timestamped release or pass --allow-update."
                    )
                should_update = True

        if should_update:
            _run_gh(
                ["gh", "release", "upload", resolved_tag, *asset_strs, "--clobber", *repo_args]
            )
            edit_proc = _run_gh(
                [
                    "gh",
                    "release",
                    "edit",
                    resolved_tag,
                    "--title",
                    resolved_title,
                    "--notes-file",
                    str(notes_file),
                    *flag_args,
                    *repo_args,
                ]
            )
            action = "updated"
            url = edit_proc.stdout.strip() or f"https://github.com/{notes_repo}/releases/tag/{resolved_tag}"
        else:
            target_args = ["--target", target] if target else []
            create_proc = _run_gh(
                [
                    "gh",
                    "release",
                    "create",
                    resolved_tag,
                    *asset_strs,
                    "--title",
                    resolved_title,
                    "--notes-file",
                    str(notes_file),
                    *target_args,
                    *flag_args,
                    *repo_args,
                ]
            )
            action = "created"
            url = create_proc.stdout.strip() or f"https://github.com/{notes_repo}/releases/tag/{resolved_tag}"
    finally:
        try:
            notes_file.unlink()
        except OSError:
            pass

    return {
        "tag": resolved_tag,
        "title": resolved_title,
        "action": action,
        "url": url,
        "assets": [p.name for p in assets],
    }


def build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Export a single lean consolidated OSM ↔ LAMAS CSV table and optionally publish a GitHub Release."
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DEFAULT_DATA_DIR,
        help="Directory containing diagnostic_report_*.csv and LAMAS_data.pkl",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=DEFAULT_OUT_DIR,
        help="Output directory for CSV and manifest artifacts (default: dist/)",
    )
    parser.add_argument(
        "--lamas-pkl",
        type=Path,
        default=None,
        help="Optional explicit path to LAMAS_data.pkl",
    )
    parser.add_argument(
        "--lamas-csv",
        type=Path,
        default=DEFAULT_LAMAS_CSV,
        help="Optional fallback path to lamas_data.csv",
    )
    parser.add_argument(
        "--no-results",
        type=Path,
        default=None,
        help="Optional path to no_results.json (default: no_results.json when reading data/)",
    )
    parser.add_argument(
        "--diagnostic-only",
        action="store_true",
        help="Include only settlements with diagnostic_report_*.csv files (skip no_results.json)",
    )
    parser.add_argument(
        "--publish-release",
        action="store_true",
        help="Create a new GitHub Release with the exported CSV file",
    )
    parser.add_argument(
        "--tag",
        default=None,
        help="GitHub Release tag name (default: <tag-prefix>-YYYY-MM-DD-HHMMSS)",
    )
    parser.add_argument(
        "--tag-prefix",
        default="data",
        help="Prefix for generated timestamped release tags (default: data)",
    )
    parser.add_argument("--title", default=None, help="GitHub Release title")
    parser.add_argument("--repo", default=None, help="GitHub repository slug (owner/name)")
    parser.add_argument("--target", default=None, help="Target branch or SHA for new tag")
    parser.add_argument("--draft", action="store_true", help="Publish release as draft")
    parser.add_argument("--prerelease", action="store_true", help="Mark release as prerelease")
    parser.add_argument(
        "--allow-update",
        action="store_true",
        help="Allow updating an existing release when --tag is explicitly provided",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview GitHub Release commands and notes without calling gh",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_cli_parser()
    args = parser.parse_args(argv)

    include_no_results: Optional[bool] = False if args.diagnostic_only else None
    manifest = export_all(
        data_dir=args.data_dir,
        out_dir=args.out_dir,
        lamas_pkl=args.lamas_pkl,
        lamas_csv=args.lamas_csv,
        no_results_path=args.no_results,
        include_no_results=include_no_results,
    )
    summary = manifest["summary"]
    print(
        f"Exported {summary['total_rows']:,} total rows "
        f"({summary['matched_segments']:,} matched OSM segments, "
        f"{summary['unmatched_segments']:,} unmatched OSM segments, "
        f"{summary['border_spillover_segments']:,} border spillover, "
        f"{summary['no_lamas_streets_segments']:,} no-LAMAS-streets, "
        f"{summary['unmatched_lamas_streets']:,} unmatched LAMAS streets across "
        f"{summary['settlements_total']:,} settlements) -> {args.out_dir}"
    )
    for item in manifest["files"]:
        print(
            f"  - {item['filename']}: {item['rows']:,} rows, "
            f"{_fmt_size(item['size_bytes'])}, sha256={item['sha256'][:12]}..."
        )

    if args.publish_release:
        release = publish_github_release(
            manifest,
            out_dir=args.out_dir,
            tag=args.tag,
            tag_prefix=args.tag_prefix,
            title=args.title,
            repo=args.repo,
            target=args.target,
            draft=args.draft,
            prerelease=args.prerelease,
            allow_update=args.allow_update,
            dry_run=args.dry_run,
        )
        print(
            f"GitHub Release {release['action']}: {release['tag']} -> {release['url']}"
        )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

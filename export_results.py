#!/usr/bin/env python3
"""Export consolidated OSM ↔ LAMAS (CBS) street matching results and publish GitHub Releases.

Reads all per-settlement ``diagnostic_report_*.csv`` files from ``data/`` and
enriches matched records with authoritative official street names and settlement
codes from LAMAS (``data/LAMAS_data.pkl`` or ``cache/lamas_data.csv``).

Outputs written to ``dist/`` (gitignored):

- ``osm_lamas_streets.csv``           Matched OSM segments (UTF-8 BOM, Excel-ready)
- ``osm_lamas_streets.csv.gz``        Gzipped copy of matched OSM segments
- ``osm_lamas_streets_by_street.csv`` Deduplicated street-level rollup per settlement
- ``lamas_unmatched_streets.csv``     Official LAMAS streets in processed settlements without an OSM match
- ``osm_lamas_streets_all.csv.gz``    All OSM segments plus ``UNMATCHED_LAMAS`` streets
- ``release_manifest.json``           Counts, provenance, schema, and SHA-256 checksums
"""

from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import io
import json
import math
import os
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
DEFAULT_REPO = "baobabprince/streets_name_id"

MATCHED_CSV_NAME = "osm_lamas_streets.csv"
MATCHED_GZ_NAME = "osm_lamas_streets.csv.gz"
BY_STREET_CSV_NAME = "osm_lamas_streets_by_street.csv"
UNMATCHED_LAMAS_CSV_NAME = "lamas_unmatched_streets.csv"
ALL_GZ_NAME = "osm_lamas_streets_all.csv.gz"
MANIFEST_NAME = "release_manifest.json"

SEGMENT_FIELDNAMES = [
    "osm_id",
    "osm_type",
    "osm_name",
    "osm_name_original",
    "lamas_city_name",
    "lamas_city_code",
    "lamas_street_name",
    "lamas_street_id",
    "lamas_key",
    "match_status",
    "match_score",
    "ai_confidence",
]

STREET_FIELDNAMES = [
    "lamas_city_name",
    "lamas_city_code",
    "osm_name",
    "lamas_street_name",
    "lamas_street_id",
    "lamas_key",
    "match_status",
    "match_score",
    "ai_confidence",
    "osm_way_count",
    "sample_osm_id",
]

UNMATCHED_LAMAS_FIELDNAMES = [
    "lamas_city_name",
    "lamas_city_code",
    "lamas_street_name",
    "lamas_street_id",
    "lamas_key",
    "match_status",
]

_OSM_ID_RE = re.compile(r"^([wrn])?(\d+)$", re.IGNORECASE)
_OSM_KIND_MAP = {"w": "way", "r": "relation", "n": "node"}
_MISSING_TEXT = {"", "none", "nan", "<na>", "nat"}
_APPROVED_STATUSES = {"APPROVED_FUZZY", "APPROVED_AI"}
_UNMATCHED_PRIORITY = {
    "BORDER_SPILLOVER": 2,
    "UNMATCHED": 1,
    "NO_LAMAS_STREETS": 0,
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
    """Return stripped text, normalizing null-like markers to empty string."""
    if value is None:
        return ""
    if isinstance(value, float) and math.isnan(value):
        return ""
    text = str(value).strip()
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


def _normalize_segment_row(
    raw: Mapping[str, Any],
    fallback_city: str,
    lookups: LamasLookups,
) -> dict[str, str]:
    osm_id, osm_type = parse_osm_id(raw.get("osm_id"))
    osm_name = _clean(raw.get("osm_name")) or _clean(raw.get("name:he"))
    osm_name_original = _clean(raw.get("osm_name_original")) or osm_name

    lamas_city_name = _clean(raw.get("city")) or fallback_city
    lamas_street_id = _clean_id(raw.get("final_LAMAS_id"))
    lamas_city_code = _clean_id(raw.get("final_city_code")) or _resolve_city_code(
        lamas_city_name, lookups
    )

    if lamas_street_id:
        lamas_key = _clean(raw.get("final_LAMAS_key"))
        if not lamas_key and lamas_city_code:
            lamas_key = f"{lamas_city_code}:{lamas_street_id}"

        lamas_street_name = (
            lookups.official_name_by_key.get(lamas_key)
            or lookups.official_name_by_city_id.get((lamas_city_code, lamas_street_id))
            or _clean(raw.get("best_LAMAS_name"))
        )

        raw_mapping_status = _clean(raw.get("mapping_status"))
        if raw_mapping_status in _APPROVED_STATUSES:
            match_status = raw_mapping_status
        elif _clean_id(raw.get("ai_suggested_LAMAS_id")) == lamas_street_id:
            match_status = "APPROVED_AI"
        else:
            match_status = "APPROVED_FUZZY"

        match_score = _format_float(raw.get("best_score"), 1)
        ai_confidence = (
            _format_float(raw.get("ai_confidence"), 3)
            if match_status == "APPROVED_AI"
            else ""
        )
    else:
        lamas_key = ""
        lamas_street_name = ""
        match_score = ""
        ai_confidence = ""
        raw_status = _clean(raw.get("status"))
        raw_mapping_status = _clean(raw.get("mapping_status"))
        if raw_status == "NO_LAMAS_STREETS":
            match_status = "NO_LAMAS_STREETS"
        elif raw_mapping_status == "BORDER_SPILLOVER":
            match_status = "BORDER_SPILLOVER"
        else:
            match_status = "UNMATCHED"

    return {
        "osm_id": osm_id,
        "osm_type": osm_type,
        "osm_name": osm_name,
        "osm_name_original": osm_name_original,
        "lamas_city_name": lamas_city_name,
        "lamas_city_code": lamas_city_code,
        "lamas_street_name": lamas_street_name,
        "lamas_street_id": lamas_street_id,
        "lamas_key": lamas_key,
        "match_status": match_status,
        "match_score": match_score,
        "ai_confidence": ai_confidence,
    }


def _row_rank(row: Mapping[str, str]) -> tuple[int, int, float]:
    matched = 1 if row.get("lamas_street_id") else 0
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
            0 if r["lamas_street_id"] else 1,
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


def build_street_rollup(matched_rows: Sequence[Mapping[str, str]]) -> list[dict[str, str]]:
    """Collapse matched OSM way segments into one row per unique street match."""
    groups: dict[tuple[str, ...], dict[str, Any]] = {}

    for row in matched_rows:
        key = (
            row["lamas_city_code"],
            row["lamas_city_name"],
            row["osm_name"],
            row["lamas_street_id"],
            row["lamas_key"],
            row["lamas_street_name"],
            row["match_status"],
        )
        entry = groups.get(key)
        score = _parse_float(row.get("match_score"))
        conf = _parse_float(row.get("ai_confidence"))
        osm_id = row.get("osm_id", "")

        if entry is None:
            groups[key] = {
                "lamas_city_name": row["lamas_city_name"],
                "lamas_city_code": row["lamas_city_code"],
                "osm_name": row["osm_name"],
                "lamas_street_name": row["lamas_street_name"],
                "lamas_street_id": row["lamas_street_id"],
                "lamas_key": row["lamas_key"],
                "match_status": row["match_status"],
                "best_score": score,
                "best_conf": conf,
                "osm_way_count": 1,
                "sample_osm_id": osm_id,
            }
        else:
            entry["osm_way_count"] += 1
            if score is not None and (
                entry["best_score"] is None or score > entry["best_score"]
            ):
                entry["best_score"] = score
            if conf is not None and (
                entry["best_conf"] is None or conf > entry["best_conf"]
            ):
                entry["best_conf"] = conf
            if osm_id and (not entry["sample_osm_id"] or osm_id < entry["sample_osm_id"]):
                entry["sample_osm_id"] = osm_id

    out: list[dict[str, str]] = []
    for entry in groups.values():
        out.append(
            {
                "lamas_city_name": entry["lamas_city_name"],
                "lamas_city_code": entry["lamas_city_code"],
                "osm_name": entry["osm_name"],
                "lamas_street_name": entry["lamas_street_name"],
                "lamas_street_id": entry["lamas_street_id"],
                "lamas_key": entry["lamas_key"],
                "match_status": entry["match_status"],
                "match_score": (
                    f"{entry['best_score']:.1f}"
                    if entry["best_score"] is not None
                    else ""
                ),
                "ai_confidence": (
                    f"{entry['best_conf']:.3f}"
                    if entry["match_status"] == "APPROVED_AI"
                    and entry["best_conf"] is not None
                    else ""
                ),
                "osm_way_count": str(entry["osm_way_count"]),
                "sample_osm_id": entry["sample_osm_id"],
            }
        )

    out.sort(
        key=lambda r: (
            r["lamas_city_name"],
            r["lamas_street_name"],
            r["osm_name"],
            r["lamas_street_id"],
        )
    )
    return out


def collect_unmatched_lamas_streets(
    osm_rows: Sequence[Mapping[str, str]],
    matched_rows: Sequence[Mapping[str, str]],
    lookups: LamasLookups,
) -> list[dict[str, str]]:
    """Return official LAMAS streets in processed settlements without an OSM match."""
    city_name_by_code: dict[str, str] = {}
    city_name_by_id_key: dict[str, str] = {}
    for row in osm_rows:
        city_name = _clean(row.get("lamas_city_name"))
        city_code = _clean_id(row.get("lamas_city_code"))
        if city_code and city_name:
            city_name_by_code.setdefault(city_code, city_name)
        id_key = settlement_identity_key(city_name) if city_name else ""
        if id_key and city_name:
            city_name_by_id_key.setdefault(id_key, city_name)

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

        display_city = city_name_by_code.get(city_code) or city_name_by_id_key.get(
            id_key
        )
        if not display_city or not street_id or not street_name:
            continue
        if lamas_key and lamas_key in matched_keys:
            continue
        if city_code and (city_code, street_id) in matched_code_id:
            continue
        if id_key and (id_key, street_id) in matched_idkey_id:
            continue

        dedupe_key = (lamas_key or f"{city_code or id_key}:{street_id}", street_id)
        if dedupe_key in seen:
            continue
        seen.add(dedupe_key)

        out.append(
            {
                "lamas_city_name": display_city,
                "lamas_city_code": city_code,
                "lamas_street_name": street_name,
                "lamas_street_id": street_id,
                "lamas_key": lamas_key,
                "match_status": "UNMATCHED_LAMAS",
            }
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


def _write_csv_gz_file(
    path: Path,
    rows: Sequence[Mapping[str, str]],
    fieldnames: Sequence[str],
    raw_bytes: Optional[bytes] = None,
) -> dict[str, Any]:
    raw = raw_bytes if raw_bytes is not None else _render_csv_bytes(rows, fieldnames)
    gz_buf = io.BytesIO()
    with gzip.GzipFile(fileobj=gz_buf, mode="wb", compresslevel=9, mtime=0) as gz:
        gz.write(raw)
    compressed = gz_buf.getvalue()
    path.write_bytes(compressed)
    return {
        "filename": path.name,
        "rows": len(rows),
        "size_bytes": len(compressed),
        "sha256": hashlib.sha256(compressed).hexdigest(),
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
) -> dict[str, Any]:
    """Build all CSV exports and ``release_manifest.json`` under ``out_dir``."""
    data_path = Path(data_dir)
    out_path = Path(out_dir)
    out_path.mkdir(parents=True, exist_ok=True)

    resolved_pkl = Path(lamas_pkl) if lamas_pkl is not None else data_path / "LAMAS_data.pkl"
    lookups = load_lamas_lookups(lamas_pkl=resolved_pkl, lamas_csv=lamas_csv)

    osm_rows, meta = collect_segments(data_dir=data_path, lookups=lookups)
    matched_rows = [
        r
        for r in osm_rows
        if r["match_status"] in _APPROVED_STATUSES and r["lamas_street_id"]
    ]
    matched_rows.sort(
        key=lambda r: (
            r["lamas_city_name"],
            r["lamas_street_name"],
            r["osm_name"],
            r["osm_id"],
        )
    )
    street_rows = build_street_rollup(matched_rows)
    unmatched_lamas_rows = collect_unmatched_lamas_streets(
        osm_rows, matched_rows, lookups
    )
    unmatched_lamas_segment_rows = [
        {
            "osm_id": "",
            "osm_type": "",
            "osm_name": "",
            "osm_name_original": "",
            "lamas_city_name": r["lamas_city_name"],
            "lamas_city_code": r["lamas_city_code"],
            "lamas_street_name": r["lamas_street_name"],
            "lamas_street_id": r["lamas_street_id"],
            "lamas_key": r["lamas_key"],
            "match_status": "UNMATCHED_LAMAS",
            "match_score": "",
            "ai_confidence": "",
        }
        for r in unmatched_lamas_rows
    ]
    all_export_rows = list(osm_rows) + unmatched_lamas_segment_rows
    all_export_rows.sort(
        key=lambda r: (
            r["lamas_city_name"],
            0
            if r["match_status"] in _APPROVED_STATUSES
            else (2 if r["match_status"] == "UNMATCHED_LAMAS" else 1),
            r["lamas_street_name"],
            r["osm_name"],
            r["osm_id"],
        )
    )

    matched_csv_path = out_path / MATCHED_CSV_NAME
    matched_bytes = _render_csv_bytes(matched_rows, SEGMENT_FIELDNAMES)
    matched_csv_path.write_bytes(matched_bytes)
    matched_csv_meta = {
        "filename": matched_csv_path.name,
        "rows": len(matched_rows),
        "size_bytes": len(matched_bytes),
        "sha256": hashlib.sha256(matched_bytes).hexdigest(),
    }
    matched_gz_meta = _write_csv_gz_file(
        out_path / MATCHED_GZ_NAME,
        matched_rows,
        SEGMENT_FIELDNAMES,
        raw_bytes=matched_bytes,
    )
    by_street_meta = _write_csv_file(
        out_path / BY_STREET_CSV_NAME,
        street_rows,
        STREET_FIELDNAMES,
    )
    unmatched_lamas_meta = _write_csv_file(
        out_path / UNMATCHED_LAMAS_CSV_NAME,
        unmatched_lamas_rows,
        UNMATCHED_LAMAS_FIELDNAMES,
    )
    all_gz_meta = _write_csv_gz_file(
        out_path / ALL_GZ_NAME,
        all_export_rows,
        SEGMENT_FIELDNAMES,
    )

    status_counts = Counter(r["match_status"] for r in osm_rows)
    osm_type_counts_matched = Counter(r["osm_type"] for r in matched_rows)
    settlements_total = len({r["lamas_city_name"] for r in osm_rows if r["lamas_city_name"]})
    settlements_matched = len(
        {r["lamas_city_name"] for r in matched_rows if r["lamas_city_name"]}
    )
    unique_lamas_keys = len({r["lamas_key"] for r in matched_rows if r["lamas_key"]})

    summary = {
        "diagnostic_files": meta["diagnostic_files"],
        "settlements_total": settlements_total,
        "settlements_with_matches": settlements_matched,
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
        "all_export_rows": len(all_export_rows),
        "matched_unique_streets": len(street_rows),
        "matched_unique_lamas_keys": unique_lamas_keys,
        "matched_osm_types": dict(sorted(osm_type_counts_matched.items())),
    }

    manifest = {
        "schema_version": 1,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "provenance": _read_provenance(data_path),
        "summary": summary,
        "columns": {
            "segment_files": list(SEGMENT_FIELDNAMES),
            "by_street_file": list(STREET_FIELDNAMES),
            "unmatched_lamas_file": list(UNMATCHED_LAMAS_FIELDNAMES),
        },
        "files": [
            matched_csv_meta,
            matched_gz_meta,
            by_street_meta,
            unmatched_lamas_meta,
            all_gz_meta,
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
        MATCHED_CSV_NAME: "טבלה ראשית — כל מקטעי OSM המותאמים (UTF-8 עם BOM לאקסל/GIS)",
        MATCHED_GZ_NAME: "טבלה ראשית דחוסה (gzip)",
        BY_STREET_CSV_NAME: "סיכום לפי רחוב (יישוב × שם רחוב × מזהה למ״ס, כולל מספר מקטעים)",
        UNMATCHED_LAMAS_CSV_NAME: "רחובות רשמיים בלמ״ס ביישובים שעובדו וללא התאמה ב־OSM (UTF-8 עם BOM)",
        ALL_GZ_NAME: "כל המקטעים כולל לא מותאמים, גלישות גבול, יישובים ללא רשימת רחובות ורחובות למ״ס ללא התאמה",
    }

    lines = [
        f"## טבלת השורה התחתונה — התאמות רחובות OSM ↔ למ״ס (`{tag}`)",
        "",
        "קישור קבוע להורדה ישירה של הקובץ הראשי (CSV):",
        f"https://github.com/{repo}/releases/latest/download/{MATCHED_CSV_NAME}",
        "",
        "### סיכום נתונים",
        "",
        "| מדד | ערך |",
        "| --- | ---: |",
        f"| יישובים שנכללו | {summary.get('settlements_total', 0):,} |",
        f"| יישובים עם התאמות | {summary.get('settlements_with_matches', 0):,} |",
        f"| מקטעי OSM מותאמים | {summary.get('matched_segments', 0):,} |",
        f"| התאמות דומות/מדויקות (`APPROVED_FUZZY`) | {summary.get('matched_fuzzy_segments', 0):,} |",
        f"| התאמות בסיוע AI (`APPROVED_AI`) | {summary.get('matched_ai_segments', 0):,} |",
        f"| רחובות ייחודיים מותאמים (`_by_street`) | {summary.get('matched_unique_streets', 0):,} |",
        f"| מזהי למ״ס ייחודיים (`lamas_key`) | {summary.get('matched_unique_lamas_keys', 0):,} |",
        f"| מקטעים ללא התאמה (`UNMATCHED`) | {summary.get('unmatched_segments', 0):,} |",
        f"| רחובות למ״ס ללא התאמה ב־OSM (`UNMATCHED_LAMAS`) | {summary.get('unmatched_lamas_streets', 0):,} |",
        f"| גלישות גבול מוניציפלי (`BORDER_SPILLOVER`) | {summary.get('border_spillover_segments', 0):,} |",
        f"| יישובים ללא רחובות בלמ״ס (`NO_LAMAS_STREETS`) | {summary.get('no_lamas_streets_segments', 0):,} |",
        "",
        "### קבצים מצורפים",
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
    lines.append(
        f"| `{MANIFEST_NAME}` | מטא-דאטה, תאריכי מקורות ו-SHA-256 | — | — |"
    )

    lines.extend(
        [
            "",
            "### מבנה העמודות (`osm_lamas_streets.csv`)",
            "",
            "| עמודה | תיאור |",
            "| --- | --- |",
            "| `osm_id` | מזהה רכיב OSM (`w123456` / `r...` / `n...`, או מזהה קצה `u-v-key` ביישובי fallback) |",
            "| `osm_type` | סוג המזהה: `way`, `relation`, `node`, או `osmnx_edge` |",
            "| `osm_name` | שם הרחוב ב־OSM (בעדיפות לשם העברי `name:he`) |",
            "| `osm_name_original` | השם המקורי בתג `name` ב־OSM (שימושי כשהתג הראשי בערבית/לועזית) |",
            "| `lamas_city_name` | שם היישוב הרשמי בלמ״ס |",
            "| `lamas_city_code` | סמל היישוב בלמ״ס (נדרש יחד עם מזהה הרחוב כי מזהי רחוב אינם ייחודיים ארצית) |",
            "| `lamas_street_name` | שם הרחוב הרשמי בלמ״ס (`is_official=True`) |",
            "| `lamas_street_id` | סמל הרחוב הרשמי בלמ״ס (`official_code`, ריק כשאין התאמה) |",
            "| `lamas_key` | מפתח ייחודי ארצי `city_code:official_code` |",
            "| `match_status` | `APPROVED_FUZZY` / `APPROVED_AI` / `UNMATCHED` / `UNMATCHED_LAMAS` / `BORDER_SPILLOVER` / `NO_LAMAS_STREETS` |",
            "| `match_score` | ציון התאמת השמות (0–100, ריק כשאין התאמה) |",
            "| `ai_confidence` | רמת הביטחון של מודל ה־AI עבור שורות `APPROVED_AI` |",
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
    if MANIFEST_NAME not in names:
        names.append(MANIFEST_NAME)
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


def publish_github_release(
    manifest: Mapping[str, Any],
    out_dir: Path | str = DEFAULT_OUT_DIR,
    *,
    tag: Optional[str] = None,
    title: Optional[str] = None,
    repo: Optional[str] = None,
    target: Optional[str] = None,
    draft: bool = False,
    prerelease: bool = False,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Create or update a GitHub Release with all exported CSV assets."""
    if draft and prerelease:
        raise ValueError("Cannot mark a GitHub Release as both --draft and --prerelease")

    out_path = Path(out_dir)
    resolved_tag = tag or f"data-{datetime.now(timezone.utc).strftime('%Y-%m-%d')}"
    resolved_title = title or f"התאמות רחובות OSM ↔ למ״ס ({resolved_tag}) | OSM-LAMAS Street IDs"
    notes_repo = repo or _detect_repo_slug()
    assets = _release_assets(manifest, out_path)
    notes = build_release_notes(manifest, resolved_tag, repo=notes_repo)

    if not dry_run and not shutil.which("gh"):
        raise RuntimeError("GitHub CLI ('gh') is required to publish releases, but was not found on PATH.")

    repo_args = ["--repo", repo] if repo else []
    flag_args = (
        ["--draft"]
        if draft
        else (["--prerelease"] if prerelease else ["--latest"])
    )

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
        view_proc = subprocess.run(
            ["gh", "release", "view", resolved_tag, *repo_args],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        asset_strs = [str(p) for p in assets]
        if view_proc.returncode == 0:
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
        description="Export consolidated OSM ↔ LAMAS CSV tables and optionally publish a GitHub Release."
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
        help="Output directory for CSV/gzip/manifest artifacts (default: dist/)",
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
        "--publish-release",
        action="store_true",
        help="Create or update a GitHub Release with the exported files",
    )
    parser.add_argument("--tag", default=None, help="GitHub Release tag name")
    parser.add_argument("--title", default=None, help="GitHub Release title")
    parser.add_argument("--repo", default=None, help="GitHub repository slug (owner/name)")
    parser.add_argument("--target", default=None, help="Target branch or SHA for new tag")
    parser.add_argument("--draft", action="store_true", help="Publish release as draft")
    parser.add_argument("--prerelease", action="store_true", help="Mark release as prerelease")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview GitHub Release commands and notes without calling gh",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_cli_parser()
    args = parser.parse_args(argv)

    manifest = export_all(
        data_dir=args.data_dir,
        out_dir=args.out_dir,
        lamas_pkl=args.lamas_pkl,
        lamas_csv=args.lamas_csv,
    )
    summary = manifest["summary"]
    print(
        f"Exported {summary['matched_segments']:,} matched segments "
        f"({summary['matched_unique_streets']:,} unique streets across "
        f"{summary['settlements_with_matches']:,}/{summary['settlements_total']:,} settlements; "
        f"{summary['unmatched_lamas_streets']:,} unmatched LAMAS streets; "
        f"{summary['all_export_rows']:,} total rows) -> {args.out_dir}"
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
            title=args.title,
            repo=args.repo,
            target=args.target,
            draft=args.draft,
            prerelease=args.prerelease,
            dry_run=args.dry_run,
        )
        print(
            f"GitHub Release {release['action']}: {release['tag']} -> {release['url']}"
        )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

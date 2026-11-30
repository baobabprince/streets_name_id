#!/usr/bin/env python3
"""Build a central master table of all street-matching results, normalized to
OSM element structure.

Reads the raw per-way results in ``street_data.json`` (one row per OSM way,
which is why the same street name appears many times) and collapses them into a
single deduplicated lookup row per (settlement, normalized name, LAMAS id,
status). The collapsed OSM-way count is retained in ``osm_ways``.

Output:
    master_street_ids.csv  — UTF-8 (BOM) table, one row per distinct result.

The table is normalized to OSM element conventions (see
https://wiki.openstreetmap.org/wiki/Key:highway and the project's own
``normalization.py`` rules, mirrored here in stdlib-only code):

    settlement        locality name (Hebrew)
    settlement_code   CBS/LAMAS settlement code (ids are only unique per settlement)
    name:he           canonical Hebrew street name (abbreviations expanded,
                      duplicate "full - abbrev" forms collapsed)
    highway           road/feature type token (רחוב/שדרות/דרך/סמטא/כיכר/שביל/…)
    ref               route reference number when the name is route-like (כביש N)
    street_id         LAMAS/CBS street id (empty when unmatched)
    score             match score 0-100 (empty when unmatched)
    status            "matched" | "unmatched"
    osm_ways          number of OSM ways collapsed into this row
"""

import csv
import json
import re
import unicodedata
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SOURCE = ROOT / "street_data.json"
OUT_CSV = ROOT / "master_street_ids.csv"

CODE_RE = re.compile(r"^\d{4,}$")

# --- Mirrored from normalization.py (stdlib-only) -------------------------
STREET_PREFIX_RE = re.compile(
    r"^(?:רחוב|רח|שדרות|שדרת|שד|דרך|דר|סמטת|סמטה|סמ|משעול|שביל|"
    r"מבוא|מעלה|מעלות|רחבת|נתיב|מדרגות|מעבר(?:\s+לרחוב|\s+ל)?|שכונת)\s+"
)
NON_STREET_FEATURE_PREFIX_RE = re.compile(
    r"^\s*(כיכר|ככר|גשר|פארק|גן|טיילת|חניון|צומת|מחלף|כביש)\b"
)
# Abbreviation expansion (after punctuation removal, so geresh/period variants
# collapse to bare words first).
_ABBREVIATIONS = [
    (r"\bרח(\d+)\b", r"רחוב \1"),
    (r"\bרח\b", "רחוב"),
    (r"\bשד\b", "שדרות"),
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
_HYPHENS_RE = re.compile(r"[-–—]")
_PUNCT_RE = re.compile(r"[\"'`\.,:;!?()\[\]/]")

_HIGHWAY_MAP = {
    "רחוב": "רחוב", "רח": "רחוב",
    "שדרות": "שדרות", "שדרת": "שדרות", "שד": "שדרות",
    "דרך": "דרך", "דר": "דרך",
    "סמטת": "סמטא", "סמטה": "סמטא", "סמ": "סמטא",
    "משעול": "משעול",
    "שביל": "שביל",
    "מבוא": "מבוא",
    "מעלה": "מעלה", "מעלות": "מעלה",
    "רחבת": "רחבה",
    "נתיב": "נתיב",
    "מדרגות": "מדרגות",
    "מעבר": "מעבר", "מעבר לרחוב": "מעבר",
    "שכונת": "שכונה",
}
_FEATURE_MAP = {
    "כיכר": "כיכר", "ככר": "כיכר",
    "גשר": "גשר", "פארק": "פארק", "גן": "גן", "טיילת": "טיילת",
    "חניון": "חניון", "צומת": "צומת", "מחלף": "מחלף", "כביש": "כביש",
}


def _clean(text: str) -> str:
    """Unicode hygiene + abbreviation expansion (mirrors normalize_street_name)."""
    text = unicodedata.normalize("NFKD", text)
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    text = _HYPHENS_RE.sub(" ", text)
    text = _PUNCT_RE.sub("", text)
    for pattern, replacement in _ABBREVIATIONS:
        text = re.sub(pattern, replacement, text)
    text = re.sub(r"\s+", " ", text).strip()
    return text


def strip_street_prefix(text: str) -> str:
    prev = None
    while prev != text:
        prev = text
        text = STREET_PREFIX_RE.sub("", text).strip()
    return text


def canonical_name(raw: str) -> str:
    """Canonical Hebrew name; collapses 'full - abbrev' duplicate forms."""
    raw = (raw or "").strip()
    if " - " in raw:
        left, right = raw.split(" - ", 1)
        ln = _clean(left)
        rn = _clean(right)
        if not rn or strip_street_prefix(rn) == strip_street_prefix(ln) or rn in ln or ln in rn:
            return ln
        return (ln + " / " + rn).strip()
    return _clean(raw)


def extract_highway(raw: str) -> str:
    s = canonical_name(raw)
    m = STREET_PREFIX_RE.match(s)
    if m:
        return _HIGHWAY_MAP.get(m.group(0).strip(), m.group(0).strip())
    m = NON_STREET_FEATURE_PREFIX_RE.match(s)
    if m:
        return _FEATURE_MAP.get(m.group(1), m.group(1))
    return ""


def extract_ref(raw: str) -> str:
    s = canonical_name(raw)
    m = re.match(r"^(?:כביש|דרך)\s+(\d+)$", s)
    return m.group(1) if m else ""


def parse_settlement(raw: str):
    """Split 'באר יעקב, נפת רמלה, מחוז המרכז, 7031011, ישראל, Israel'."""
    parts = [p.strip() for p in (raw or "").split(",")]
    name = parts[0] if parts else ""
    code = next((p for p in parts if CODE_RE.match(p)), "")
    return name, code


def main() -> None:
    if not SOURCE.exists():
        raise SystemExit(f"Missing source file: {SOURCE}")

    records = json.loads(SOURCE.read_text(encoding="utf-8"))
    print(f"Loaded {len(records):,} raw rows from {SOURCE.name}")

    groups: dict[tuple, dict] = {}
    order: list[tuple] = []

    for row in records:
        settlement, code = parse_settlement(row.get("settlement", ""))
        raw_name = (row.get("street_name") or "").strip()
        name_he = canonical_name(raw_name)
        highway = extract_highway(raw_name)
        ref = extract_ref(raw_name)

        status_raw = row.get("status")
        matched = status_raw is None or status_raw == ""
        status = "matched" if matched else "unmatched"
        street_id = row.get("id")
        if street_id is None:
            street_id = ""
        score = row.get("score")
        if score is None:
            score = ""

        key = (settlement, code, name_he, str(street_id), status)
        if key not in groups:
            groups[key] = {
                "settlement": settlement,
                "settlement_code": code,
                "name:he": name_he,
                "highway": highway,
                "ref": ref,
                "street_id": street_id,
                "score": score,
                "status": status,
                "osm_ways": 0,
            }
            order.append(key)
        groups[key]["osm_ways"] += 1

    rows = [groups[k] for k in order]
    rows.sort(key=lambda r: (r["settlement"], r["name:he"], r["street_id"]))

    fieldnames = [
        "settlement",
        "settlement_code",
        "name:he",
        "highway",
        "ref",
        "street_id",
        "score",
        "status",
        "osm_ways",
    ]

    # UTF-8 with BOM so Excel renders Hebrew correctly.
    with OUT_CSV.open("w", encoding="utf-8-sig", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for r in rows:
            writer.writerow(r)

    matched = sum(1 for r in rows if r["status"] == "matched")
    unmatched = sum(1 for r in rows if r["status"] == "unmatched")
    settlements = len({r["settlement"] for r in rows})
    highways = len({r["highway"] for r in rows if r["highway"]})
    size_kb = OUT_CSV.stat().st_size / 1024
    print(f"Wrote {len(rows):,} deduplicated rows -> {OUT_CSV.name} ({size_kb:.1f} KB)")
    print(f"  settlements : {settlements}")
    print(f"  matched     : {matched:,}")
    print(f"  unmatched   : {unmatched:,}")
    print(f"  highway types: {highways}")


if __name__ == "__main__":
    main()

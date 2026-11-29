#!/usr/bin/env python3
"""Build a central master table of all street-matching results.

Reads the raw per-way results in ``street_data.json`` (one row per OSM way,
which is why the same street name appears many times) and collapses them into a
single deduplicated lookup row per (settlement, street name, LAMAS id, status).
The collapsed OSM-way count is retained in ``osm_ways`` so no information is
lost.

Output:
    master_street_ids.csv  — UTF-8 (BOM) table, one row per distinct result.

Columns:
    settlement        locality name (Hebrew)
    settlement_code   CBS/LAMAS settlement code (ids are only unique per settlement)
    street_name       OSM street name
    street_id         LAMAS/CBS street id (empty when unmatched)
    score             match score 0-100 (empty when unmatched)
    status            "matched" | "unmatched"
    osm_ways          number of OSM ways collapsed into this row
    source_file       origin HTML page
"""

import csv
import json
import re
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SOURCE = ROOT / "street_data.json"
OUT_CSV = ROOT / "master_street_ids.csv"

CODE_RE = re.compile(r"^\d{4,}$")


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

    # key -> aggregation
    groups: dict[tuple, dict] = {}
    order: list[tuple] = []

    for row in records:
        name, code = parse_settlement(row.get("settlement", ""))
        street = (row.get("street_name") or "").strip()
        status_raw = row.get("status")
        matched = status_raw is None or status_raw == ""
        status = "matched" if matched else "unmatched"
        street_id = row.get("id")
        if street_id is None:
            street_id = ""
        score = row.get("score")
        if score is None:
            score = ""

        key = (name, code, street, str(street_id), status)
        if key not in groups:
            groups[key] = {
                "settlement": name,
                "settlement_code": code,
                "street_name": street,
                "street_id": street_id,
                "score": score,
                "status": status,
                "osm_ways": 0,
                "source_file": row.get("source_file", ""),
            }
            order.append(key)
        groups[key]["osm_ways"] += 1

    rows = [groups[k] for k in order]
    # Sort: settlement, then street name, then id for stable, scannable output.
    rows.sort(key=lambda r: (r["settlement"], r["street_name"], r["street_id"]))

    fieldnames = [
        "settlement",
        "settlement_code",
        "street_name",
        "street_id",
        "score",
        "status",
        "osm_ways",
        "source_file",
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
    size_kb = OUT_CSV.stat().st_size / 1024
    print(f"Wrote {len(rows):,} deduplicated rows -> {OUT_CSV.name} ({size_kb:.1f} KB)")
    print(f"  settlements : {settlements}")
    print(f"  matched     : {matched:,}")
    print(f"  unmatched   : {unmatched:,}")


if __name__ == "__main__":
    main()

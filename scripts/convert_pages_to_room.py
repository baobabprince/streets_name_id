"""Re-render existing settlement pages in the comparison-room layout.

No matching is re-run and nothing is downloaded: the results already stored in
each ``HTML/*_roads.html`` page (``#page-meta``, ``#street-records``, street
geometry and the unmatched-LAMAS list) are read back and rendered with
``settlement_template.html``. Use it after changing the template or the shared
room assets, or to upgrade pages produced by the earlier SVG generator.

Supported inputs:
* earlier SVG pages: geometry is recovered from the SVG coordinates and the
  page's rounded ITM centre, so positions are approximate (about one metre);
* comparison-room pages: re-rendered from their embedded data (idempotent).

Single-street pages (``generate_single_street_pages.py``) are left untouched.

    python scripts/convert_pages_to_room.py            # all pages
    python scripts/convert_pages_to_room.py "פתח תקווה" # selected settlements
"""
from __future__ import annotations

import argparse
import json
import sys
from html.parser import HTMLParser
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from settlement_page import GEOMETRY_ENCODING, decode_line, render_page  # noqa: E402

HTML_DIR = ROOT / "HTML"
SVG_NOTE = "המיקום שוחזר מקואורדינטות העמוד הקודם; דיוק בקירוב של מטר."
MISSING_HEADING = "רחובות למ״ס ללא התאמה"


class PageData(HTMLParser):
    """Collect embedded JSON blocks, SVG paths and the unmatched-LAMAS list."""

    SCRIPTS = {"page-meta", "street-records", "room-data"}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.scripts: dict[str, str] = {}
        self.paths: list[tuple[int, str]] = []
        self.extent = None
        self.missing: list[str] = []
        self._script = None
        self._in_list = False
        self._heading = ""
        self._in_heading = False
        self._link = None

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "script" and attrs.get("id") in self.SCRIPTS:
            self._script = attrs["id"]
            self.scripts[self._script] = ""
        elif tag == "svg" and attrs.get("id") == "street-map" and attrs.get("viewbox"):
            self.extent = [float(v) for v in attrs["viewbox"].split()]
        elif tag == "path" and "street-path" in (attrs.get("class") or "").split():
            if attrs.get("data-rec") is not None and attrs.get("d"):
                self.paths.append((int(attrs["data-rec"]), attrs["d"]))
        elif tag == "div" and attrs.get("class") == "unmatched-list":
            self._in_list, self._heading = True, ""
        elif self._in_list and tag == "h3":
            self._in_heading = True
        elif self._in_list and tag == "a":
            self._link = ""

    def handle_data(self, data):
        if self._script:
            self.scripts[self._script] += data
        elif self._link is not None:
            self._link += data
        elif self._in_heading:
            self._heading += data

    def handle_endtag(self, tag):
        if tag == "script":
            self._script = None
        elif tag == "h3":
            self._in_heading = False
        elif tag == "a" and self._link is not None:
            if self._heading.strip().startswith(MISSING_HEADING):
                self.missing.append(self._link.strip())
            self._link = None
        elif tag == "div" and self._in_list and self._link is None:
            self._in_list = False


def _svg_geometry(page: PageData, meta: dict, size: int) -> list:
    from pyproj import Transformer

    geometry = [[] for _ in range(size)]
    if not page.paths or not page.extent or not meta.get("govmap"):
        return geometry
    _, _, width, height = page.extent
    cx, cy = Transformer.from_crs(2039, 3857, always_xy=True).transform(
        meta["govmap"]["x"], meta["govmap"]["y"]
    )
    left, top = cx - width / 2, cy + height / 2
    to_wgs = Transformer.from_crs(3857, 4326, always_xy=True)
    for rec_id, path in page.paths:
        xs, ys = [], []
        for pair in path.removeprefix("M ").split(" L "):
            x, y = pair.split(",")
            xs.append(left + float(x))
            ys.append(top - float(y))
        lons, lats = to_wgs.transform(xs, ys)
        if 0 <= rec_id < size:
            geometry[rec_id].append(list(zip(lats, lons)))
    return geometry


def _load_lamas_by_city() -> tuple[dict[str, dict[str, str]], dict[str, dict[str, list[str]]]]:
    """Build per-city {id: primary_name} and {id: sorted_aliases} maps from cached LAMAS."""
    try:
        import pandas as pd

        from data_loader import load_or_fetch_LAMAS
        from generate_html import _clean_id
        from normalization import _is_official_mask
        from settlement_names import canonical_key

        lamas_df = load_or_fetch_LAMAS()
    except Exception:
        return {}, {}
    official_mask = _is_official_mask(lamas_df)
    official_flags = (
        official_mask.tolist() if official_mask is not None else [False] * len(lamas_df)
    )
    alias_sets: dict[str, dict[str, set[str]]] = {}
    official_sets: dict[str, dict[str, set[str]]] = {}
    for city, lid, name, is_off in zip(
        lamas_df["city"], lamas_df["LAMAS_id"], lamas_df["LAMAS_name"], official_flags
    ):
        ck = canonical_key(city)
        cid = _clean_id(lid)
        cname = str(name).strip() if pd.notna(name) else ""
        if ck and cid and cname:
            alias_sets.setdefault(ck, {}).setdefault(cid, set()).add(cname)
            if is_off:
                official_sets.setdefault(ck, {}).setdefault(cid, set()).add(cname)
    names_by_city: dict[str, dict[str, str]] = {}
    aliases_by_city: dict[str, dict[str, list[str]]] = {}
    for ck, id_map in alias_sets.items():
        city_officials = official_sets.get(ck, {})
        city_aliases: dict[str, list[str]] = {}
        for cid, s in id_map.items():
            if official_mask is not None:
                offs = sorted(city_officials.get(cid, set()))
                syns = sorted(s - set(offs))
                city_aliases[cid] = offs + syns
            else:
                city_aliases[cid] = sorted(s)
        aliases_by_city[ck] = city_aliases
        names_by_city[ck] = {cid: names[0] for cid, names in city_aliases.items() if names}
    return names_by_city, aliases_by_city


def _backfill_from_csv(
    path: Path,
    place: str,
    records: list,
    lamas_names_by_id: dict[str, str] | None = None,
    lamas_aliases_by_id: dict[str, list[str]] | None = None,
) -> tuple[list | None, list | None]:
    """Recover per-record OSM IDs and match procedure metadata from CSV without re-running."""
    import pandas as pd

    from data_loader import safe_place_name
    from generate_html import _clean, _clean_id, _collect_records

    candidates = [
        ROOT / "data" / f"diagnostic_report_{path.stem.removesuffix('_roads')}.csv",
        ROOT / "data" / f"diagnostic_report_{safe_place_name(place)}.csv",
    ]
    report_path = next((p for p in candidates if p.exists()), None)
    if report_path is None:
        return None, None
    df = pd.read_csv(report_path, dtype=str).fillna("")
    if df.empty or "osm_id" not in df.columns:
        return None, None
    # Drop geometry column if present so _collect_records stays fast and text-only.
    if "geometry" in df.columns:
        df = df.drop(columns=["geometry"])
    lookup = dict(lamas_names_by_id or {})
    if "final_LAMAS_id" in df.columns and "LAMAS_name" in df.columns:
        for lid, lname in zip(df["final_LAMAS_id"], df["LAMAS_name"]):
            cid = _clean_id(lid)
            cname = _clean(lname)
            if cid and cname and cid not in lookup:
                lookup[cid] = cname
    csv_records, _, _, csv_osm_ids, csv_match_info = _collect_records(
        df,
        lamas_names_by_id=lookup,
        lamas_aliases_by_id=lamas_aliases_by_id,
    )
    by_sig = {
        (_clean(r[0]), _clean(r[1]), _clean(r[2]), _clean(r[3]), _clean(r[5])): (ids, info)
        for r, ids, info in zip(csv_records, csv_osm_ids, csv_match_info)
    }
    matched_ids = []
    matched_info = []
    for r in records:
        ids, info = by_sig.get(
            (_clean(r[0]), _clean(r[1]), _clean(r[2]), _clean(r[3]), _clean(r[5])),
            ([], []),
        )
        matched_ids.append(ids)
        matched_info.append(info)
    return (
        matched_ids if any(matched_ids) else None,
        matched_info if any(matched_info) else None,
    )


def _backfill_osm_ids_from_csv(path: Path, place: str, records: list) -> list | None:
    """Backward-compatible wrapper returning only backfilled OSM IDs."""
    osm_ids, _ = _backfill_from_csv(path, place, records)
    return osm_ids


def _reclassify_unmatched_infrastructure(records: list, match_info: list | None) -> int:
    """Issue #47 policy: unmatched infrastructure is not "unmatched".

    A stored record whose status is ``unmatched`` but whose street name denotes
    non-addressable infrastructure (a roundabout/square כיכר/ככר, a security
    road כביש/דרך/ציר ביטחון, a perimeter path השביל ההיקפי, a military road)
    is re-labelled ``non-addressable`` so it leaves the unmatched count and
    gets its own view.  Matched records are never touched.  Returns the number
    of reclassified records.
    """
    from diagnostics import _is_infrastructure_name
    from normalization import normalize_street_name

    def is_infrastructure(name) -> bool:
        text = str(name or "").strip()
        if not text:
            return False
        if _is_infrastructure_name(text):
            return True
        normalized = normalize_street_name(text)
        return bool(normalized) and normalized != text and _is_infrastructure_name(normalized)

    moved = 0
    for index, record in enumerate(records):
        if record[0] != "unmatched":
            continue
        info = match_info[index] if match_info and index < len(match_info) else []
        candidates = [record[1], *(info[:2] if isinstance(info, list) else [])]
        if any(is_infrastructure(name) for name in candidates):
            record[0] = "non-addressable"
            moved += 1
    return moved


def _refresh_match_pct(meta: dict) -> None:
    """Recompute ``match_pct`` from the embedded diagnostics, if present.

    Coverage excludes border spillovers and non-addressable infrastructure,
    exactly like the pipeline and the dashboard do.  Runs on every render so
    pages reclassified in an earlier run also pick up the corrected formula.
    """
    diagnostics = meta.get("diagnostics")
    if not isinstance(diagnostics, dict):
        return
    total = diagnostics.get("total_osm_streets")
    if not isinstance(total, (int, float)):
        return
    matched = int(diagnostics.get("total_matched") or 0)
    effective = max(
        int(total)
        - int(diagnostics.get("border_spillover_osm_streets") or 0)
        - int(diagnostics.get("non_addressable_osm_streets") or 0),
        matched,
    )
    if effective:
        meta["match_pct"] = round(100.0 * matched / effective, 1)


def _apply_reclassification_to_meta(meta: dict, moved: int) -> None:
    """Shift ``moved`` streets from the unmatched counts to non-addressable."""
    counts = meta.get("counts")
    if isinstance(counts, dict) and "unmatched" in counts:
        counts["unmatched"] = max(int(counts["unmatched"] or 0) - moved, 0)
        counts["non-addressable"] = int(counts.get("non-addressable") or 0) + moved
    diagnostics = meta.get("diagnostics")
    if isinstance(diagnostics, dict) and isinstance(
        diagnostics.get("unmatched_osm_streets"), (int, float)
    ):
        diagnostics["unmatched_osm_streets"] = max(
            int(diagnostics["unmatched_osm_streets"]) - moved, 0
        )
        diagnostics["non_addressable_osm_streets"] = int(
            diagnostics.get("non_addressable_osm_streets") or 0
        ) + moved


def convert(
    path: Path,
    backfill_osm_ids: bool = False,
    lamas_names_by_city: dict[str, dict[str, str]] | None = None,
    lamas_aliases_by_city: dict[str, dict[str, list[str]]] | None = None,
) -> str | None:
    """Return the new HTML for ``path``, or None if it is not a results page."""
    page = PageData()
    page.feed(path.read_text(encoding="utf-8"))
    if "page-meta" not in page.scripts or "street-records" not in page.scripts:
        return None
    meta = json.loads(page.scripts["page-meta"])
    if meta.get("single_street"):
        return None
    records = json.loads(page.scripts["street-records"])
    diagnostics = meta.get("diagnostics") or {}
    place = meta.get("place") or path.stem.removesuffix("_roads").replace("_", " ")

    osm_ids = None
    match_info = None
    if "room-data" in page.scripts:
        room = json.loads(page.scripts["room-data"])
        geometry = room.get("geometry") or [[] for _ in records]
        if room.get("geometryEncoding") == GEOMETRY_ENCODING:
            geometry = [[decode_line(line) for line in lines] for lines in geometry]
        raw_osm_ids = room.get("osmIds")
        if isinstance(raw_osm_ids, list) and len(raw_osm_ids) == len(records):
            osm_ids = raw_osm_ids
        raw_match_info = room.get("matchInfo")
        if isinstance(raw_match_info, list) and len(raw_match_info) == len(records):
            match_info = raw_match_info
        missing = room.get("missingOfficial") or []
        missing_total = room.get("missingOfficialTotal")
        note = room.get("geometryNote", "")
    else:
        geometry = _svg_geometry(page, meta, len(records))
        missing = list(page.missing)
        missing_total = diagnostics.get("unmatched_lamas_count")
        note = SVG_NOTE if any(geometry) else ""

    if backfill_osm_ids:
        lamas_for_city = None
        aliases_for_city = None
        if lamas_names_by_city or lamas_aliases_by_city:
            from settlement_names import canonical_key

            ck = canonical_key(place)
            lamas_for_city = (lamas_names_by_city or {}).get(ck)
            aliases_for_city = (lamas_aliases_by_city or {}).get(ck)
        csv_osm_ids, csv_match_info = _backfill_from_csv(
            path,
            place,
            records,
            lamas_names_by_id=lamas_for_city,
            lamas_aliases_by_id=aliases_for_city,
        )
        if osm_ids is None:
            osm_ids = csv_osm_ids
        if csv_match_info is not None:
            match_info = csv_match_info

    moved = _reclassify_unmatched_infrastructure(records, match_info)
    if moved:
        _apply_reclassification_to_meta(meta, moved)
    _refresh_match_pct(meta)

    return render_page(
        place=place,
        meta=meta,
        records=records,
        geometry=geometry,
        osm_ids=osm_ids,
        match_info=match_info,
        missing_official=missing,
        missing_official_total=missing_total,
        geometry_note=note,
        # Keep the recorded creation time: the results are unchanged.
        provenance=meta.get("provenance"),
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("names", nargs="*", help="settlement names (default: every page)")
    parser.add_argument("--html-dir", type=Path, default=HTML_DIR)
    parser.add_argument(
        "--backfill-osm-ids",
        action="store_true",
        help="fill missing room-data.osmIds and refresh matchInfo from matching data/diagnostic_report_*.csv files",
    )
    args = parser.parse_args(argv)

    if args.names:
        from data_loader import safe_place_name

        paths = [args.html_dir / f"{safe_place_name(name)}_roads.html" for name in args.names]
    else:
        paths = sorted(args.html_dir.glob("*.html"))
    lamas_names_by_city, lamas_aliases_by_city = (
        _load_lamas_by_city() if args.backfill_osm_ids else (None, None)
    )
    upgraded = refreshed = unchanged = skipped = 0
    for path in paths:
        if not path.exists():
            print(f"missing: {path}", file=sys.stderr)
            skipped += 1
            continue
        before = path.read_text(encoding="utf-8")
        html = convert(
            path,
            backfill_osm_ids=args.backfill_osm_ids,
            lamas_names_by_city=lamas_names_by_city,
            lamas_aliases_by_city=lamas_aliases_by_city,
        )
        if html is None:
            skipped += 1
            continue
        if html == before:
            unchanged += 1
            continue
        path.write_text(html, encoding="utf-8")
        if 'id="room-data"' in before:
            refreshed += 1
        else:
            upgraded += 1
    print(f"Pages in {args.html_dir.resolve()}:")
    print(f"  upgraded from the earlier layout: {upgraded}")
    print(f"  already comparison-room, re-rendered with changes: {refreshed}")
    print(f"  already comparison-room, up to date (not rewritten): {unchanged}")
    print(f"  skipped (single-street / not a results page / missing): {skipped}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

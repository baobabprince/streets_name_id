"""
Settlement results page for one settlement.

The pipeline calls :func:`create_html_from_gdf` with the diagnostic
GeoDataFrame. Each OSM street name becomes one compact record (status, names,
final ID, score, AI fields); its geometry is stored in WGS84 for the Leaflet
map. The page layout and UI live in ``settlement_template.html`` and
``assets/room.{js,css}`` (see ``settlement_page.py``).
"""

import hashlib
import json
import os
import re
import sys

import geopandas as gpd
import pandas as pd
from shapely.geometry import LineString, MultiLineString

from data_loader import safe_place_name as _safe_place_name
from diagnostics import (
    NON_ADDRESSABLE_HIGHWAY_TYPES,
    _highway_tags,
    _is_infrastructure_name,
)
from provenance import page_provenance
from settlement_page import render_page

GEOMETRY_NOTE = "מיקום הרחובות מנתוני OSM, בדיוק של כמטר."


def display_place_name(value: str) -> str:
    """Strip the Nominatim suffix that leaks into page titles."""
    return re.sub(r",\s*Israel\s*$", "", _clean(value), flags=re.I).strip()


def _clean(value):
    """Return a stripped string, or '' for missing values."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    text = str(value).strip()
    if text.lower() in {"none", "nan", "<na>", "nat"}:
        return ""
    return text


def _clean_id(value) -> str:
    """Return a normalized ID string without trailing '.0'."""
    text = _clean(value)
    if text.endswith(".0") and text[:-2].isdigit():
        return text[:-2]
    return text


def _score_value(value):
    try:
        return None if pd.isna(value) else float(value)
    except (TypeError, ValueError):
        return None


def _record_key(osm_name, lamas_name, lamas_id, status, ai_id):
    raw = "\u0001".join([osm_name, lamas_name, lamas_id, status, ai_id])
    # Readable prefix + stable hash keeps the DOM attribute short.
    return f"{status[:4]}-{hashlib.sha1(raw.encode('utf-8')).hexdigest()[:10]}"


def _row_is_infrastructure(row) -> bool:
    """True when the row's street name denotes non-addressable infrastructure.

    Matches the name-based rule of ``diagnostics._non_addressable_osm_names``:
    a roundabout/square (כיכר/ככר, دوار/الدوار), a security road
    (כביש/דרך/ציר ביטחון), a perimeter path (שביל היקפי) or a military road.
    Checked on both the display and the normalized name.
    """
    from normalization import normalize_street_name

    candidates = (
        _clean(row.get("osm_name")),
        _clean(row.get("normalized_name")),
        _clean(row.get("osm_name_normalized")),
        _clean(row.get("osm_name_original")),
    )
    for candidate in candidates:
        if not candidate:
            continue
        if _is_infrastructure_name(candidate):
            return True
        normalized = normalize_street_name(candidate)
        if normalized and normalized != candidate and _is_infrastructure_name(normalized):
            return True
    return False


def _street_status(row) -> str:
    """Display status of a named OSM street in a diagnostic row."""
    is_matched = bool(_clean(row.get("final_LAMAS_id")))
    mapping_status = _clean(row.get("mapping_status"))
    best_score = _score_value(row.get("best_score"))

    if mapping_status == "GEOGRAPHIC_REVIEW":
        return "geo-review"
    if mapping_status in ("APPROVED_AI", "AI_PROPOSED"):
        return "ai"
    if mapping_status == "BORDER_SPILLOVER":
        return "border-spillover"
    if is_matched:
        if best_score is not None and best_score < 100:
            return "partial"
        return "perfect"
    # Issue #47: infrastructure that failed matching (roundabouts, security
    # roads, perimeter paths, military roads) is reported separately, not as
    # an unmatched street.  Matched infrastructure keeps its approved status.
    if _row_is_infrastructure(row):
        return "non-addressable"
    return "unmatched"


def _geometry_lines(geom):
    if geom is None or geom.is_empty:
        return []
    if isinstance(geom, LineString):
        return [geom]
    if isinstance(geom, MultiLineString):
        return list(geom.geoms)
    return []


def _govmap_center(gdf):
    """Centre of the rendered extent in ITM (EPSG:2039) for GovMap links."""
    try:
        minx, miny, maxx, maxy = gdf.total_bounds
        source_crs = gdf.crs or "EPSG:3857"
        if getattr(source_crs, "is_geographic", False):
            source_crs = "EPSG:4326"
        from pyproj import Transformer

        transformer = Transformer.from_crs(source_crs, "EPSG:2039", always_xy=True)
        x, y = transformer.transform((minx + maxx) / 2, (miny + maxy) / 2)
        if x != x or y != y:  # NaN
            return None
        return {"x": int(round(x)), "y": int(round(y))}
    except Exception:
        return None


def _page_meta(gdf, place_name, diagnostics, counts, match_pct, provenance=None):
    """Small JSON summary embedded in the page (and reused by the dashboard)."""
    diag = {}
    if diagnostics:
        for key in (
            "total_osm_streets",
            "total_lamas_streets",
            "confident_matches",
            "ai_proposed_matches",
            "geographic_review_matches",
            "total_matched",
            "unmatched_osm_streets",
            "non_addressable_osm_streets",
            "border_spillover_osm_streets",
            "unmatched_lamas_count",
        ):
            value = diagnostics.get(key)
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                diag[key] = value
    payload = {
        "place": place_name,
        "match_pct": round(match_pct, 1),
        "total_segments": int(len(gdf)),
        "counts": counts,
        "diagnostics": diag,
    }
    center = _govmap_center(gdf)
    if center:
        payload["govmap"] = center
    if provenance:
        payload["provenance"] = provenance
    return payload


def _has_geometry(gdf) -> bool:
    return (
        isinstance(gdf, gpd.GeoDataFrame)
        and gdf.geometry.name in gdf.columns
        and bool(gdf.geometry.notna().any())
    )


def _with_crs(gdf):
    """Return ``gdf`` with a CRS; unlabelled frames are inferred from bounds."""
    if getattr(gdf, "crs", None) is not None:
        return gdf
    minx, miny, maxx, maxy = gdf.total_bounds
    geographic = all(abs(v) <= 180 for v in (minx, miny, maxx, maxy))
    return gdf.set_crs(epsg=4326 if geographic else 3857)


def _compact_ai_method(value: str) -> str:
    text = _clean(value)
    if not text:
        return ""
    if text.startswith("openrouter:"):
        return "or"
    if text == "local_laya":
        return "laya"
    return text


def _compact_ai_reason(value: str) -> str:
    text = _clean(value)
    if not text:
        return ""
    filtered = re.search(r"(?:\[)?filtered:\s*([^\]]+)", text)
    if filtered:
        return f"filtered:{filtered.group(1).strip()}"
    if "selected no_match" in text:
        return "no_match"
    if "ID outside the city LAMAS list" in text:
        return "outside_city"
    if re.search(r"selected s_\d+", text):
        return ""
    return text[:120]


def _find_matching_lamas_alias(
    osm_name: str,
    orig_name: str,
    primary_lamas_name: str,
    aliases: list[str] | tuple[str, ...],
) -> str:
    """Return the official LAMAS alias that best explains a match if better than primary."""
    alt_aliases = [
        _clean(a) for a in aliases if _clean(a) and _clean(a) != primary_lamas_name
    ]
    if not alt_aliases:
        return ""

    from rapidfuzz import fuzz
    from normalization import normalize_street_name, strip_street_prefix

    def _sim(target: str) -> float:
        t_norm = normalize_street_name(target) or _clean(target)
        t_core = strip_street_prefix(t_norm) or t_norm
        t_toks = tuple(sorted(t_core.split()))
        best = 0.0
        for q_raw in (osm_name, orig_name):
            if not q_raw:
                continue
            q_norm = normalize_street_name(q_raw) or q_raw
            q_core = strip_street_prefix(q_norm) or q_norm
            if q_norm == t_norm:
                return 102.0
            if q_core == t_core and t_core:
                best = max(best, 101.0)
                continue
            if t_toks and len(t_toks) >= 2 and tuple(sorted(q_core.split())) == t_toks:
                best = max(best, 100.5)
                continue
            full = (
                0.3 * fuzz.ratio(q_norm, t_norm)
                + 0.3 * fuzz.token_sort_ratio(q_norm, t_norm)
                + 0.4 * fuzz.token_set_ratio(q_norm, t_norm)
            )
            core = (
                0.3 * fuzz.ratio(q_core, t_core)
                + 0.3 * fuzz.token_sort_ratio(q_core, t_core)
                + 0.4 * fuzz.token_set_ratio(q_core, t_core)
            )
            best = max(best, full, core)
        return best

    primary_score = _sim(primary_lamas_name) if primary_lamas_name else 0.0
    best_alias = ""
    best_score = primary_score
    for alias in alt_aliases:
        sc = _sim(alias)
        if sc > best_score + 0.4:
            best_score = sc
            best_alias = alias
    return best_alias


def _collect_records(
    gdf,
    lamas_names_by_id: dict | None = None,
    lamas_aliases_by_id: dict | None = None,
):
    """Collect per-street records, WGS84 lines, unique OSM IDs, procedure metadata, and status counts."""
    counts = {
        "perfect": 0,
        "partial": 0,
        "ai": 0,
        "geo-review": 0,
        "unmatched": 0,
        "border-spillover": 0,
        "unnamed": 0,
    }
    records, geometry, osm_ids, match_info, record_index = [], [], [], [], {}
    osm_id_seen = []
    highway_seen = []
    has_geometry = _has_geometry(gdf)
    if has_geometry:
        gdf = _with_crs(gdf).to_crs(epsg=4326)

    for _, row in gdf.iterrows():
        osm_name = _clean(row.get("osm_name"))
        lamas_name = _clean(row.get("best_LAMAS_name"))
        final_lamas_id = _clean(row.get("final_LAMAS_id"))
        mapping_status = _clean(row.get("mapping_status"))
        best_score = _score_value(row.get("best_score"))
        is_ai = mapping_status in ("APPROVED_AI", "AI_PROPOSED")
        raw_ai_id = _clean(row.get("ai_suggested_LAMAS_id"))
        ai_suggestion = raw_ai_id if is_ai else ""
        ai_confidence = _score_value(row.get("ai_confidence")) if is_ai else None
        status = _street_status(row) if osm_name else "unnamed"

        key = _record_key(osm_name, lamas_name, final_lamas_id, status, ai_suggestion)
        rec_id = record_index.get(key)
        if rec_id is None:
            rec_id = len(records)
            record_index[key] = rec_id
            distance = _score_value(row.get("geographic_distance_m"))
            records.append(
                [
                    status,
                    osm_name,
                    lamas_name,
                    final_lamas_id,
                    "" if best_score is None else round(best_score, 1),
                    ai_suggestion,
                    "" if ai_confidence is None else round(ai_confidence, 3),
                    _clean(row.get("geographic_validation")),
                    "" if distance is None else round(distance, 1),
                ]
            )
            geometry.append([])
            osm_ids.append([])
            osm_id_seen.append(set())
            highway_seen.append(set())

            orig_name = _clean(row.get("osm_name_original"))
            norm_name = _clean(row.get("normalized_name")) or _clean(row.get("osm_name_normalized"))
            ai_method = _compact_ai_method(row.get("ai_method"))
            ai_reason = _compact_ai_reason(row.get("ai_reasoning"))
            raw_ai_conf = _score_value(row.get("ai_confidence"))
            ai_cand_name = ""
            cand_id = _clean_id(raw_ai_id)
            if cand_id and lamas_names_by_id and cand_id in lamas_names_by_id:
                cand_nm = _clean(lamas_names_by_id[cand_id])
                if cand_nm and (cand_nm != lamas_name or status == "unmatched"):
                    ai_cand_name = cand_nm

            matched_alias = ""
            final_id_clean = _clean_id(final_lamas_id)
            if final_id_clean and lamas_name and lamas_aliases_by_id:
                aliases = lamas_aliases_by_id.get(final_id_clean) or []
                if len(aliases) > 1:
                    matched_alias = _find_matching_lamas_alias(
                        osm_name, orig_name, lamas_name, aliases
                    )

            sp_city = _clean(row.get("spillover_city"))
            sp_id = _clean_id(row.get("spillover_LAMAS_id"))
            sp_name = _clean(row.get("spillover_LAMAS_name"))
            sp_pct = _score_value(row.get("spillover_in_city_pct"))
            spillover_meta = (
                [sp_city, sp_id, sp_name, "" if sp_pct is None else round(sp_pct, 1)]
                if status == "border-spillover" and sp_city
                else ""
            )

            info = [
                orig_name if orig_name and orig_name != osm_name else "",
                norm_name if norm_name and norm_name != osm_name else "",
                ai_method,
                ai_reason,
                ai_cand_name,
                "" if (is_ai or raw_ai_conf is None) else round(raw_ai_conf, 3),
                matched_alias,
                spillover_meta,
            ]
            while info and info[-1] == "":
                info.pop()
            match_info.append(info)
            counts[status] = counts.get(status, 0) + 1

        raw_osm_id = _clean(row.get("osm_id"))
        if raw_osm_id and raw_osm_id not in osm_id_seen[rec_id]:
            osm_id_seen[rec_id].add(raw_osm_id)
            osm_ids[rec_id].append(raw_osm_id)

        highway_seen[rec_id].update(_highway_tags(row.get("highway")))

        if has_geometry:
            for line in _geometry_lines(row.get("geometry")):
                geometry[rec_id].append([(lat, lon) for lon, lat, *_ in line.coords])

    # Streets whose every segment is a non-addressable OSM way type (path,
    # service road, roundabout, military road, ...) mirror the highway-based
    # rule of diagnostics: when such a street failed matching it is reported
    # as non-addressable, not unmatched.
    for rec_id, tags in enumerate(highway_seen):
        if (
            records[rec_id][0] == "unmatched"
            and tags
            and tags <= NON_ADDRESSABLE_HIGHWAY_TYPES
        ):
            records[rec_id][0] = "non-addressable"
            counts["unmatched"] -= 1
            counts["non-addressable"] = counts.get("non-addressable", 0) + 1
    return records, geometry, counts, osm_ids, match_info


def build_records(gdf):
    """Compact per-street records, their WGS84 lines and status counts."""
    records, geometry, counts, _, _ = _collect_records(gdf)
    return records, geometry, counts


def create_html_from_gdf(
    gdf: gpd.GeoDataFrame,
    place_name: str,
    diagnostics: dict = None,
    provenance: dict | None = None,
    lamas_names_by_id: dict | None = None,
    lamas_aliases_by_id: dict | None = None,
):
    """Render one settlement page to ``HTML/<name>_roads.html``.

    ``provenance`` describes the OSM/LAMAS inputs (see ``provenance.py``); the
    page creation time is stamped here, when the file is written.
    """
    place_name = display_place_name(place_name)
    if gdf.empty:
        print("Input GeoDataFrame is empty. No HTML will be generated.")
        return

    records, geometry, counts, osm_ids, match_info = _collect_records(
        gdf,
        lamas_names_by_id=lamas_names_by_id,
        lamas_aliases_by_id=lamas_aliases_by_id,
    )
    diagnostics = diagnostics or {}
    total_osm = diagnostics.get("total_osm_streets") or 0
    spillover_osm = diagnostics.get("border_spillover_osm_streets") or 0
    non_addressable_osm = diagnostics.get("non_addressable_osm_streets") or 0
    total_matched = diagnostics.get("total_matched") or 0
    effective_osm = max(total_osm - spillover_osm - non_addressable_osm, total_matched)
    match_pct = round(100.0 * total_matched / effective_osm, 1) if effective_osm else 0.0

    page_provenance_block = page_provenance(provenance)
    has_geometry = _has_geometry(gdf)
    meta = _page_meta(
        _with_crs(gdf) if has_geometry else gdf.iloc[0:0],
        place_name,
        diagnostics,
        counts,
        match_pct,
        page_provenance_block,
    )
    meta["total_segments"] = int(len(gdf))
    html_content = render_page(
        place=place_name,
        meta=meta,
        records=records,
        geometry=geometry,
        osm_ids=osm_ids if any(osm_ids) else None,
        match_info=match_info if any(match_info) else None,
        missing_official=list(diagnostics.get("unmatched_lamas_street_names") or []),
        missing_official_total=diagnostics.get("unmatched_lamas_count"),
        geometry_note=GEOMETRY_NOTE if has_geometry else "",
        provenance=page_provenance_block,
    )

    safe_name = _safe_place_name(place_name)
    output_dir = "HTML"
    os.makedirs(output_dir, exist_ok=True)
    output_filename = f"{output_dir}/{safe_name}_roads.html"
    try:
        with open(output_filename, "w", encoding="utf-8") as f:
            f.write(html_content)
        print(f"Successfully generated HTML file: {output_filename}")
    except IOError as e:
        print(f"Error writing HTML file: {e}")
    return output_filename


def _previous_page_context(path: str) -> tuple[dict, dict | None, list]:
    """Diagnostics, source provenance and unmatched LAMAS names of an existing page.

    ``generate_html.py <name>`` only has the diagnostic CSV; reusing what the
    last pipeline run recorded keeps totals and source dates instead of
    showing them as unknown.
    """
    if not os.path.exists(path):
        return {}, None, []
    raw = open(path, encoding="utf-8").read()

    def block(name):
        match = re.search(rf'<script id="{name}" type="application/json">(.*?)</script>', raw, re.S)
        try:
            return json.loads(match.group(1)) if match else {}
        except ValueError:
            return {}

    meta, room = block("page-meta"), block("room-data")
    diagnostics = dict(meta.get("diagnostics") or {})
    sources = {k: v for k, v in (meta.get("provenance") or {}).items() if k in ("osm", "lamas")}
    missing = list(room.get("missingOfficial") or [])
    if missing:
        diagnostics["unmatched_lamas_street_names"] = missing
    return diagnostics, sources or None, missing


def main():
    if len(sys.argv) < 2:
        print('Usage: python generate_html.py "<City Name>"')
        sys.exit(1)
    place_name = sys.argv[1]
    print(f"--- Generating settlement page for {place_name} ---")
    try:
        safe_name = _safe_place_name(place_name)
        report_path = f"data/diagnostic_report_{safe_name}.csv"
        if not os.path.exists(report_path):
            print(f"Diagnostic report not found at {report_path}")
            print(f'Please run the pipeline first: python pipeline.py "{place_name}"')
            return
        print(f"Loading diagnostic data from {report_path}")
        try:
            df = pd.read_csv(report_path, encoding="utf-8")
            from shapely import wkt

            if "geometry" in df.columns and df["geometry"].notna().any():
                df["geometry"] = df["geometry"].apply(
                    lambda value: wkt.loads(value) if isinstance(value, str) else None
                )
                gdf = gpd.GeoDataFrame(df, geometry="geometry", crs="EPSG:4326")
            else:
                gdf = df
        except Exception as e:
            print(f"Error reading geometry from CSV: {e}")
            gdf = pd.read_csv(report_path, encoding="utf-8")
        if not _has_geometry(gdf):
            osm_cache = f"data/osm_data_{safe_name}.pkl"
            if os.path.exists(osm_cache) and "osm_id" in gdf.columns:
                osm_gdf = pd.read_pickle(osm_cache)
                gdf = osm_gdf.merge(gdf, on="osm_id", how="inner", suffixes=("", "_diag"))
            else:
                print("No geometry available; the page will have a table without a map.")
        diagnostics, sources, _ = _previous_page_context(f"HTML/{safe_name}_roads.html")
        if not diagnostics:
            print("No previous page found; totals will be computed from the report only.")
        create_html_from_gdf(gdf, place_name, diagnostics or None, provenance=sources)
    except Exception as e:
        print(f"Error generating HTML: {e}")
        import traceback

        traceback.print_exc()


if __name__ == "__main__":
    main()

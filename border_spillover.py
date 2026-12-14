"""Post-match municipal border spillover classifier for UNMATCHED OSM streets.

Only inspects named streets where *every* segment ended in ``UNMATCHED`` after
fuzzy and AI matching. Never modifies approved/geo-review matches or PBF clipping.
"""
from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Dict, List, Optional

import geopandas as gpd
import pandas as pd
from shapely.ops import unary_union

from data_loader import city_key
from normalization import find_fuzzy_candidates, normalize_street_name
from osm_pbf_loader import (
    NAME_COLUMNS,
    _is_polygon_geom,
    clean_place_name,
    load_national_boundaries,
    load_national_places,
)
from settlement_names import (
    MAX_SETTLEMENT_BBOX_SPAN_DEG,
    NON_SETTLEMENT_ADMIN_LEVELS,
    admin_level,
    canonical_key,
    is_regional_boundary_name,
)

logger = logging.getLogger(__name__)

MIN_NEIGHBOR_LENGTH_RATIO = 0.50

_SPILLOVER_POLYGONS_CACHE: Optional[gpd.GeoDataFrame] = None


def _row_keys(row) -> frozenset[str]:
    names = [
        part.strip()
        for col in NAME_COLUMNS
        if not pd.isna(row.get(col))
        for part in str(row.get(col)).split(";")
        if part.strip()
    ]
    return frozenset(canonical_key(n) for n in names if canonical_key(n))


def _within_span_limit(geom) -> bool:
    try:
        minx, miny, maxx, maxy = geom.bounds
        return max(maxy - miny, maxx - minx) <= MAX_SETTLEMENT_BBOX_SPAN_DEG
    except Exception:
        return False


def _load_spillover_polygons() -> Optional[gpd.GeoDataFrame]:
    """Load projected (EPSG:2039) municipal boundary polygons for spillover checks."""
    global _SPILLOVER_POLYGONS_CACHE
    if _SPILLOVER_POLYGONS_CACHE is not None:
        return _SPILLOVER_POLYGONS_CACHE

    records: List[dict] = []
    covered_keys: set[str] = set()

    try:
        boundaries_gdf = load_national_boundaries()
    except Exception as exc:
        logger.debug("Could not load national boundaries for spillover detection: %s", exc)
        boundaries_gdf = None

    if boundaries_gdf is not None and not boundaries_gdf.empty:
        for _, row in boundaries_gdf.iterrows():
            geom = row.get("geometry")
            if not _is_polygon_geom(geom):
                continue
            lvl = admin_level(row.get("admin_level"))
            if lvl in NON_SETTLEMENT_ADMIN_LEVELS:
                continue
            names = [
                part.strip()
                for col in NAME_COLUMNS
                if not pd.isna(row.get(col))
                for part in str(row.get(col)).split(";")
                if part.strip()
            ]
            if any(is_regional_boundary_name(n) for n in names):
                continue
            if not _within_span_limit(geom):
                continue
            keys = frozenset(canonical_key(n) for n in names if canonical_key(n))
            if not keys:
                continue
            records.append({"keys": keys, "priority": 2 if lvl == "8" else 1, "geometry": geom})
            covered_keys.update(keys)

    try:
        places_gdf = load_national_places()
    except Exception:
        places_gdf = None

    if places_gdf is not None and not places_gdf.empty:
        from settlement_names import place_is_settlement

        for _, row in places_gdf.iterrows():
            geom = row.get("geometry")
            if not _is_polygon_geom(geom):
                continue
            if not place_is_settlement(row.get("place"), row.get("admin_level"), "place"):
                continue
            if not _within_span_limit(geom):
                continue
            keys = _row_keys(row)
            if not keys or keys & covered_keys:
                continue
            records.append({"keys": keys, "priority": 0, "geometry": geom})

    if not records:
        _SPILLOVER_POLYGONS_CACHE = gpd.GeoDataFrame(
            columns=["keys", "priority", "geometry"], crs="EPSG:2039"
        )
        return _SPILLOVER_POLYGONS_CACHE

    gdf = gpd.GeoDataFrame(records, crs="EPSG:4326").to_crs(epsg=2039)
    _ = gdf.sindex
    _SPILLOVER_POLYGONS_CACHE = gdf
    return _SPILLOVER_POLYGONS_CACHE


def _normalize_polygons_gdf(polygons_gdf: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    gdf = polygons_gdf.copy()
    if "keys" not in gdf.columns:
        gdf["keys"] = [_row_keys(row) for _, row in gdf.iterrows()]
    if "priority" not in gdf.columns:
        gdf["priority"] = 1
    if gdf.crs is None:
        gdf = gdf.set_crs(epsg=4326)
    if str(gdf.crs).upper() != "EPSG:2039":
        gdf = gdf.to_crs(epsg=2039)
    return gdf


REVIEWED_SPILLOVERS_PATH = Path(__file__).resolve().parent / "config" / "reviewed_spillovers.json"


def _load_reviewed_spillovers(path: Path = REVIEWED_SPILLOVERS_PATH) -> List[dict]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.warning("Could not load reviewed spillovers from %s: %s", path, exc)
        return []
    return [r for r in data.get("reviewed", []) if isinstance(r, dict)]


def apply_reviewed_spillovers(
    diagnostic_df: pd.DataFrame,
    city_name: str,
    lamas_df: pd.DataFrame,
    reviews: Optional[List[dict]] = None,
) -> pd.DataFrame:
    """Apply human-reviewed spillover decisions from ``config/reviewed_spillovers.json``.

    A review is applied only when:
    * it names this settlement (``city_name``);
    * the OSM way is present in the diagnostic table under that street name;
    * every segment of that street name is still ``UNMATCHED``;
    * the neighbour's LAMAS list contains ``lamas_name`` (its ID is looked up
      at runtime, never hard-coded).
    """
    if reviews is None:
        reviews = _load_reviewed_spillovers()
    if (
        not reviews
        or diagnostic_df is None
        or diagnostic_df.empty
        or lamas_df is None
        or lamas_df.empty
        or "osm_id" not in diagnostic_df.columns
        or "mapping_status" not in diagnostic_df.columns
    ):
        return diagnostic_df

    target_ck = canonical_key(clean_place_name(city_name or ""))
    out = diagnostic_df.copy()
    lamas = lamas_df
    if "normalized_name" not in lamas.columns:
        lamas = lamas.assign(normalized_name=lamas["LAMAS_name"].map(normalize_street_name))
    lamas_keys = city_key(lamas["city"])

    for rev in reviews:
        if canonical_key(clean_place_name(str(rev.get("settlement", "")))) != target_ck:
            continue
        osm_id = str(rev.get("osm_id", "")).strip()
        osm_name_norm = normalize_street_name(str(rev.get("osm_name", "")))
        neighbour = str(rev.get("neighbour", "")).strip()
        lamas_name_norm = normalize_street_name(str(rev.get("lamas_name", "")))
        if not (osm_id and osm_name_norm and neighbour and lamas_name_norm):
            logger.warning("Skipping incomplete reviewed spillover: %s", rev)
            continue

        ids = out["osm_id"].astype(str)
        if "normalized_name" in out.columns:
            name_mask = out["normalized_name"].astype(str) == osm_name_norm
        else:
            name_mask = pd.Series(False, index=out.index)
        if not (name_mask & (ids == osm_id)).any():
            logger.info("Reviewed spillover %s (%s) not present in %s", osm_id, rev.get("osm_name"), city_name)
            continue
        if (out.loc[name_mask, "mapping_status"] != "UNMATCHED").any():
            logger.info("Reviewed spillover %s skipped: street already matched", osm_id)
            continue

        n_ck = canonical_key(clean_place_name(neighbour))
        hits = lamas[(lamas_keys == n_ck) & (lamas["normalized_name"] == lamas_name_norm)]
        hits = hits.dropna(subset=["LAMAS_id"])
        if hits.empty:
            logger.warning(
                "Reviewed spillover %s: '%s' not found in %s LAMAS list; left UNMATCHED",
                osm_id, rev.get("lamas_name"), neighbour,
            )
            continue
        sp_lid = str(hits.iloc[0]["LAMAS_id"]).strip()
        sp_lname = str(hits.iloc[0]["LAMAS_name"]).strip()
        idxs = out.index[name_mask]
        out.loc[idxs, "mapping_status"] = "BORDER_SPILLOVER"
        for col in ("spillover_city", "spillover_LAMAS_id", "spillover_LAMAS_name"):
            if col not in out.columns:
                out[col] = ""
        if "spillover_in_city_pct" not in out.columns:
            out["spillover_in_city_pct"] = pd.NA
        out.loc[idxs, "spillover_city"] = neighbour
        out.loc[idxs, "spillover_LAMAS_id"] = sp_lid
        out.loc[idxs, "spillover_LAMAS_name"] = sp_lname
        out.loc[idxs, "spillover_in_city_pct"] = pd.NA
    return out


def detect_border_spillovers(
    diagnostic_df_full: pd.DataFrame,
    city_name: str,
    lamas_df: pd.DataFrame,
    polygons_gdf: Optional[gpd.GeoDataFrame] = None,
) -> pd.DataFrame:
    """Geometric spillover detection followed by human-reviewed overrides."""
    out = _detect_geometric_spillovers(diagnostic_df_full, city_name, lamas_df, polygons_gdf)
    return apply_reviewed_spillovers(out, city_name, lamas_df)


def _detect_geometric_spillovers(
    diagnostic_df_full: pd.DataFrame,
    city_name: str,
    lamas_df: pd.DataFrame,
    polygons_gdf: Optional[gpd.GeoDataFrame] = None,
) -> pd.DataFrame:
    """Reclassify pure boundary-spillover UNMATCHED streets as ``BORDER_SPILLOVER``.

    A street is promoted only when:
    1. All its segments in the current settlement ended with ``mapping_status == 'UNMATCHED'``.
    2. More length *and* at least 50% of its unioned length lies inside one
       neighboring city polygon than inside the current city polygon. (We no
       longer require the street to be ``< 35%`` inside the current city: a
       spillover can legitimately have 35-50% of its length on the "home" side
       of the border -- e.g. a street OSM tagged inside Ramat Gan that extends
       mostly into Bnei Brak / Givat Shmuel. Requiring strict minority-in-city
       dropped exactly those cases as UNMATCHED.)
    3. The street name matches ``CONFIDENT`` (>= 90) against that neighbor's LAMAS list.
    """
    if (
        diagnostic_df_full is None
        or diagnostic_df_full.empty
        or lamas_df is None
        or lamas_df.empty
        or "mapping_status" not in diagnostic_df_full.columns
        or "geometry" not in diagnostic_df_full.columns
        or "normalized_name" not in diagnostic_df_full.columns
    ):
        return diagnostic_df_full

    unmatched_mask = diagnostic_df_full["mapping_status"] == "UNMATCHED"
    if not unmatched_mask.any():
        return diagnostic_df_full

    matched_or_other_names = set(
        diagnostic_df_full.loc[~unmatched_mask, "normalized_name"].dropna().astype(str)
    )
    candidate_names = sorted(
        {
            str(n)
            for n in diagnostic_df_full.loc[unmatched_mask, "normalized_name"].dropna().astype(str)
            if str(n).strip() and str(n) not in matched_or_other_names
        }
    )
    if not candidate_names:
        return diagnostic_df_full

    polys = (
        _normalize_polygons_gdf(polygons_gdf)
        if polygons_gdf is not None
        else _load_spillover_polygons()
    )
    if polys is None or polys.empty:
        return diagnostic_df_full

    target_ck = canonical_key(clean_place_name(city_name or ""))
    if not target_ck:
        return diagnostic_df_full

    # Build key -> best polygon (highest priority, then largest area)
    key_to_poly: Dict[str, tuple[tuple[int, float], object]] = {}
    for row in polys.itertuples(index=False):
        geom = row.geometry
        if geom is None or geom.is_empty:
            continue
        score = (int(row.priority), float(geom.area))
        for k in row.keys:
            prev = key_to_poly.get(k)
            if prev is None or score > prev[0]:
                key_to_poly[k] = (score, geom)

    target_entry = key_to_poly.get(target_ck)
    if target_entry is None:
        return diagnostic_df_full
    poly_c = target_entry[1]

    lamas_keys = city_key(lamas_df["city"])
    city_name_by_ck: Dict[str, str] = {}
    for ck_val, raw_city in zip(lamas_keys, lamas_df["city"]):
        if ck_val and ck_val not in city_name_by_ck and pd.notna(raw_city):
            city_name_by_ck[ck_val] = str(raw_city).strip()

    poly_lamas_ck: Dict[int, tuple[str, str]] = {}
    for idx, keys in enumerate(polys["keys"]):
        n_ck = next((k for k in keys if k != target_ck and k in city_name_by_ck), None)
        if n_ck is not None:
            poly_lamas_ck[idx] = (n_ck, city_name_by_ck[n_ck])
    if not poly_lamas_ck:
        return diagnostic_df_full

    cand_rows = diagnostic_df_full[
        unmatched_mask & diagnostic_df_full["normalized_name"].isin(candidate_names)
    ].copy()
    geom_crs = getattr(diagnostic_df_full, "crs", None) or "EPSG:4326"
    cand_geoms = gpd.GeoSeries(cand_rows["geometry"], index=cand_rows.index, crs=geom_crs).to_crs(
        epsg=2039
    )
    cand_rows = cand_rows.assign(_proj_geom=cand_geoms)

    sindex = polys.sindex
    cand_by_neighbor: Dict[str, list] = {}
    for norm_name, grp in cand_rows.groupby("normalized_name"):
        geoms = [g for g in grp["_proj_geom"].tolist() if g is not None and not g.is_empty]
        if not geoms:
            continue
        union_geom = unary_union(geoms)
        tot = float(union_geom.length)
        if tot <= 0:
            continue
        len_c = float(union_geom.intersection(poly_c).length)
        ratio_c = len_c / tot
        # NOTE: we intentionally do NOT skip streets whose in-city ratio is high
        # (the old ``ratio_c >= MAX_IN_CITY_LENGTH_RATIO`` guard did). A spillover
        # may have a large share of its length inside the current city while still
        # being *longer* in a neighbour (and >= 50% in it). The neighbour loop
        # below only promotes when ``len_n > len_c and ratio_n >=
        # MIN_NEIGHBOR_LENGTH_RATIO``, which already guarantees the street is a
        # majority in the neighbour -- so the strict in-city minority gate was both
        # redundant and harmful (see issues #45 / #46).

        best_neighbor = None
        for pidx in sindex.intersection(union_geom.bounds):
            meta = poly_lamas_ck.get(pidx)
            if meta is None:
                continue
            n_ck, n_city = meta
            n_geom = polys.geometry.iloc[pidx]
            if not union_geom.intersects(n_geom):
                continue
            len_n = float(union_geom.intersection(n_geom).length)
            ratio_n = len_n / tot
            if len_n > len_c and ratio_n >= MIN_NEIGHBOR_LENGTH_RATIO:
                if best_neighbor is None or len_n > best_neighbor[0]:
                    best_neighbor = (len_n, ratio_n, n_ck, n_city)

        if best_neighbor is not None:
            _, _, n_ck, n_city = best_neighbor
            cand_by_neighbor.setdefault(n_ck, []).append((str(norm_name), grp, ratio_c, n_city))

    if not cand_by_neighbor:
        return diagnostic_df_full

    out = diagnostic_df_full.copy()
    for col in ("spillover_city", "spillover_LAMAS_id", "spillover_LAMAS_name"):
        if col not in out.columns:
            out[col] = ""
    if "spillover_in_city_pct" not in out.columns:
        out["spillover_in_city_pct"] = pd.NA

    for n_ck, items in cand_by_neighbor.items():
        n_lamas = lamas_df.loc[lamas_keys == n_ck].copy()
        if n_lamas.empty:
            continue
        if "normalized_name" not in n_lamas.columns:
            n_lamas["normalized_name"] = n_lamas["LAMAS_name"].map(normalize_street_name)
        n_lamas = n_lamas.dropna(subset=["LAMAS_id", "normalized_name"])
        if n_lamas.empty:
            continue

        neighbor_city = items[0][3]
        sub_osm = pd.concat(
            [grp.drop(columns=["_proj_geom", "geometry"], errors="ignore") for _, grp, _, _ in items],
            ignore_index=True,
        )
        sub_osm["city"] = neighbor_city
        fuzzy = find_fuzzy_candidates(sub_osm, n_lamas)

        matched_by_norm: Dict[str, tuple[str, str]] = {}
        for oid, status, best_lid, best_lname in zip(
            fuzzy["osm_id"].astype(str),
            fuzzy["status"],
            fuzzy["best_LAMAS_id"],
            fuzzy["best_LAMAS_name"],
        ):
            if status == "CONFIDENT" and pd.notna(best_lid):
                norm_n = str(
                    sub_osm.loc[sub_osm["osm_id"].astype(str) == oid, "normalized_name"].iloc[0]
                )
                matched_by_norm[norm_n] = (str(best_lid).strip(), str(best_lname or "").strip())

        for norm_name, grp, ratio_c, n_city in items:
            hit = matched_by_norm.get(norm_name)
            if hit is None:
                continue
            sp_lid, sp_lname = hit
            idxs = grp.index
            out.loc[idxs, "mapping_status"] = "BORDER_SPILLOVER"
            out.loc[idxs, "spillover_city"] = n_city
            out.loc[idxs, "spillover_LAMAS_id"] = sp_lid
            out.loc[idxs, "spillover_LAMAS_name"] = sp_lname
            out.loc[idxs, "spillover_in_city_pct"] = round(100.0 * ratio_c, 1)

    return out

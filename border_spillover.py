"""Post-match municipal border spillover classifier for UNMATCHED OSM streets.

Only inspects named streets where *every* segment ended in ``UNMATCHED`` after
fuzzy and AI matching. Never modifies approved/geo-review matches or PBF clipping.
"""
from __future__ import annotations

import logging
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
    load_national_streets,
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
CONNECTED_STREET_HOP_TOL_M = 50.0
CONNECTED_STREET_PREFILTER_M = 5000.0
VILLAGE_NEIGHBOR_MAX_POLY_DIST_M = 150.0
VILLAGE_DIRECT_DIST_M = 20.0
VILLAGE_CLUSTER_DIST_M = 25.0
BOUNDARY_GAP_CLUSTER_MIN_IN_CITY_DIST_M = 50.0
MIN_RC_CONTAINMENT_RATIO = 0.80
DISCONNECTED_ANCHOR_MIN_DIST_M = 500.0
IN_CITY_ANCHOR_MIN_RATIO = 0.90

_SPILLOVER_POLYGONS_CACHE: Optional[gpd.GeoDataFrame] = None
_NATIONAL_STREETS_INDEX_CACHE: Optional[tuple[gpd.GeoDataFrame, Dict[str, List[int]]]] = None
_REGIONAL_COUNCILS_CACHE: Optional[gpd.GeoDataFrame] = None
_POLY_RC_MAP_CACHE: Optional[Dict[int, int]] = None


def _row_names(row) -> List[str]:
    return [
        part.strip()
        for col in NAME_COLUMNS
        if not pd.isna(row.get(col))
        for part in str(row.get(col)).split(";")
        if part.strip()
    ]


def _row_keys(row) -> frozenset[str]:
    return frozenset(canonical_key(n) for n in _row_names(row) if canonical_key(n))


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
            names = _row_names(row)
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


def _index_national_streets(
    streets_gdf: Optional[gpd.GeoDataFrame],
) -> Optional[tuple[gpd.GeoDataFrame, Dict[str, List[int]]]]:
    """Build a positional lookup from normalized street name to row indices."""
    if streets_gdf is None or streets_gdf.empty or "geometry" not in streets_gdf.columns:
        return None
    if "normalized_name" in streets_gdf.columns:
        norm_series = streets_gdf["normalized_name"]
    elif "osm_name" in streets_gdf.columns:
        norm_series = streets_gdf["osm_name"].map(normalize_street_name)
    elif "name" in streets_gdf.columns:
        norm_series = streets_gdf["name"].map(normalize_street_name)
    else:
        return None
    name_to_indices: Dict[str, List[int]] = {}
    for pos, norm_n in enumerate(norm_series.tolist()):
        if norm_n is not None and not pd.isna(norm_n):
            key = str(norm_n).strip()
            if key:
                name_to_indices.setdefault(key, []).append(pos)
    return (streets_gdf, name_to_indices) if name_to_indices else None


def _load_national_streets_index() -> Optional[tuple[gpd.GeoDataFrame, Dict[str, List[int]]]]:
    """Lazily load and index national OSM street segments for connected-street expansion."""
    global _NATIONAL_STREETS_INDEX_CACHE
    if _NATIONAL_STREETS_INDEX_CACHE is not None:
        return _NATIONAL_STREETS_INDEX_CACHE
    try:
        streets_gdf = load_national_streets()
    except Exception as exc:
        logger.debug("Could not load national streets for spillover expansion: %s", exc)
        return None
    indexed = _index_national_streets(streets_gdf)
    if indexed is not None:
        _NATIONAL_STREETS_INDEX_CACHE = indexed
    return indexed


def _normalize_regional_councils_gdf(rc_gdf: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    gdf = rc_gdf.copy()
    if gdf.crs is None:
        gdf = gdf.set_crs(epsg=4326)
    if str(gdf.crs).upper() != "EPSG:2039":
        gdf = gdf.to_crs(epsg=2039)
    _ = gdf.sindex
    return gdf


def _load_regional_councils() -> Optional[gpd.GeoDataFrame]:
    """Lazily load projected (EPSG:2039) admin_level=8 regional council polygons."""
    global _REGIONAL_COUNCILS_CACHE
    if _REGIONAL_COUNCILS_CACHE is not None:
        return _REGIONAL_COUNCILS_CACHE
    try:
        boundaries_gdf = load_national_boundaries()
    except Exception as exc:
        logger.debug("Could not load regional councils for spillover detection: %s", exc)
        return None
    if boundaries_gdf is None or boundaries_gdf.empty:
        _REGIONAL_COUNCILS_CACHE = gpd.GeoDataFrame(columns=["geometry"], crs="EPSG:2039")
        return _REGIONAL_COUNCILS_CACHE

    records = []
    for _, row in boundaries_gdf.iterrows():
        geom = row.get("geometry")
        if not _is_polygon_geom(geom):
            continue
        if admin_level(row.get("admin_level")) != "8":
            continue
        names = _row_names(row)
        if not any(is_regional_boundary_name(n) for n in names):
            continue
        records.append({"name": names[0], "geometry": geom})

    if not records:
        _REGIONAL_COUNCILS_CACHE = gpd.GeoDataFrame(columns=["geometry"], crs="EPSG:2039")
        return _REGIONAL_COUNCILS_CACHE

    gdf = gpd.GeoDataFrame(records, crs="EPSG:4326").to_crs(epsg=2039)
    _ = gdf.sindex
    _REGIONAL_COUNCILS_CACHE = gdf
    return _REGIONAL_COUNCILS_CACHE


def _map_polys_to_regional_councils(
    polys: gpd.GeoDataFrame, rc_gdf: gpd.GeoDataFrame
) -> Dict[int, int]:
    """Map each priority=0 village polygon index to its containing regional council."""
    if polys is None or polys.empty or rc_gdf is None or rc_gdf.empty:
        return {}
    rc_sindex = rc_gdf.sindex
    mapping: Dict[int, int] = {}
    for pidx, (prio, geom) in enumerate(zip(polys["priority"], polys.geometry)):
        if int(prio) != 0 or geom is None or geom.is_empty or geom.area <= 0:
            continue
        best_rc = None
        for ridx in rc_sindex.intersection(geom.bounds):
            rg = rc_gdf.geometry.iloc[ridx]
            if not geom.intersects(rg):
                continue
            area = float(geom.intersection(rg).area)
            if area > 0 and (best_rc is None or area > best_rc[0]):
                best_rc = (area, ridx)
        if best_rc is not None and best_rc[0] >= 0.5 * float(geom.area):
            mapping[pidx] = best_rc[1]
    return mapping


def _expand_connected_street(
    seed_geom,
    norm_name: str,
    streets_gdf: gpd.GeoDataFrame,
    name_to_indices: Dict[str, List[int]],
):
    """Expand a street union to physically connected same-name segments nationwide."""
    idxs = name_to_indices.get(norm_name)
    if not idxs:
        return seed_geom
    sub_geoms = streets_gdf.iloc[idxs]["geometry"]
    streets_crs = getattr(streets_gdf, "crs", None) or "EPSG:4326"
    if str(streets_crs).upper() != "EPSG:2039":
        proj_series = gpd.GeoSeries(sub_geoms, crs=streets_crs).to_crs(epsg=2039)
    else:
        proj_series = gpd.GeoSeries(sub_geoms, crs=streets_crs)

    minx, miny, maxx, maxy = seed_geom.bounds
    near: List[tuple[int, object]] = []
    for pos, g in enumerate(proj_series.tolist()):
        if g is None or g.is_empty:
            continue
        gx0, gy0, gx1, gy1 = g.bounds
        if (
            gx1 < minx - CONNECTED_STREET_PREFILTER_M
            or gx0 > maxx + CONNECTED_STREET_PREFILTER_M
            or gy1 < miny - CONNECTED_STREET_PREFILTER_M
            or gy0 > maxy + CONNECTED_STREET_PREFILTER_M
        ):
            continue
        near.append((pos, g))
    if not near:
        return seed_geom

    cur = seed_geom
    used: set[int] = set()
    changed = True
    while changed:
        changed = False
        buf = cur.buffer(CONNECTED_STREET_HOP_TOL_M)
        added = []
        for pos, g in near:
            if pos in used:
                continue
            if buf.intersects(g):
                used.add(pos)
                added.append(g)
                changed = True
        if added:
            cur = unary_union([cur, *added])
    return cur


def detect_border_spillovers(
    diagnostic_df_full: pd.DataFrame,
    city_name: str,
    lamas_df: pd.DataFrame,
    polygons_gdf: Optional[gpd.GeoDataFrame] = None,
    national_streets_gdf: Optional[gpd.GeoDataFrame] = None,
    regional_councils_gdf: Optional[gpd.GeoDataFrame] = None,
) -> pd.DataFrame:
    """Reclassify pure boundary-spillover UNMATCHED streets as ``BORDER_SPILLOVER``.

    A street is promoted when all its segments in the current settlement ended
    with ``mapping_status == 'UNMATCHED'`` and either:
    1. Majority-neighbor pass (expanded across connected same-name segments when
       national streets are available): more length *and* at least 50% of its
       length lies inside one neighboring settlement polygon than inside the
       current settlement polygon, and its name matches ``CONFIDENT`` (>= 90)
       against that neighbor's LAMAS list.
    2. Same-regional-council village pass (for ``priority=0`` settlements inside
       a regional council): the street stays inside the same regional council
       and either touches/lies within 20 m of a single same-council neighbor
       village polygon (without tying) or connects within 25 m to an already-
       identified spillover street of that same-council neighbor, matching
       ``CONFIDENT`` against that neighbor's LAMAS list.
    """
    global _POLY_RC_MAP_CACHE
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
    matched_or_other_names = set(
        diagnostic_df_full.loc[~unmatched_mask, "normalized_name"].dropna().astype(str)
    )
    candidate_names = (
        sorted(
            {
                str(n)
                for n in diagnostic_df_full.loc[unmatched_mask, "normalized_name"]
                .dropna()
                .astype(str)
                if str(n).strip() and str(n) not in matched_or_other_names
            }
        )
        if unmatched_mask.any()
        else []
    )

    approved_multi_lids: set[str] = set()
    approved_mask = pd.Series(False, index=diagnostic_df_full.index, dtype=bool)
    clean_final_ids: Optional[pd.Series] = None
    if "final_LAMAS_id" in diagnostic_df_full.columns:
        approved_mask = diagnostic_df_full["mapping_status"].isin(
            ["APPROVED_FUZZY", "APPROVED_AI"]
        ) & diagnostic_df_full["final_LAMAS_id"].notna()
        if approved_mask.any():
            clean_final_ids = (
                diagnostic_df_full.loc[approved_mask, "final_LAMAS_id"]
                .astype(str)
                .str.strip()
                .str.replace(r"\.0$", "", regex=True)
            )
            norm_approved = (
                diagnostic_df_full.loc[approved_mask, "normalized_name"]
                .fillna("")
                .astype(str)
                .str.strip()
            )
            valid_pair = (clean_final_ids != "") & (norm_approved != "")
            if valid_pair.any():
                lid_counts = (
                    pd.DataFrame(
                        {
                            "lid": clean_final_ids[valid_pair],
                            "nm": norm_approved[valid_pair],
                        }
                    )
                    .groupby("lid")["nm"]
                    .nunique()
                )
                approved_multi_lids = set(lid_counts[lid_counts >= 2].index)

    if not candidate_names and not approved_multi_lids:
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

    # Build key -> best polygon (highest priority, then largest area, plus index)
    key_to_poly: Dict[str, tuple[tuple[int, float], object, int]] = {}
    for pidx, row in enumerate(polys.itertuples(index=False)):
        geom = row.geometry
        if geom is None or geom.is_empty:
            continue
        score = (int(row.priority), float(geom.area))
        for k in row.keys:
            prev = key_to_poly.get(k)
            if prev is None or score > prev[0]:
                key_to_poly[k] = (score, geom, pidx)

    target_entry = key_to_poly.get(target_ck)
    if target_entry is None:
        return diagnostic_df_full
    target_score, poly_c, target_pidx = target_entry
    target_prio = target_score[0]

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

    if national_streets_gdf is not None:
        streets_index = _index_national_streets(national_streets_gdf)
    elif polygons_gdf is None:
        streets_index = _load_national_streets_index()
    else:
        streets_index = None

    if regional_councils_gdf is not None:
        rc_gdf = _normalize_regional_councils_gdf(regional_councils_gdf)
        poly_rc = _map_polys_to_regional_councils(polys, rc_gdf)
    elif polygons_gdf is None:
        rc_gdf = _load_regional_councils()
        if rc_gdf is not None and not rc_gdf.empty:
            if _POLY_RC_MAP_CACHE is None:
                _POLY_RC_MAP_CACHE = _map_polys_to_regional_councils(polys, rc_gdf)
            poly_rc = _POLY_RC_MAP_CACHE
        else:
            poly_rc = {}
    else:
        rc_gdf = None
        poly_rc = {}

    geom_crs = getattr(diagnostic_df_full, "crs", None) or "EPSG:4326"
    sindex = polys.sindex
    seed_by_name: Dict[str, tuple[object, pd.DataFrame, float]] = {}
    cand_by_neighbor: Dict[str, list] = {}

    if candidate_names:
        cand_rows = diagnostic_df_full[
            unmatched_mask & diagnostic_df_full["normalized_name"].isin(candidate_names)
        ].copy()
        cand_geoms = gpd.GeoSeries(
            cand_rows["geometry"], index=cand_rows.index, crs=geom_crs
        ).to_crs(epsg=2039)
        cand_rows = cand_rows.assign(_proj_geom=cand_geoms)

        for norm_name, grp in cand_rows.groupby("normalized_name"):
            geoms = [g for g in grp["_proj_geom"].tolist() if g is not None and not g.is_empty]
            if not geoms:
                continue
            seed_geom = unary_union(geoms)
            tot_seed = float(seed_geom.length)
            if tot_seed <= 0:
                continue
            ratio_c_seed = float(seed_geom.intersection(poly_c).length) / tot_seed
            norm_key = str(norm_name)
            seed_by_name[norm_key] = (seed_geom, grp, ratio_c_seed)

            eval_geom = (
                _expand_connected_street(
                    seed_geom, norm_key, streets_index[0], streets_index[1]
                )
                if streets_index is not None
                else seed_geom
            )
            tot = float(eval_geom.length)
            if tot <= 0:
                continue
            len_c = float(eval_geom.intersection(poly_c).length)
            ratio_c = len_c / tot

            best_neighbor = None
            best_rc_neighbor = None
            for pidx in sindex.intersection(eval_geom.bounds):
                meta = poly_lamas_ck.get(pidx)
                if meta is None:
                    continue
                n_ck, n_city = meta
                n_geom = polys.geometry.iloc[pidx]
                if not eval_geom.intersects(n_geom):
                    continue
                len_n = float(eval_geom.intersection(n_geom).length)
                ratio_n = len_n / tot
                if len_n > len_c and ratio_n >= MIN_NEIGHBOR_LENGTH_RATIO:
                    if best_neighbor is None or len_n > best_neighbor[0]:
                        best_neighbor = (len_n, ratio_n, n_ck, n_city)
                elif (
                    rc_gdf is not None
                    and not rc_gdf.empty
                    and int(polys["priority"].iloc[pidx]) == 0
                    and pidx in poly_rc
                    and len_n > len_c
                    and ratio_c < MIN_NEIGHBOR_LENGTH_RATIO
                ):
                    n_rc = poly_rc[pidx]
                    if poly_rc.get(target_pidx) == n_rc:
                        continue
                    len_rc = float(eval_geom.intersection(rc_gdf.geometry.iloc[n_rc]).length)
                    if len_rc > len_c and (len_rc / tot) >= MIN_NEIGHBOR_LENGTH_RATIO:
                        if best_rc_neighbor is None or len_n > best_rc_neighbor[0]:
                            best_rc_neighbor = (len_n, len_rc / tot, n_ck, n_city)

            chosen = best_neighbor or best_rc_neighbor
            if chosen is not None:
                _, _, n_ck, n_city = chosen
                cand_by_neighbor.setdefault(n_ck, []).append((norm_key, grp, ratio_c, n_city))

    neighbor_lamas_cache: Dict[str, Optional[pd.DataFrame]] = {}

    def _get_neighbor_lamas(n_ck: str) -> Optional[pd.DataFrame]:
        if n_ck in neighbor_lamas_cache:
            return neighbor_lamas_cache[n_ck]
        n_lamas = lamas_df.loc[lamas_keys == n_ck].copy()
        if not n_lamas.empty:
            if "normalized_name" not in n_lamas.columns:
                n_lamas["normalized_name"] = n_lamas["LAMAS_name"].map(normalize_street_name)
            n_lamas = n_lamas.dropna(subset=["LAMAS_id", "normalized_name"])
        cached = n_lamas if not n_lamas.empty else None
        neighbor_lamas_cache[n_ck] = cached
        return cached

    def _match_neighbor_groups(
        groups: List[tuple[str, pd.DataFrame]], n_ck: str, n_city: str
    ) -> Dict[str, tuple[str, str]]:
        n_lamas = _get_neighbor_lamas(n_ck)
        if n_lamas is None:
            return {}
        sub_osm = pd.concat(
            [grp.drop(columns=["_proj_geom", "geometry"], errors="ignore") for _, grp in groups],
            ignore_index=True,
        )
        sub_osm["city"] = n_city
        fuzzy = find_fuzzy_candidates(sub_osm, n_lamas)
        oid_to_norm = dict(
            zip(sub_osm["osm_id"].astype(str), sub_osm["normalized_name"].astype(str))
        )
        matched: Dict[str, tuple[str, str]] = {}
        for oid, status, best_lid, best_lname in zip(
            fuzzy["osm_id"].astype(str),
            fuzzy["status"],
            fuzzy["best_LAMAS_id"],
            fuzzy["best_LAMAS_name"],
        ):
            if status == "CONFIDENT" and pd.notna(best_lid):
                norm_n = oid_to_norm.get(oid)
                if norm_n:
                    matched[norm_n] = (str(best_lid).strip(), str(best_lname or "").strip())
        return matched

    match_cache: Dict[tuple[str, str], Optional[tuple[str, str]]] = {}

    def _match_single_neighbor(
        norm_name: str, grp: pd.DataFrame, n_ck: str, n_city: str
    ) -> Optional[tuple[str, str]]:
        key = (norm_name, n_ck)
        if key not in match_cache:
            res = _match_neighbor_groups([(norm_name, grp)], n_ck, n_city).get(norm_name)
            match_cache[key] = res
        return match_cache[key]

    promoted_rows: List[tuple[str, pd.DataFrame, str, str, str, float]] = []
    pass1_assigned: Dict[str, tuple[str, str, str, str]] = {}

    for n_ck, items in cand_by_neighbor.items():
        neighbor_city = items[0][3]
        matched_by_norm = _match_neighbor_groups(
            [(norm_n, grp) for norm_n, grp, _, _ in items], n_ck, neighbor_city
        )
        for norm_n, hit in matched_by_norm.items():
            match_cache[(norm_n, n_ck)] = hit
        for norm_name, grp, ratio_c, n_city in items:
            hit = matched_by_norm.get(norm_name)
            if hit is None:
                continue
            sp_lid, sp_lname = hit
            pass1_assigned[norm_name] = (n_ck, n_city, sp_lid, sp_lname)
            promoted_rows.append((norm_name, grp, n_city, sp_lid, sp_lname, ratio_c))

    # Pass 1b: boundary-gap connected cluster propagation for any settlement.
    # If an UNMATCHED street touches an already-promoted Pass 1 spillover street
    # of a single neighbor (<= 25 m), lies within 25 m of that neighbor's polygon,
    # is separated (> 50 m) from this city's approved streets, and matches CONFIDENT
    # against that neighbor's LAMAS list (e.g. "Tamarindi" touching "אל מנאר" /
    # "א רוודה" just 4 m outside Kafr Qasim's OSM polygon), promote it too.
    if pass1_assigned and seed_by_name:
        neighbor_geom_by_ck: Dict[str, object] = {}
        for pidx, meta in poly_lamas_ck.items():
            n_ck = meta[0]
            g = polys.geometry.iloc[pidx]
            if g is not None and not g.is_empty:
                prev = neighbor_geom_by_ck.get(n_ck)
                neighbor_geom_by_ck[n_ck] = g if prev is None else unary_union([prev, g])

        in_city_approved_union = None
        if approved_mask.any():
            app_geoms = gpd.GeoSeries(
                diagnostic_df_full.loc[approved_mask, "geometry"],
                index=diagnostic_df_full.index[approved_mask],
                crs=geom_crs,
            ).to_crs(epsg=2039)
            valid_app = [g for g in app_geoms.tolist() if g is not None and not g.is_empty]
            if valid_app:
                in_city_approved_union = unary_union(valid_app)

        changed_p1b = True
        while changed_p1b:
            changed_p1b = False
            for norm_name, (seed_geom, grp, ratio_c_seed) in seed_by_name.items():
                if norm_name in pass1_assigned:
                    continue
                if (
                    in_city_approved_union is not None
                    and float(seed_geom.distance(in_city_approved_union))
                    <= BOUNDARY_GAP_CLUSTER_MIN_IN_CITY_DIST_M
                ):
                    continue
                touched_nbrs: Dict[str, str] = {}
                for a_name, (n_ck, n_city, _, _) in pass1_assigned.items():
                    if a_name not in seed_by_name:
                        continue
                    if seed_geom.distance(seed_by_name[a_name][0]) <= VILLAGE_CLUSTER_DIST_M:
                        n_poly = neighbor_geom_by_ck.get(n_ck)
                        if (
                            n_poly is not None
                            and float(seed_geom.distance(n_poly)) <= VILLAGE_CLUSTER_DIST_M
                        ):
                            touched_nbrs[n_ck] = n_city
                if len(touched_nbrs) == 1:
                    n_ck, n_city = next(iter(touched_nbrs.items()))
                    hit = _match_single_neighbor(norm_name, grp, n_ck, n_city)
                    if hit is not None:
                        sp_lid, sp_lname = hit
                        pass1_assigned[norm_name] = (n_ck, n_city, sp_lid, sp_lname)
                        promoted_rows.append(
                            (norm_name, grp, n_city, sp_lid, sp_lname, ratio_c_seed)
                        )
                        changed_p1b = True

    # Pass 2: same-regional-council priority=0 village spillover + connected cluster
    if (
        target_prio == 0
        and rc_gdf is not None
        and not rc_gdf.empty
        and target_pidx in poly_rc
        and seed_by_name
    ):
        my_rc = poly_rc[target_pidx]
        rc_geom = rc_gdf.geometry.iloc[my_rc]
        same_rc_nbrs: List[tuple[int, str, str, object]] = []
        for pidx in sindex.intersection(poly_c.buffer(VILLAGE_NEIGHBOR_MAX_POLY_DIST_M).bounds):
            if pidx == target_pidx or poly_rc.get(pidx) != my_rc:
                continue
            meta = poly_lamas_ck.get(pidx)
            if meta is None or meta[0] == target_ck:
                continue
            n_geom = polys.geometry.iloc[pidx]
            if poly_c.distance(n_geom) <= VILLAGE_NEIGHBOR_MAX_POLY_DIST_M:
                same_rc_nbrs.append((pidx, meta[0], meta[1], n_geom))

        if same_rc_nbrs:
            same_rc_cks = {n_ck for _, n_ck, _, _ in same_rc_nbrs}
            assigned_village: Dict[str, tuple[str, str, str, str]] = {
                norm_n: info
                for norm_n, info in pass1_assigned.items()
                if info[0] in same_rc_cks
            }

            def _within_same_rc(geom) -> bool:
                tot = float(geom.length)
                return tot > 0 and float(geom.intersection(rc_geom).length) >= MIN_RC_CONTAINMENT_RATIO * tot

            # Pass 2a: direct boundary touch / crossing (<= 20 m) with unique/closest neighbor
            for norm_name, (seed_geom, grp, ratio_c_seed) in seed_by_name.items():
                if norm_name in pass1_assigned or not _within_same_rc(seed_geom):
                    continue
                hits = []
                for _pidx, n_ck, n_city, n_geom in same_rc_nbrs:
                    dist = float(seed_geom.distance(n_geom))
                    if dist <= VILLAGE_DIRECT_DIST_M:
                        hit = _match_single_neighbor(norm_name, grp, n_ck, n_city)
                        if hit is not None:
                            inter_len = float(seed_geom.intersection(n_geom).length)
                            hits.append((dist, -inter_len, n_ck, n_city, hit[0], hit[1]))
                if hits:
                    hits.sort()
                    if len(hits) == 1 or hits[0][0] < hits[1][0]:
                        _, _, n_ck, n_city, sp_lid, sp_lname = hits[0]
                        assigned_village[norm_name] = (n_ck, n_city, sp_lid, sp_lname)
                        promoted_rows.append(
                            (norm_name, grp, n_city, sp_lid, sp_lname, ratio_c_seed)
                        )

            # Pass 2b: connected cluster propagation (<= 25 m) from spillover streets
            changed = True
            while changed:
                changed = False
                for norm_name, (seed_geom, grp, ratio_c_seed) in seed_by_name.items():
                    if (
                        norm_name in pass1_assigned
                        or norm_name in assigned_village
                        or not _within_same_rc(seed_geom)
                    ):
                        continue
                    touched_nbrs: Dict[str, str] = {}
                    for a_name, (n_ck, n_city, _, _) in assigned_village.items():
                        if seed_geom.distance(seed_by_name[a_name][0]) <= VILLAGE_CLUSTER_DIST_M:
                            touched_nbrs[n_ck] = n_city
                    if len(touched_nbrs) == 1:
                        n_ck, n_city = next(iter(touched_nbrs.items()))
                        hit = _match_single_neighbor(norm_name, grp, n_ck, n_city)
                        if hit is not None:
                            sp_lid, sp_lname = hit
                            assigned_village[norm_name] = (n_ck, n_city, sp_lid, sp_lname)
                            promoted_rows.append(
                                (norm_name, grp, n_city, sp_lid, sp_lname, ratio_c_seed)
                            )
                            changed = True

    # Pass 3: demote false-positive approved spillovers disconnected from an in-city anchor.
    demoted_approved_rows: List[tuple[str, pd.DataFrame, str, str, str, float]] = []
    if approved_multi_lids and clean_final_ids is not None:
        multi_idx = clean_final_ids[clean_final_ids.isin(approved_multi_lids)].index
        app_rows = diagnostic_df_full.loc[multi_idx].copy()
        app_rows["_clean_lid"] = clean_final_ids.loc[multi_idx]
        app_geoms = gpd.GeoSeries(
            app_rows["geometry"], index=app_rows.index, crs=geom_crs
        ).to_crs(epsg=2039)
        app_rows = app_rows.assign(_proj_geom=app_geoms)

        for _lid, lgrp in app_rows.groupby("_clean_lid"):
            by_name: Dict[str, tuple[object, float, pd.DataFrame]] = {}
            for nm_val, ngrp in lgrp.groupby("normalized_name"):
                nm = str(nm_val).strip()
                if not nm:
                    continue
                geoms = [
                    g for g in ngrp["_proj_geom"].tolist() if g is not None and not g.is_empty
                ]
                if not geoms:
                    continue
                u = unary_union(geoms)
                if float(u.length) <= 0:
                    continue
                ratio_c_seed = float(u.intersection(poly_c).length) / float(u.length)
                by_name[nm] = (u, ratio_c_seed, ngrp)
            in_city_anchors = [
                (nm, g)
                for nm, (g, r, _) in by_name.items()
                if r >= IN_CITY_ANCHOR_MIN_RATIO
            ]
            if not in_city_anchors:
                continue

            for nm, (seed_geom, ratio_c_seed, ngrp) in by_name.items():
                if ratio_c_seed >= IN_CITY_ANCHOR_MIN_RATIO:
                    continue
                min_dist = min(
                    float(seed_geom.distance(ag))
                    for anm, ag in in_city_anchors
                    if anm != nm
                )
                if min_dist <= DISCONNECTED_ANCHOR_MIN_DIST_M:
                    continue
                eval_geom = (
                    _expand_connected_street(
                        seed_geom, nm, streets_index[0], streets_index[1]
                    )
                    if streets_index is not None
                    else seed_geom
                )
                tot_eval = float(eval_geom.length)
                if tot_eval <= 0:
                    continue
                len_c_eval = float(eval_geom.intersection(poly_c).length)
                len_c_seed = float(seed_geom.intersection(poly_c).length)

                best_demote = None
                for pidx in sindex.intersection(eval_geom.bounds):
                    meta = poly_lamas_ck.get(pidx)
                    if meta is None:
                        continue
                    n_ck, n_city = meta
                    n_geom = polys.geometry.iloc[pidx]
                    if not eval_geom.intersects(n_geom):
                        continue
                    len_n_seed = float(seed_geom.intersection(n_geom).length)
                    len_n_eval = float(eval_geom.intersection(n_geom).length)
                    if (
                        len_n_seed > len_c_seed
                        and len_n_eval > len_c_eval
                        and (len_n_eval / tot_eval) >= MIN_NEIGHBOR_LENGTH_RATIO
                    ):
                        if best_demote is None or len_n_eval > best_demote[0]:
                            best_demote = (len_n_eval, n_ck, n_city)

                if best_demote is None:
                    continue
                _, n_ck, n_city = best_demote
                clean_grp = ngrp.drop(columns=["_clean_lid"], errors="ignore")
                hit = _match_single_neighbor(nm, clean_grp, n_ck, n_city)
                if hit is not None:
                    sp_lid, sp_lname = hit
                    demoted_approved_rows.append(
                        (nm, clean_grp, n_city, sp_lid, sp_lname, len_c_eval / tot_eval)
                    )

    if not promoted_rows and not demoted_approved_rows:
        return diagnostic_df_full

    out = diagnostic_df_full.copy()
    for col in ("spillover_city", "spillover_LAMAS_id", "spillover_LAMAS_name"):
        if col not in out.columns:
            out[col] = pd.Series("", index=out.index, dtype="object")
        else:
            out[col] = out[col].astype("object")
    if "spillover_in_city_pct" not in out.columns:
        out["spillover_in_city_pct"] = pd.NA

    for _norm_name, grp, n_city, sp_lid, sp_lname, ratio_c in promoted_rows:
        idxs = grp.index
        out.loc[idxs, "mapping_status"] = "BORDER_SPILLOVER"
        out.loc[idxs, "spillover_city"] = n_city
        out.loc[idxs, "spillover_LAMAS_id"] = sp_lid
        out.loc[idxs, "spillover_LAMAS_name"] = sp_lname
        out.loc[idxs, "spillover_in_city_pct"] = round(100.0 * ratio_c, 1)

    final_cols_to_clear = [
        col
        for col in (
            "final_LAMAS_id",
            "final_LAMAS_key",
            "final_city_code",
            "final_official_code",
            "final_street_code",
            "final_street_name_status",
            "final_is_official",
            "final_id_source",
        )
        if col in out.columns
    ]
    for col in final_cols_to_clear:
        if pd.api.types.is_bool_dtype(out[col]):
            out[col] = out[col].astype("boolean")
    for _norm_name, grp, n_city, sp_lid, sp_lname, ratio_c in demoted_approved_rows:
        idxs = grp.index
        out.loc[idxs, "mapping_status"] = "BORDER_SPILLOVER"
        out.loc[idxs, "spillover_city"] = n_city
        out.loc[idxs, "spillover_LAMAS_id"] = sp_lid
        out.loc[idxs, "spillover_LAMAS_name"] = sp_lname
        out.loc[idxs, "spillover_in_city_pct"] = round(100.0 * ratio_c, 1)
        for col in final_cols_to_clear:
            out.loc[idxs, col] = pd.NA

    return out

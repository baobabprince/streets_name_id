"""
Diagnostic summary statistics for street matching pipeline.
"""

from __future__ import annotations

import logging
import re
from typing import Any

import pandas as pd

logger = logging.getLogger(__name__)

# OSM way types that can never carry a street address.  A named street whose
# every segment is one of these is infrastructure noise (paths, parking aisles,
# service roads, roundabouts, military/security roads), not a missing
# addressable street — so it is reported separately instead of inflating the
# "unmatched" numbers.
NON_ADDRESSABLE_HIGHWAY_TYPES = {
    "service", "footway", "path", "track", "cycleway", "steps",
    "living_street", "busway", "proposed", "construction", "raceway",
    "corridor", "crossing", "elevator", "escape",
    "roundabout", "traffic_circle", "military",
}

# Infrastructure names that can never carry a street address: roundabouts /
# squares (Hebrew כיכר/ככר, Arabic دوار/الدوار), security roads
# (כביש/דרך/ציר/נתיב/שביל ביטחון, incl. "חיבור לכביש ביטחון") and perimeter
# paths (שביל היקפי / השביל ההיקפי).  An unmatched infrastructure name is
# noise, not a missing street, so it is reported as non-addressable instead
# of unmatched.  Matched names are unaffected: only unmatched names move
# buckets in ``calculate_diagnostics``.
_INFRASTRUCTURE_NAME_RE = re.compile(
    r"^\s*(?:כיכר|ככר|דوار|الدوار)\b"
    r"|(?:כביש|דרך|ציר|נתיב|שביל)\s+ה?ביטחון\b"
    r"|שביל\s+ה*יקפי\b"
    r"|(?i:military\s+road\b)"
)


def _highway_tags(value: Any) -> list[str]:
    """Normalize an OSM ``highway`` cell (scalar, list, tuple, or ndarray) to lowercase tags."""
    if value is None:
        return []
    if isinstance(value, (list, tuple, set)) or hasattr(value, "__array__"):
        tags: list[str] = []
        for item in value:
            if item is None:
                continue
            try:
                if pd.isna(item):
                    continue
            except (TypeError, ValueError):
                pass
            tag = str(item).strip().lower()
            if tag:
                tags.append(tag)
        return tags
    try:
        if pd.isna(value):
            return []
    except (TypeError, ValueError):
        return []
    tag = str(value).strip().lower()
    return [tag] if tag else []


def _is_non_addressable_highway(value: Any) -> bool:
    """Return True when every OSM highway tag on a segment is non-addressable."""
    tags = _highway_tags(value)
    return bool(tags) and all(tag in NON_ADDRESSABLE_HIGHWAY_TYPES for tag in tags)


def _is_infrastructure_name(name: Any) -> bool:
    """Return True when a normalized OSM name denotes non-addressable infrastructure."""
    if name is None:
        return False
    try:
        if pd.isna(name):
            return False
    except (TypeError, ValueError):
        return False
    return bool(_INFRASTRUCTURE_NAME_RE.search(str(name)))


def _non_addressable_osm_names(osm_gdf: pd.DataFrame) -> set[str]:
    """Named streets that can never carry a street address.

    A name is non-addressable when every segment is a non-addressable OSM way
    type (paths, service roads, roundabouts, military roads, ...), or when the
    name itself denotes infrastructure (a roundabout/square כיכר/ככר or
    دوار/الدوار, a security road, or a perimeter path).  Requires
    ``normalized_name`` (present in the pipeline's OSM frames); the
    highway-based check additionally needs ``osm_id``/``highway`` and is
    skipped when they are unavailable.
    """
    if "normalized_name" not in osm_gdf.columns:
        return set()
    named = osm_gdf.dropna(subset=["normalized_name"])
    if named.empty:
        return set()
    names = named["normalized_name"].astype(str)
    name_based = {name for name in names if _is_infrastructure_name(name)}
    if not {"osm_id", "highway"}.issubset(osm_gdf.columns):
        return name_based
    frame = pd.DataFrame(
        {
            "name": names,
            "non_addressable": named["highway"].map(_is_non_addressable_highway),
        }
    )
    highway_based = {
        name
        for name, flags in frame.groupby("name")["non_addressable"]
        if flags.all()
    }
    return name_based | highway_based


def calculate_diagnostics(
    lamas_in_city_df: pd.DataFrame,
    diagnostic_df_full: pd.DataFrame,
    osm_gdf: pd.DataFrame,
) -> dict[str, Any]:
    """Calculate diagnostic summary statistics for a completed pipeline run."""
    named_osm_gdf = osm_gdf.dropna(subset=["normalized_name"])
    total_osm_streets = named_osm_gdf["normalized_name"].nunique()

    approved_matches = diagnostic_df_full[
        diagnostic_df_full["final_LAMAS_id"].notna()
    ]
    total_matched = approved_matches["normalized_name"].nunique()

    if "mapping_status" in diagnostic_df_full:
        confident_matches = diagnostic_df_full[
            (diagnostic_df_full["mapping_status"] == "APPROVED_FUZZY")
            & diagnostic_df_full["final_LAMAS_id"].notna()
        ]["normalized_name"].nunique()
        ai_resolved_matches = diagnostic_df_full[
            (diagnostic_df_full["mapping_status"] == "APPROVED_AI")
            & diagnostic_df_full["final_LAMAS_id"].notna()
        ]["normalized_name"].nunique()
        if ai_resolved_matches == 0 and "ai_suggested_LAMAS_id" in diagnostic_df_full:
            ai_resolved_matches = diagnostic_df_full[
                diagnostic_df_full["ai_suggested_LAMAS_id"].notna()
            ]["normalized_name"].nunique()
        geographic_review_matches = diagnostic_df_full[
            diagnostic_df_full["mapping_status"] == "GEOGRAPHIC_REVIEW"
        ]["normalized_name"].nunique()
    else:
        confident_matches = total_matched
        ai_resolved_matches = (
            diagnostic_df_full[diagnostic_df_full["ai_suggested_LAMAS_id"].notna()][
                "normalized_name"
            ].nunique()
            if "ai_suggested_LAMAS_id" in diagnostic_df_full
            else 0
        )
        geographic_review_matches = 0

    ai_proposed_matches = ai_resolved_matches

    matched_osm_names = set(
        diagnostic_df_full[diagnostic_df_full["final_LAMAS_id"].notna()][
            "normalized_name"
        ].unique()
    )
    all_osm_names = set(named_osm_gdf["normalized_name"].unique())
    unmatched_osm_names_all = all_osm_names - matched_osm_names
    border_spillover_unmatched = set()
    if "mapping_status" in diagnostic_df_full:
        border_spillover_unmatched = (
            set(
                diagnostic_df_full.loc[
                    diagnostic_df_full["mapping_status"] == "BORDER_SPILLOVER",
                    "normalized_name",
                ]
                .dropna()
                .astype(str)
            )
            & unmatched_osm_names_all
        )
    # Infrastructure ways (paths, service roads, ...) and cross-border neighbor
    # spillovers that ended up unmatched are reported separately.
    non_addressable_unmatched = (
        _non_addressable_osm_names(osm_gdf) & unmatched_osm_names_all
    ) - border_spillover_unmatched
    unmatched_osm_names = sorted(
        unmatched_osm_names_all - non_addressable_unmatched - border_spillover_unmatched
    )
    unmatched_osm_streets = len(unmatched_osm_names)

    unmatched_osm_percentage = (
        (unmatched_osm_streets / total_osm_streets) * 100 if total_osm_streets > 0 else 0
    )
    non_addressable_osm_percentage = (
        (len(non_addressable_unmatched) / total_osm_streets) * 100
        if total_osm_streets > 0
        else 0
    )

    if not lamas_in_city_df.empty:
        # The old "3-digit code = street" heuristic was wrong: official street
        # codes in the data.gov.il synonyms resource can be 1-5 digits, and
        # 4/5-digit codes also appear for synonyms.  Trust the source status.
        if "is_official" in lamas_in_city_df.columns:
            official_column = lamas_in_city_df["is_official"]
            if official_column.dtype == bool:
                official_mask = official_column.fillna(False)
            else:
                official_mask = (
                    official_column.astype("string").str.casefold()
                    .isin(["true", "1", "yes"])
                )
        elif "street_name_status" in lamas_in_city_df.columns:
            official_mask = (
                lamas_in_city_df["street_name_status"]
                .astype("string").str.casefold().eq("official")
            )
        else:
            official_mask = pd.Series(True, index=lamas_in_city_df.index)
        lamas_streets_only = lamas_in_city_df.loc[official_mask].copy()
        if lamas_streets_only.empty:
            # Legacy caches without status metadata: count every unique id.
            lamas_streets_only = lamas_in_city_df.copy()

        # Prefer the globally unique (city_code:official_code) key when the
        # pipeline wrote it; otherwise fall back to the city-local LAMAS_id.
        if (
            "LAMAS_key" in lamas_streets_only.columns
            and "final_LAMAS_key" in diagnostic_df_full.columns
        ):
            lamas_key_col, diag_key_col = "LAMAS_key", "final_LAMAS_key"
        else:
            lamas_key_col, diag_key_col = "LAMAS_id", "final_LAMAS_id"
        total_lamas_streets = lamas_streets_only[lamas_key_col].nunique()

        matched_lamas_ids = set(
            diagnostic_df_full[diag_key_col]
            .dropna()
            .astype(str)
            .str.replace(r"\.0$", "", regex=True)
        )
        is_matched = (
            lamas_streets_only[lamas_key_col]
            .astype(str)
            .isin(matched_lamas_ids)
        )
        unmatched_lamas_df = lamas_streets_only[~is_matched]

        unmatched_lamas_street_names = sorted(
            unmatched_lamas_df.groupby(lamas_key_col)["LAMAS_name"].first().tolist()
        )
        unmatched_lamas_count = unmatched_lamas_df[lamas_key_col].nunique()
        unmatched_lamas_percentage = (
            (unmatched_lamas_count / total_lamas_streets) * 100
            if total_lamas_streets > 0
            else 0
        )
    else:
        total_lamas_streets = 0
        unmatched_lamas_street_names = []
        unmatched_lamas_count = 0
        unmatched_lamas_percentage = 0

    diagnostics = {
        "total_osm_streets": total_osm_streets,
        "total_lamas_streets": total_lamas_streets,
        "confident_matches": confident_matches,
        "ai_proposed_matches": ai_proposed_matches,
        "ai_resolved_matches": ai_proposed_matches,
        "geographic_review_matches": geographic_review_matches,
        "total_matched": total_matched,
        "unmatched_osm_streets": unmatched_osm_streets,
        "unmatched_osm_percentage": f"{unmatched_osm_percentage:.1f}%",
        "unmatched_osm_street_names": unmatched_osm_names,
        "non_addressable_osm_streets": len(non_addressable_unmatched),
        "non_addressable_osm_percentage": f"{non_addressable_osm_percentage:.1f}%",
        "non_addressable_osm_street_names": sorted(non_addressable_unmatched),
        "border_spillover_osm_streets": len(border_spillover_unmatched),
        "border_spillover_osm_street_names": sorted(border_spillover_unmatched),
        "unmatched_lamas_count": unmatched_lamas_count,
        "unmatched_lamas_percentage": f"{unmatched_lamas_percentage:.1f}%",
        "unmatched_lamas_street_names": unmatched_lamas_street_names,
    }
    logger.debug("Diagnostics computed: matched=%s / osm=%s", total_matched, total_osm_streets)
    return diagnostics

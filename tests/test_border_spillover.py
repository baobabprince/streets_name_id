"""Unit tests for post-match municipal border spillover detection."""
import unittest

import geopandas as gpd
import pandas as pd
from shapely.geometry import LineString, box

from border_spillover import detect_border_spillovers
from diagnostics import calculate_diagnostics
from settlement_names import canonical_key


def _make_polygons():
    # Use projected EPSG:2039 directly: City A [0..1000]x[0..1000], City B [1000..2000]x[0..1000]
    return gpd.GeoDataFrame(
        {
            "keys": [
                frozenset({canonical_key("עיר א")}),
                frozenset({canonical_key("עיר ב")}),
            ],
            "priority": [2, 2],
            "geometry": [box(0, 0, 1000, 1000), box(1000, 0, 2000, 1000)],
        },
        crs="EPSG:2039",
    )


def _make_lamas():
    return pd.DataFrame(
        [
            {"city": "עיר א", "LAMAS_id": "1", "LAMAS_name": "רחוב א", "normalized_name": "רחוב א", "is_official": True},
            {"city": "עיר ב", "LAMAS_id": "1162", "LAMAS_name": "מבטחים", "normalized_name": "מבטחים", "is_official": True},
            {"city": "עיר ב", "LAMAS_id": "99", "LAMAS_name": "אחר ב", "normalized_name": "אחר ב", "is_official": True},
        ]
    )


class TestBorderSpillover(unittest.TestCase):
    def test_detects_spillover_without_touching_approved_or_local_streets(self):
        polys = _make_polygons()
        lamas = _make_lamas()
        lamas_a = lamas[lamas["city"] == "עיר א"].copy()

        # Project directly in EPSG:2039 so meter ratios are exact:
        # 1. "מבטחים" (UNMATCHED): 10m in City A (985..1000? 15m of 150m = 10%), 135m in City B
        # 2. "גבול מאושר" (APPROVED_FUZZY): only 5% in City A — MUST remain untouched
        # 3. "מקומי" (UNMATCHED): 60% in City A (910..1060), 40% in City B — MUST stay UNMATCHED
        # 4. "לא מזוהה בשכן" (UNMATCHED): 10% in City A, 90% in City B, but name missing from City B LAMAS — stays UNMATCHED
        df = gpd.GeoDataFrame(
            {
                "osm_id": ["w1", "w2", "w3", "w4"],
                "osm_name": ["מבטחים", "אחר ב", "רחוב מקומי", "רחוב דמיוני"],
                "normalized_name": ["מבטחים", "אחר ב", "רחוב מקומי", "רחוב דמיוני"],
                "highway": ["residential", "residential", "footway", "residential"],
                "city": ["עיר א"] * 4,
                "status": ["NEEDS_AI", "CONFIDENT", "NEEDS_AI", "NEEDS_AI"],
                "mapping_status": ["UNMATCHED", "APPROVED_FUZZY", "UNMATCHED", "UNMATCHED"],
                "final_LAMAS_id": [pd.NA, "1", pd.NA, pd.NA],
                "geometry": [
                    LineString([(985, 500), (1135, 500)]),
                    LineString([(995, 200), (1100, 200)]),
                    LineString([(910, 700), (1060, 700)]),
                    LineString([(990, 800), (1090, 800)]),
                ],
            },
            crs="EPSG:2039",
        )

        # Also add "רחוב מקומי" to City B LAMAS to confirm ratio_c >= 0.35 blocks spillover
        lamas_ext = pd.concat(
            [
                lamas,
                pd.DataFrame([{"city": "עיר ב", "LAMAS_id": "200", "LAMAS_name": "רחוב מקומי", "normalized_name": "רחוב מקומי", "is_official": True}]),
            ],
            ignore_index=True,
        )

        out = detect_border_spillovers(df, "עיר א", lamas_ext, polygons_gdf=polys)
        by_id = out.set_index("osm_id")

        self.assertEqual(by_id.loc["w1", "mapping_status"], "BORDER_SPILLOVER")
        self.assertTrue(pd.isna(by_id.loc["w1", "final_LAMAS_id"]))
        self.assertEqual(by_id.loc["w1", "spillover_city"], "עיר ב")
        self.assertEqual(by_id.loc["w1", "spillover_LAMAS_id"], "1162")
        self.assertEqual(by_id.loc["w1", "spillover_LAMAS_name"], "מבטחים")
        self.assertAlmostEqual(float(by_id.loc["w1", "spillover_in_city_pct"]), 10.0, places=1)

        # Approved street stays untouched even at 5% inside City A
        self.assertEqual(by_id.loc["w2", "mapping_status"], "APPROVED_FUZZY")
        self.assertEqual(by_id.loc["w2", "final_LAMAS_id"], "1")

        # 60% inside City A stays UNMATCHED
        self.assertEqual(by_id.loc["w3", "mapping_status"], "UNMATCHED")

        # Unknown in neighbor stays UNMATCHED
        self.assertEqual(by_id.loc["w4", "mapping_status"], "UNMATCHED")

        # Diagnostics counts w1 separately from unmatched and non_addressable
        osm_simple = df[df["osm_id"].isin(["w1", "w2"])].copy()
        out_simple = out[out["osm_id"].isin(["w1", "w2"])].copy()
        diag = calculate_diagnostics(lamas_a, out_simple, osm_simple)
        self.assertEqual(diag["total_osm_streets"], 2)
        self.assertEqual(diag["total_matched"], 1)
        self.assertEqual(diag["border_spillover_osm_streets"], 1)
        self.assertEqual(diag["border_spillover_osm_street_names"], ["מבטחים"])
        self.assertEqual(diag["unmatched_osm_streets"], 0)
        self.assertEqual(diag["non_addressable_osm_streets"], 0)


if __name__ == "__main__":
    unittest.main()

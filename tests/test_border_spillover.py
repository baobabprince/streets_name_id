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


class TestBorderSpilloverHighInCityRatio(unittest.TestCase):
    """Regression tests for issues #45 / #46.

    These are real-world spillover reports: a street whose OSM geometry is
    tagged inside the current municipality but physically extends mostly into a
    neighbouring municipality (Bnei Brak, Givat Shmuel). Because a meaningful
    share of the segment (>= 35%) still lies inside the current city, the old
    ``ratio_c >= MAX_IN_CITY_LENGTH_RATIO`` guard dropped it *before* the
    neighbour name match ever ran, leaving it wrongly UNMATCHED.

    The correct rule is: promote when the street is *longer* in a single
    neighbour than in the current city AND at least 50% of it lies in that
    neighbour -- regardless of how much (up to a majority) stays in the city.
    """

    def _polygons_b_c(self):
        # City A [0..1000]x[0..1000], City B [1000..2000]x[0..1000]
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

    def test_spillover_when_majority_in_neighbour_even_if_40pct_in_city(self):
        polys = self._polygons_b_c()
        # "בעל התניא" analog: 45m in City A (555..1000), 55m in City B (1000..1455)
        # ratio_c = 0.45 >= 0.35 -> old code skipped it.
        lamas = pd.DataFrame(
            [
                {"city": "עיר א", "LAMAS_id": "1", "LAMAS_name": "רחוב א", "normalized_name": "רחוב א", "is_official": True},
                {"city": "עיר ב", "LAMAS_id": "1162", "LAMAS_name": "מבטחים", "normalized_name": "מבטחים", "is_official": True},
            ]
        )
        df = gpd.GeoDataFrame(
            {
                "osm_id": ["w1"],
                "osm_name": ["מבטחים"],
                "normalized_name": ["מבטחים"],
                "highway": ["residential"],
                "city": ["עיר א"],
                "status": ["NEEDS_AI"],
                "mapping_status": ["UNMATCHED"],
                "final_LAMAS_id": [pd.NA],
                "geometry": [LineString([(555, 500), (1455, 500)])],
            },
            crs="EPSG:2039",
        )
        out = detect_border_spillovers(df, "עיר א", lamas, polygons_gdf=polys)
        by_id = out.set_index("osm_id")
        self.assertEqual(by_id.loc["w1", "mapping_status"], "BORDER_SPILLOVER")
        self.assertEqual(by_id.loc["w1", "spillover_city"], "עיר ב")
        self.assertEqual(by_id.loc["w1", "spillover_LAMAS_id"], "1162")
        self.assertEqual(by_id.loc["w1", "spillover_LAMAS_name"], "מבטחים")

    def test_no_false_spillover_when_majority_stays_in_city(self):
        polys = self._polygons_b_c()
        # 60m in City A, 40m in City B -> majority in the current city.
        lamas = pd.DataFrame(
            [
                {"city": "עיר א", "LAMAS_id": "1", "LAMAS_name": "רחוב א", "normalized_name": "רחוב א", "is_official": True},
                {"city": "עיר ב", "LAMAS_id": "1162", "LAMAS_name": "רחוב מקומי", "normalized_name": "רחוב מקומי", "is_official": True},
            ]
        )
        df = gpd.GeoDataFrame(
            {
                "osm_id": ["w3"],
                "osm_name": ["רחוב מקומי"],
                "normalized_name": ["רחוב מקומי"],
                "highway": ["residential"],
                "city": ["עיר א"],
                "status": ["NEEDS_AI"],
                "mapping_status": ["UNMATCHED"],
                "final_LAMAS_id": [pd.NA],
                "geometry": [LineString([(400, 700), (1000, 700)])],
            },
            crs="EPSG:2039",
        )
        out = detect_border_spillovers(df, "עיר א", lamas, polygons_gdf=polys)
        by_id = out.set_index("osm_id")
        self.assertEqual(by_id.loc["w3", "mapping_status"], "UNMATCHED")


class TestBorderSpilloverConnectedAndVillageCluster(unittest.TestCase):
    """Regression tests for issues #42, #52, and #53."""

    def test_connected_national_street_continuation_spillover(self):
        # Issue #42: in-city segments lie mostly inside City A (144 m in A, 0 m in B),
        # while national_streets_gdf connects across a ~25 m roundabout gap to 550 m inside Village B.
        polys = gpd.GeoDataFrame(
            {
                "keys": [
                    frozenset({canonical_key("רעננה")}),
                    frozenset({canonical_key('גבעת ח"ן')}),
                ],
                "priority": [2, 0],
                "geometry": [box(0, 0, 1000, 1000), box(1050, 0, 2000, 1000)],
            },
            crs="EPSG:2039",
        )
        lamas = pd.DataFrame(
            [
                {"city": "רעננה", "LAMAS_id": "1", "LAMAS_name": "אחוזה", "normalized_name": "אחוזה", "is_official": True},
                {"city": 'גבעת ח"ן', "LAMAS_id": "101", "LAMAS_name": "פעמי אביב", "normalized_name": "פעמי אביב", "is_official": True},
            ]
        )
        df = gpd.GeoDataFrame(
            {
                "osm_id": ["w_in", "w_far"],
                "osm_name": ["פעמי אביב", "אחוזה"],
                "normalized_name": ["פעמי אביב", "אחוזה"],
                "highway": ["tertiary", "residential"],
                "city": ["רעננה", "רעננה"],
                "status": ["NEEDS_AI", "NEEDS_AI"],
                "mapping_status": ["UNMATCHED", "UNMATCHED"],
                "final_LAMAS_id": [pd.NA, pd.NA],
                "geometry": [
                    LineString([(856, 500), (1000, 500)]),  # 144 m inside Ra'anana
                    LineString([(100, 100), (200, 100)]),
                ],
            },
            crs="EPSG:2039",
        )
        # Connected continuation across 25 m gap (1000..1025) + 550 m inside Village B + far disconnected segment
        national_streets = gpd.GeoDataFrame(
            {
                "osm_id": ["w_in", "w_gap", "w_out", "w_disconnected"],
                "osm_name": ["פעמי אביב"] * 4,
                "geometry": [
                    LineString([(856, 500), (1000, 500)]),
                    LineString([(1025, 500), (1050, 500)]),
                    LineString([(1050, 500), (1600, 500)]),
                    LineString([(9000, 9000), (9900, 9000)]),
                ],
            },
            crs="EPSG:2039",
        )
        out = detect_border_spillovers(
            df,
            "רעננה",
            lamas,
            polygons_gdf=polys,
            national_streets_gdf=national_streets,
        )
        by_id = out.set_index("osm_id")
        self.assertEqual(by_id.loc["w_in", "mapping_status"], "BORDER_SPILLOVER")
        self.assertEqual(by_id.loc["w_in", "spillover_city"], 'גבעת ח"ן')
        self.assertEqual(by_id.loc["w_in", "spillover_LAMAS_id"], "101")
        self.assertEqual(by_id.loc["w_in", "spillover_LAMAS_name"], "פעמי אביב")
        # 144 / (144 + 25 + 550) ~= 20.0%
        self.assertLess(float(by_id.loc["w_in", "spillover_in_city_pct"]), 25.0)
        self.assertEqual(by_id.loc["w_far", "mapping_status"], "UNMATCHED")

    def test_same_regional_council_village_direct_and_cluster_spillover(self):
        # Issues #52 & #53:
        # Two priority=0 villages ("חיבת ציון" and "חרב לאת") inside the same regional council,
        # plus an outside priority=2 city ("חדרה") right next to "הארז" that also has "האלה" & "הארז" in LAMAS.
        polys = gpd.GeoDataFrame(
            {
                "keys": [
                    frozenset({canonical_key("חיבת ציון")}),
                    frozenset({canonical_key("חרב לאת")}),
                    frozenset({canonical_key("חדרה")}),
                ],
                "priority": [0, 0, 2],
                "geometry": [
                    box(0, 0, 1000, 1000),       # חיבת ציון
                    box(1002, 0, 2000, 1000),    # חרב לאת (2 m gap)
                    box(0, 1013, 1000, 2000),    # חדרה (13 m north of חיבת ציון)
                ],
            },
            crs="EPSG:2039",
        )
        regional_councils = gpd.GeoDataFrame(
            {
                "name": ["מועצה אזורית עמק חפר"],
                "geometry": [box(-100, -100, 2500, 1005)],
            },
            crs="EPSG:2039",
        )
        lamas = pd.DataFrame(
            [
                {"city": "חיבת ציון", "LAMAS_id": "102", "LAMAS_name": "הראשונים", "normalized_name": "הראשונים", "is_official": True},
                {"city": "חרב לאת", "LAMAS_id": "103", "LAMAS_name": "האלה", "normalized_name": "האלה", "is_official": True},
                {"city": "חרב לאת", "LAMAS_id": "104", "LAMAS_name": "הארז", "normalized_name": "הארז", "is_official": True},
                {"city": "חרב לאת", "LAMAS_id": "108", "LAMAS_name": "הדולב", "normalized_name": "הדולב", "is_official": True},
                {"city": "חדרה", "LAMAS_id": "106", "LAMAS_name": "האלה", "normalized_name": "האלה", "is_official": True},
                {"city": "חדרה", "LAMAS_id": "724", "LAMAS_name": "הארז", "normalized_name": "הארז", "is_official": True},
            ]
        )
        df = gpd.GeoDataFrame(
            {
                "osm_id": ["w173737202", "w173739085", "w_isolated"],
                "osm_name": ["האלה", "הארז", "הדולב"],
                "normalized_name": ["האלה", "הארז", "הדולב"],
                "highway": ["residential", "residential", "residential"],
                "city": ["חיבת ציון"] * 3,
                "status": ["NEEDS_AI"] * 3,
                "mapping_status": ["UNMATCHED"] * 3,
                "final_LAMAS_id": [pd.NA] * 3,
                "geometry": [
                    # האלה: mostly in חיבת ציון, crosses 12 m into חרב לאת
                    LineString([(600, 700), (1014, 700)]),
                    # הארז: 100% in חיבת ציון (97% inside in real data), touches האלה at (680,700), near חדרה at y=1000
                    LineString([(680, 700), (680, 1000)]),
                    # הדולב: isolated inside חיבת ציון, far from חרב לאת and from האלה/הארז
                    LineString([(200, 200), (300, 200)]),
                ],
            },
            crs="EPSG:2039",
        )
        out = detect_border_spillovers(
            df,
            "חיבת ציון",
            lamas,
            polygons_gdf=polys,
            regional_councils_gdf=regional_councils,
        )
        by_id = out.set_index("osm_id")

        self.assertEqual(by_id.loc["w173737202", "mapping_status"], "BORDER_SPILLOVER")
        self.assertEqual(by_id.loc["w173737202", "spillover_city"], "חרב לאת")
        self.assertEqual(by_id.loc["w173737202", "spillover_LAMAS_id"], "103")

        self.assertEqual(by_id.loc["w173739085", "mapping_status"], "BORDER_SPILLOVER")
        self.assertEqual(by_id.loc["w173739085", "spillover_city"], "חרב לאת")
        self.assertEqual(by_id.loc["w173739085", "spillover_LAMAS_id"], "104")

        self.assertEqual(by_id.loc["w_isolated", "mapping_status"], "UNMATCHED")

    def test_outside_regional_council_village_spillover(self):
        # Issue #72: Kiryat Bialik (prio=2) "שדרות עמיהוד" has ~1% inside the city,
        # ~44% inside priority=0 village Kfar Bialik, and ~99% inside Zevulun RC.
        polys = gpd.GeoDataFrame(
            {
                "keys": [
                    frozenset({canonical_key("קרית ביאליק")}),
                    frozenset({canonical_key("כפר ביאליק")}),
                ],
                "priority": [2, 0],
                "geometry": [
                    box(0, 0, 1000, 1000),
                    box(1000, 0, 1153, 1000),
                ],
            },
            crs="EPSG:2039",
        )
        regional_councils = gpd.GeoDataFrame(
            {
                "name": ["מועצה אזורית זבולון"],
                "geometry": [box(1000, -100, 2500, 1100)],
            },
            crs="EPSG:2039",
        )
        lamas = pd.DataFrame(
            [
                {"city": "קרית ביאליק", "LAMAS_id": "121", "LAMAS_name": "יהודה", "normalized_name": "יהודה", "is_official": True},
                {"city": "כפר ביאליק", "LAMAS_id": "113", "LAMAS_name": "עמיהוד", "normalized_name": "עמיהוד", "is_official": True},
            ]
        )
        df = gpd.GeoDataFrame(
            {
                "osm_id": ["w173253361"],
                "osm_name": ["שדרות עמיהוד"],
                "normalized_name": ["שדרות עמיהוד"],
                "highway": ["residential"],
                "city": ["קרית ביאליק"],
                "status": ["NEEDS_AI"],
                "mapping_status": ["UNMATCHED"],
                "final_LAMAS_id": [pd.NA],
                # 3 m in Kiryat Bialik (997..1000), 153 m in Kfar Bialik (1000..1153),
                # 190 m more in Zevulun RC (1153..1343) -> 343/346 = 99.1% in RC
                "geometry": [LineString([(997, 500), (1343, 500)])],
            },
            crs="EPSG:2039",
        )
        out = detect_border_spillovers(
            df,
            "קרית ביאליק",
            lamas,
            polygons_gdf=polys,
            regional_councils_gdf=regional_councils,
        )
        row = out.set_index("osm_id").loc["w173253361"]
        self.assertEqual(row["mapping_status"], "BORDER_SPILLOVER")
        self.assertEqual(row["spillover_city"], "כפר ביאליק")
        self.assertEqual(row["spillover_LAMAS_id"], "113")
        self.assertEqual(row["spillover_LAMAS_name"], "עמיהוד")

    def test_demotes_disconnected_false_positive_approved_spillover(self):
        # Issue #63: Givatayim "ח\"ן ביאליק" is 100% in-city for 519; "ביאליק" >500m away
        # crosses >50% into Ramat Gan and matches Ramat Gan's "ביאליק" (701).
        polys = gpd.GeoDataFrame(
            {
                "keys": [
                    frozenset({canonical_key("גבעתיים")}),
                    frozenset({canonical_key("רמת גן")}),
                ],
                "priority": [2, 2],
                "geometry": [box(0, 0, 1000, 1000), box(1000, 0, 2000, 1000)],
            },
            crs="EPSG:2039",
        )
        lamas = pd.DataFrame(
            [
                {"city": "גבעתיים", "LAMAS_id": "519", "LAMAS_name": 'ח"ן', "normalized_name": "חן", "is_official": True},
                {"city": "גבעתיים", "LAMAS_id": "519", "LAMAS_name": "ביאליק", "normalized_name": "ביאליק", "is_official": False},
                {"city": "רמת גן", "LAMAS_id": "701", "LAMAS_name": "ביאליק", "normalized_name": "ביאליק", "is_official": True},
            ]
        )
        df = gpd.GeoDataFrame(
            {
                "osm_id": ["w28582897", "w248990286"],
                "osm_name": ['ח"ן ביאליק', "ביאליק"],
                "normalized_name": ["חן ביאליק", "ביאליק"],
                "highway": ["residential", "tertiary"],
                "city": ["גבעתיים", "גבעתיים"],
                "status": ["CONFIDENT", "CONFIDENT"],
                "mapping_status": ["APPROVED_FUZZY", "APPROVED_FUZZY"],
                "final_LAMAS_id": ["519", "519"],
                "final_LAMAS_key": ["6300:519", "6300:519"],
                "final_city_code": ["6300", "6300"],
                "final_official_code": ["519", "519"],
                "final_is_official": [True, True],
                "geometry": [
                    LineString([(100, 100), (200, 100)]),     # 100% in-city anchor
                    LineString([(957, 500), (1057, 500)]),    # >500m away, 43% in GV, 57% in RG
                ],
            },
            crs="EPSG:2039",
        )
        out = detect_border_spillovers(df, "גבעתיים", lamas, polygons_gdf=polys)
        by_id = out.set_index("osm_id")
        self.assertEqual(by_id.loc["w28582897", "mapping_status"], "APPROVED_FUZZY")
        self.assertEqual(by_id.loc["w28582897", "final_LAMAS_id"], "519")
        self.assertEqual(by_id.loc["w248990286", "mapping_status"], "BORDER_SPILLOVER")
        self.assertEqual(by_id.loc["w248990286", "spillover_city"], "רמת גן")
        self.assertEqual(by_id.loc["w248990286", "spillover_LAMAS_id"], "701")
        self.assertTrue(pd.isna(by_id.loc["w248990286", "final_LAMAS_id"]))
        self.assertTrue(pd.isna(by_id.loc["w248990286", "final_LAMAS_key"]))
        self.assertTrue(pd.isna(by_id.loc["w248990286", "final_city_code"]))
        self.assertTrue(pd.isna(by_id.loc["w248990286", "final_official_code"]))
        self.assertTrue(pd.isna(by_id.loc["w248990286", "final_is_official"]))

    def test_boundary_gap_cluster_propagation_for_tamarindi(self):
        # Issue #91: Tamarindi lies 100% inside Rosh HaAyin's polygon, 4 m from
        # Kafr Qasim's polygon, touches Pass-1 spillover "אל מנאר", and is >50 m
        # from any approved Rosh HaAyin street.
        polys = gpd.GeoDataFrame(
            {
                "keys": [
                    frozenset({canonical_key("ראש העין")}),
                    frozenset({canonical_key("כפר קאסם")}),
                ],
                "priority": [2, 2],
                "geometry": [box(0, 0, 1000, 1000), box(1000, 0, 2000, 1000)],
            },
            crs="EPSG:2039",
        )
        lamas = pd.DataFrame(
            [
                {"city": "ראש העין", "LAMAS_id": "10", "LAMAS_name": "המלאכה", "normalized_name": "המלאכה", "is_official": True},
                {"city": "כפר קאסם", "LAMAS_id": "227", "LAMAS_name": "אל מנאר", "normalized_name": "אל מנאר", "is_official": True},
                {"city": "כפר קאסם", "LAMAS_id": "230", "LAMAS_name": "תמרינדי", "normalized_name": "תמרינדי", "is_official": True},
            ]
        )
        df = gpd.GeoDataFrame(
            {
                "osm_id": ["w_app", "w_manar", "w_tam"],
                "osm_name": ["המלאכה", "אל מנאר", "Tamarindi"],
                "normalized_name": ["המלאכה", "אל מנאר", "Tamarindi"],
                "highway": ["residential"] * 3,
                "city": ["ראש העין"] * 3,
                "status": ["CONFIDENT", "NEEDS_AI", "NEEDS_AI"],
                "mapping_status": ["APPROVED_FUZZY", "UNMATCHED", "UNMATCHED"],
                "final_LAMAS_id": ["10", pd.NA, pd.NA],
                "geometry": [
                    LineString([(100, 500), (800, 500)]),     # >100 m from Tamarindi
                    LineString([(996, 500), (1100, 500)]),    # Pass 1 spillover (>50% in Kfar Qasim)
                    LineString([(900, 500), (996, 500)]),     # Touches אל מנאר, 4 m from Kfar Qasim poly
                ],
            },
            crs="EPSG:2039",
        )
        out = detect_border_spillovers(df, "ראש העין", lamas, polygons_gdf=polys)
        by_id = out.set_index("osm_id")
        self.assertEqual(by_id.loc["w_manar", "mapping_status"], "BORDER_SPILLOVER")
        self.assertEqual(by_id.loc["w_tam", "mapping_status"], "BORDER_SPILLOVER")
        self.assertEqual(by_id.loc["w_tam", "spillover_city"], "כפר קאסם")
        self.assertEqual(by_id.loc["w_tam", "spillover_LAMAS_id"], "230")


if __name__ == "__main__":
    unittest.main()

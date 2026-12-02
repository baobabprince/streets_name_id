"""The pipeline's page generator emits the comparison-room settlement page."""
import json
import os
import re
import tempfile
import unittest

import geopandas as gpd
import pandas as pd
from shapely.geometry import LineString, MultiLineString

from generate_html import create_html_from_gdf
from settlement_page import ROOT, decode_line


def render(
    gdf,
    diagnostics=None,
    place="יישוב בדיקה",
    provenance=None,
    lamas_names_by_id=None,
    lamas_aliases_by_id=None,
):
    original_dir = os.getcwd()
    with tempfile.TemporaryDirectory() as output_dir:
        try:
            os.chdir(output_dir)
            create_html_from_gdf(
                gdf,
                place,
                diagnostics,
                provenance=provenance,
                lamas_names_by_id=lamas_names_by_id,
                lamas_aliases_by_id=lamas_aliases_by_id,
            )
            name = os.listdir("HTML")[0]
            with open(os.path.join("HTML", name), encoding="utf-8") as handle:
                return handle.read()
        finally:
            os.chdir(original_dir)


def block(html, name):
    match = re.search(rf'<script id="{name}" type="application/json">(.*?)</script>', html, re.S)
    return json.loads(match.group(1))


def two_streets():
    return gpd.GeoDataFrame(
        {
            "osm_name": ["רחוב יחיד", "רחוב חלקי"],
            "final_LAMAS_id": [None, 55],
            "best_LAMAS_name": [None, "חלקי"],
            "best_score": [None, 80.0],
            "status": ["NO_MATCH", "CONFIDENT"],
            "geometry": [
                LineString([(34.8, 32.0), (34.801, 32.001)]),
                LineString([(34.802, 32.0), (34.803, 32.001)]),
            ],
        },
        crs="EPSG:4326",
    )


class TestGenerateHtml(unittest.TestCase):
    def test_pipeline_output_is_the_comparison_room(self):
        html = render(two_streets(), {"total_osm_streets": 2, "total_lamas_streets": 2, "total_matched": 1})
        self.assertNotIn("@@", html)
        # Comparison room: OSM map, GovMap reference, full table, technical details.
        for marker in ('id="osm-map"', 'id="gov-map"', 'id="rows"', 'id="technical"'):
            self.assertIn(marker, html)
        # Not the earlier SVG layout.
        self.assertNotIn('id="street-map"', html)
        self.assertNotIn("map.js", html)
        self.assertNotIn("prototype", html)
        self.assertIn("<title>יישוב בדיקה ·", html)
        self.assertIn('<h1 id="page-title">יישוב בדיקה</h1>', html)
        # GovMap is never loaded from the HTML itself, only by the script.
        self.assertNotIn('src="https://www.govmap.gov.il', html)

    def test_shared_assets_are_local_and_content_hashed(self):
        html = render(two_streets())
        assets = re.findall(r'(?:src|href)="\.\./assets/([^"?]+)\?v=([a-f0-9]{16})"', html)
        self.assertEqual(
            sorted(path for path, _ in assets),
            sorted(
                [
                    "room.js",
                    "room.css",
                    "score-tools.js",
                    "report-tools.js",
                    "vendor/leaflet/leaflet.js",
                    "vendor/leaflet/leaflet.css",
                ]
            ),
        )
        import hashlib

        for path, digest in assets:
            self.assertEqual(digest, hashlib.sha256((ROOT / "assets" / path).read_bytes()).hexdigest()[:16])
        self.assertNotIn("unpkg.com", html)

    def test_unmatched_lamas_names_and_totals_are_embedded(self):
        diagnostics = {
            "total_osm_streets": 2,
            "total_lamas_streets": 2,
            "unmatched_lamas_street_names": ['"חדש" & ותיק'],
            "unmatched_lamas_count": 1,
        }
        html = render(two_streets(), diagnostics)
        room = block(html, "room-data")
        self.assertEqual(room["missingOfficial"], ['"חדש" & ותיק'])
        self.assertEqual(room["missingOfficialTotal"], 1)
        self.assertEqual(room["approvedOfficialCount"], 1)
        meta = block(html, "page-meta")
        self.assertIsInstance(meta["govmap"]["x"], int)
        self.assertIsInstance(meta["govmap"]["y"], int)
        self.assertEqual(meta["diagnostics"]["total_lamas_streets"], 2)

    def test_geometry_is_wgs84_per_record_including_multilines(self):
        gdf = gpd.GeoDataFrame(
            {
                "osm_name": ["רחוב יחיד", "רחוב מפוצל"],
                "final_LAMAS_id": [123, None],
                "best_score": [100, None],
                "geometry": [
                    LineString([(34.8, 32.0), (34.801, 32.001)]),
                    MultiLineString([[(34.802, 32.0), (34.803, 32.001)], [(34.804, 32.0), (34.805, 32.001)]]),
                ],
            },
            crs="EPSG:4326",
        ).to_crs(epsg=3857)
        html = render(gdf)
        room = block(html, "room-data")
        records = block(html, "street-records")
        self.assertEqual(room["geometryEncoding"], "delta-e5")
        self.assertEqual([len(lines) for lines in room["geometry"]], [1, 2])
        self.assertEqual([r[0] for r in records], ["perfect", "unmatched"])
        first = decode_line(room["geometry"][0][0])
        self.assertAlmostEqual(first[0][0], 32.0, places=4)
        self.assertAlmostEqual(first[0][1], 34.8, places=4)
        self.assertAlmostEqual(first[1][1], 34.801, places=4)

    def test_ai_approved_matches_keep_final_id(self):
        gdf = gpd.GeoDataFrame(
            {
                "osm_name": ["רחוב ליה"],
                "best_LAMAS_name": ["רחוב הרצל"],
                "final_LAMAS_id": ["123"],
                "ai_suggested_LAMAS_id": ["123"],
                "ai_confidence": [0.88],
                "mapping_status": ["APPROVED_AI"],
                "geometry": [LineString([(34.8, 32.0), (34.801, 32.001)])],
            },
            crs="EPSG:4326",
        )
        records = block(render(gdf), "street-records")
        self.assertEqual(records, [["ai", "רחוב ליה", "רחוב הרצל", "123", "", "123", 0.88, "", ""]])

    def test_unmatched_infrastructure_names_are_non_addressable(self):
        """Issue #47: infra that failed matching is not reported as unmatched."""
        gdf = gpd.GeoDataFrame(
            {
                "osm_name": [
                    "כיכר העיר",
                    "ככר המדינה",
                    "כביש ביטחון",
                    "חיבור לכביש ביטחון",
                    "השביל ההיקפי",
                    "רחוב הביטחון",
                    "רחוב רגיל",
                ],
                "final_LAMAS_id": [None, 77, None, None, None, None, None],
                "best_LAMAS_name": [None, "המדינה", None, None, None, None, None],
                "best_score": [None, 100, None, None, None, None, None],
                "geometry": [
                    LineString([(34.8 + i / 100, 32.0), (34.801 + i / 100, 32.001)])
                    for i in range(7)
                ],
            },
            crs="EPSG:4326",
        )
        records = block(render(gdf), "street-records")
        statuses = {r[1]: r[0] for r in records}
        self.assertEqual(statuses["כיכר העיר"], "non-addressable")
        # Matched infrastructure keeps its approved status.
        self.assertEqual(statuses["ככר המדינה"], "perfect")
        self.assertEqual(statuses["כביש ביטחון"], "non-addressable")
        self.assertEqual(statuses["חיבור לכביש ביטחון"], "non-addressable")
        self.assertEqual(statuses["השביל ההיקפי"], "non-addressable")
        # A real street named after security stays unmatched.
        self.assertEqual(statuses["רחוב הביטחון"], "unmatched")
        self.assertEqual(statuses["רחוב רגיל"], "unmatched")

    def test_highway_based_non_addressable_requires_all_segments(self):
        gdf = gpd.GeoDataFrame(
            {
                "osm_name": ["כביש 4", "כביש 4", "דרך עפר", "דרך עפר"],
                "highway": ["military", "military", "service", "residential"],
                "final_LAMAS_id": [None, None, None, None],
                "geometry": [
                    LineString([(34.8 + i / 100, 32.0), (34.801 + i / 100, 32.001)])
                    for i in range(4)
                ],
            },
            crs="EPSG:4326",
        )
        records = block(render(gdf), "street-records")
        statuses = {r[1]: r[0] for r in records}
        self.assertEqual(statuses["כביש 4"], "non-addressable")
        self.assertEqual(statuses["דרך עפר"], "unmatched")

    def test_segments_of_one_street_share_a_record(self):
        gdf = gpd.GeoDataFrame(
            {
                "osm_name": ["שדרות רוטשילד", "שדרות רוטשילד"],
                "final_LAMAS_id": [123, 123],
                "best_LAMAS_name": ["רוטשילד", "רוטשילד"],
                "best_score": [93.4, 93.4],
                "geometry": [
                    LineString([(34.8, 32.0), (34.801, 32.001)]),
                    LineString([(34.802, 32.0), (34.803, 32.001)]),
                ],
            },
            crs="EPSG:4326",
        )
        html = render(gdf)
        records = block(html, "street-records")
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0][:5], ["partial", "שדרות רוטשילד", "רוטשילד", "123", 93.4])
        self.assertEqual(len(block(html, "room-data")["geometry"][0]), 2)
        self.assertEqual(block(html, "page-meta")["counts"]["partial"], 1)

    def test_names_cannot_break_out_of_json_blocks(self):
        gdf = two_streets()
        gdf.loc[0, "osm_name"] = "</script><b>x"
        html = render(gdf)
        self.assertNotIn("</script><b>", html)
        self.assertEqual(block(html, "street-records")[0][1], "</script><b>x")

    def test_report_without_geometry_still_renders_table(self):
        df = pd.DataFrame({"osm_name": ["רחוב"], "final_LAMAS_id": [1], "best_score": [100]})
        html = render(df, {"total_osm_streets": 1, "total_lamas_streets": 1})
        room = block(html, "room-data")
        self.assertEqual(room["geometry"], [[]])
        self.assertNotIn("govmap", block(html, "page-meta"))

    def test_mirrored_lamas_parentheses_are_displayed_correctly(self):
        html = render(two_streets(), place="גבעת חיים )איחוד(")
        self.assertIn('<h1 id="page-title">גבעת חיים (איחוד)</h1>', html)

    def test_osm_ids_are_embedded_and_edit_link_slot_exists(self):
        gdf = gpd.GeoDataFrame(
            {
                "osm_id": ["w111", "w222", "w333"],
                "osm_name": ["הרצל", "הרצל", "זבוטינסקי"],
                "final_LAMAS_id": ["10", "10", ""],
                "best_score": [100, 100, 75],
                "geometry": [
                    LineString([(34.8, 32.0), (34.801, 32.001)]),
                    LineString([(34.801, 32.001), (34.802, 32.002)]),
                    LineString([(34.803, 32.0), (34.804, 32.001)]),
                ],
            },
            crs="EPSG:4326",
        )
        html = render(gdf)
        room = block(html, "room-data")
        self.assertEqual(room["osmIds"], [["w111", "w222"], ["w333"]])
        self.assertIn('id="edit-osm"', html)

    def test_match_info_captures_procedure_metadata_and_stays_sparse(self):
        gdf = gpd.GeoDataFrame(
            {
                "osm_id": ["w1", "w2", "w3"],
                "osm_name": ["הרצל", "אלכסנדר הייג", "כיכר הדואר"],
                "osm_name_original": ["הרצל", "אלכסנדר איג", "כיכר הדואר"],
                "osm_name_normalized": ["הרצל", "אלכסנדר הייג", "ככר הדאר"],
                "final_LAMAS_id": ["10", "4597", ""],
                "LAMAS_name": ["הרצל", "איג אלכסנדר", ""],
                "best_score": [100.0, 62.0, 58.0],
                "status": ["CONFIDENT", "APPROVED_AI", "NO_MATCH"],
                "ai_suggested_LAMAS_id": ["", "4597", "999"],
                "ai_confidence": [None, 0.88, 0.61],
                "ai_method": ["", "openrouter:perplexity/pplx-decider-v1.3:free", "openrouter:perplexity/pplx-decider-v1.3:free"],
                "ai_reasoning": ["", "OpenRouter selected s_1", "OpenRouter filtered:low_confidence(0.61)"],
                "geometry": [
                    LineString([(34.8, 32.0), (34.801, 32.001)]),
                    LineString([(34.801, 32.001), (34.802, 32.002)]),
                    LineString([(34.803, 32.0), (34.804, 32.001)]),
                ],
            },
            crs="EPSG:4326",
        )
        html = render(
            gdf,
            lamas_names_by_id={"999": "הדואר"},
            lamas_aliases_by_id={"10": ["רחוב הרצל", "הרצל"]},
        )
        room = block(html, "room-data")
        self.assertIn('id="selected-steps"', html)
        self.assertEqual(room["matchInfo"][0], [])
        self.assertEqual(room["matchInfo"][1][:3], ["אלכסנדר איג", "", "or"])
        self.assertEqual(room["matchInfo"][2], ["", "ככר הדאר", "or", "filtered:low_confidence(0.61)", "הדואר", 0.61])

        alias_gdf = gpd.GeoDataFrame(
            {
                "osm_id": ["w41820163"],
                "osm_name": ["א נחל"],
                "osm_name_original": ["אל ח'יאם"],
                "normalized_name": ["א נחל"],
                "final_LAMAS_id": ["5660"],
                "best_LAMAS_name": ["א נח'יל"],
                "best_score": [100.0],
                "status": ["CONFIDENT"],
                "geometry": [LineString([(35.2, 31.78), (35.201, 31.781)])],
            },
            crs="EPSG:4326",
        )
        alias_room = block(
            render(alias_gdf, lamas_aliases_by_id={"5660": ["א נח'יל", "א נחל"]}),
            "room-data",
        )
        self.assertEqual(alias_room["matchInfo"][0], ["אל ח'יאם", "", "", "", "", "", "א נחל"])

        minimal_room = block(render(two_streets()), "room-data")
        self.assertNotIn("matchInfo", minimal_room)

    def test_border_spillover_status_metadata_and_coverage(self):
        gdf = gpd.GeoDataFrame(
            {
                "osm_id": ["w1", "w2"],
                "osm_name": ["שחם", "מבטחים"],
                "final_LAMAS_id": ["156", ""],
                "best_LAMAS_name": ["שחם", "המכבים"],
                "best_score": [100.0, 66.7],
                "mapping_status": ["APPROVED_FUZZY", "BORDER_SPILLOVER"],
                "spillover_city": ["", "פתח תקווה"],
                "spillover_LAMAS_id": ["", "1162"],
                "spillover_LAMAS_name": ["", "מבטחים"],
                "spillover_in_city_pct": [None, 9.7],
                "geometry": [
                    LineString([(34.85, 32.09), (34.851, 32.091)]),
                    LineString([(34.852, 32.09), (34.853, 32.091)]),
                ],
            },
            crs="EPSG:4326",
        )
        html = render(
            gdf,
            diagnostics={
                "total_osm_streets": 2,
                "total_lamas_streets": 1,
                "total_matched": 1,
                "border_spillover_osm_streets": 1,
            },
        )
        meta = block(html, "page-meta")
        records = block(html, "street-records")
        room = block(html, "room-data")
        self.assertEqual(meta["counts"]["border-spillover"], 1)
        self.assertEqual(meta["diagnostics"]["border_spillover_osm_streets"], 1)
        self.assertEqual(meta["match_pct"], 100.0)
        self.assertEqual(records[1][0], "border-spillover")
        self.assertEqual(records[1][3], "")
        self.assertEqual(room["matchInfo"][1][7], ["פתח תקווה", "1162", "מבטחים", 9.7])


if __name__ == "__main__":
    unittest.main()

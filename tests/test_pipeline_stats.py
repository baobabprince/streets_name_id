
import json
import os
import re
import sys
import tempfile
import unittest
from unittest.mock import patch

import geopandas as gpd
import pandas as pd
from shapely.geometry import LineString, Point

# Add the root directory to the Python path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

import pipeline
from pipeline import PipelineStatus, calculate_diagnostics

class TestPipelineStats(unittest.TestCase):
    def test_ai_approved_matches_are_counted_in_total_matched(self):
        lamas_data = pd.DataFrame(
            {
                "LAMAS_name": ["רחוב מאושר", "רחוב ליה", "רחוב חסר"],
                "LAMAS_id": ["101", "202", "303"],
                "city": ["יישוב בדיקה", "יישוב בדיקה", "יישוב בדיקה"],
            }
        )
        diagnostic_data = pd.DataFrame(
            {
                "normalized_name": ["מאושר", "ליה"],
                "status": ["CONFIDENT", "NEEDS_AI"],
                "mapping_status": ["APPROVED_FUZZY", "APPROVED_AI"],
                "final_LAMAS_id": ["101", "202"],
                "ai_suggested_LAMAS_id": [None, "202"],
            }
        )
        osm_gdf = gpd.GeoDataFrame(
            {
                "normalized_name": ["מאושר", "ליה"],
                "geometry": [Point(34.8, 32.0), Point(34.81, 32.0)],
            },
            crs="EPSG:4326",
        )

        diagnostics = calculate_diagnostics(lamas_data, diagnostic_data, osm_gdf)

        self.assertEqual(diagnostics["total_matched"], 2)
        self.assertEqual(diagnostics["confident_matches"], 1)
        self.assertEqual(diagnostics["ai_resolved_matches"], 1)
        self.assertEqual(diagnostics["unmatched_osm_streets"], 0)
        self.assertEqual(diagnostics["unmatched_lamas_count"], 1)

    def test_unmatched_lamas_street_with_multiple_names(self):
        """
        Tests that if a LAMAS street has multiple name variations (e.g., 'רחוב הניצנים' and
        'סמ הניצנים') and one of them is matched, the other name variation does not
        incorrectly appear in the 'unmatched' list.
        """
        # --- Mock LAMAS Data ---
        # A single unique LAMAS ID (123) has two different names.
        # Legacy cache without status metadata: every unique id counts.
        lamas_data = {
            'LAMAS_name': ['רחוב הניצנים', 'סמ הניצנים', 'רחוב אחר'],
            'LAMAS_id': [123, 123, 567],
            'city': ['אבן יהודה', 'אבן יהודה', 'אבן יהודה']
        }
        lamas_in_city_df = pd.DataFrame(lamas_data)

        # --- Mock OSM and Diagnostic Data ---
        # OSM street 'הניצנים' is successfully matched to LAMAS ID 123.
        diagnostic_data = {
            'osm_name': ['הניצנים', 'רחוב לא תואם'],
            'normalized_name': ['הניצנים', 'לא תואם'],
            'final_LAMAS_id': ['123', None],
            'status': ['CONFIDENT', 'NO_MATCH']
        }
        diagnostic_df_full = pd.DataFrame(diagnostic_data)

        # A minimal GeoDataFrame is needed for the function call.
        osm_gdf = gpd.GeoDataFrame({
            'osm_name': ['הניצנים', 'רחוב לא תואם', 'רחוב נוסף'],
            'normalized_name': ['הניצנים', 'לא תואם', 'נוסף'],
            'geometry': [Point(1, 1), Point(2, 2), Point(3, 3)]
        })

        # --- Run the function to be tested ---
        diagnostics = calculate_diagnostics(lamas_in_city_df, diagnostic_df_full, osm_gdf)

        # --- Assertions ---
        # The 'unmatched_lamas_street_names' list should only contain 'רחוב אחר'.
        # 'סמ הניצנים' should NOT be in this list because its LAMAS ID (123) was matched.
        self.assertNotIn('סמ הניצנים', diagnostics['unmatched_lamas_street_names'])
        self.assertIn('רחוב אחר', diagnostics['unmatched_lamas_street_names'])
        self.assertEqual(diagnostics['unmatched_lamas_count'], 1)

    def test_status_metadata_counts_four_digit_official_ids_and_ignores_synonyms(self):
        lamas_in_city_df = pd.DataFrame({
            "LAMAS_id": ["1457", "1457", "9000"],
            "LAMAS_key": ["3000:1457", "3000:1457", "3000:9000"],
            "LAMAS_name": ["רחוב רשמי", "שם נרדף", "רחוב אחר"],
            "city": ["עיר בדיקה"] * 3,
            "street_name_status": [
                "official", "synonym of 1457", "official",
            ],
            "is_official": [True, False, True],
        })
        diagnostic_df_full = pd.DataFrame({
            "normalized_name": ["רשמי", "לא תואם"],
            "final_LAMAS_id": ["1457", None],
            "final_LAMAS_key": ["3000:1457", None],
            "ai_suggested_LAMAS_id": [None, None],
        })
        osm_gdf = gpd.GeoDataFrame({
            "normalized_name": ["רשמי", "לא תואם"],
            "geometry": [Point(1, 1), Point(2, 2)],
        })

        diagnostics = calculate_diagnostics(
            lamas_in_city_df, diagnostic_df_full, osm_gdf
        )

        self.assertEqual(diagnostics["total_lamas_streets"], 2)
        self.assertEqual(diagnostics["unmatched_lamas_count"], 1)
        self.assertNotIn("שם נרדף", diagnostics["unmatched_lamas_street_names"])
        self.assertIn("רחוב אחר", diagnostics["unmatched_lamas_street_names"])

    def test_pipeline_preserves_highway_for_html_non_addressable(self):
        """Issue #38: diagnostic_df_full preserves highway so footways render as non-addressable."""
        osm_gdf = gpd.GeoDataFrame(
            {
                "osm_id": ["w1", "w2"],
                "osm_name": ["הרצל", "קברי בית דוד"],
                "highway": ["residential", "footway"],
                "city": ["עיר בדיקה", "עיר בדיקה"],
                "geometry": [
                    LineString([(35.2, 31.77), (35.201, 31.77)]),
                    LineString([(35.202, 31.77), (35.203, 31.77)]),
                ],
            },
            crs="EPSG:4326",
        )
        lamas_df = pd.DataFrame(
            {
                "LAMAS_id": ["10", "474"],
                "LAMAS_name": ["הרצל", "בית דוד"],
                "city": ["עיר בדיקה", "עיר בדיקה"],
                "street_name_status": ["official", "official"],
                "is_official": [True, True],
            }
        )
        saved = {}
        orig_cwd = os.getcwd()
        with tempfile.TemporaryDirectory() as tmp:
            try:
                os.chdir(tmp)
                with (
                    patch.object(pipeline, "load_or_fetch_LAMAS", return_value=lamas_df),
                    patch.object(pipeline, "load_or_fetch_osm", return_value=osm_gdf),
                    patch.object(
                        pipeline,
                        "save_intermediate_df",
                        side_effect=lambda df, name, place: saved.setdefault(name, df.copy()),
                    ),
                ):
                    status = pipeline.run_pipeline(
                        "עיר בדיקה", use_ai=False, skip_html=False
                    )
                html_path = os.path.join(tmp, "HTML", "עיר_בדיקה_roads.html")
                html = open(html_path, encoding="utf-8").read()
            finally:
                os.chdir(orig_cwd)

        self.assertEqual(status, PipelineStatus.SUCCESS)
        diag_df = saved["diagnostic_report"].set_index("osm_id")
        self.assertIn("highway", diag_df.columns)
        self.assertEqual(diag_df.loc["w2", "highway"], "footway")
        meta = json.loads(
            re.search(r'<script id="page-meta" type="application/json">(.*?)</script>', html, re.S).group(1)
        )
        records = json.loads(
            re.search(r'<script id="street-records" type="application/json">(.*?)</script>', html, re.S).group(1)
        )
        statuses = {r[1]: r[0] for r in records}
        self.assertEqual(statuses["קברי בית דוד"], "non-addressable")
        self.assertEqual(meta["counts"]["non-addressable"], 1)
        self.assertEqual(meta["counts"]["unmatched"], 0)
        self.assertEqual(meta["diagnostics"]["non_addressable_osm_streets"], 1)


if __name__ == '__main__':
    unittest.main()

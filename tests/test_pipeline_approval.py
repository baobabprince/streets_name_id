import unittest
from unittest.mock import Mock, patch

import geopandas as gpd
import pandas as pd
from shapely.geometry import LineString

import pipeline
from pipeline import PipelineStatus, _finalize_mappings


class TestPipelineApproval(unittest.TestCase):
    def test_numeric_gate_keeps_numbered_alley_distinct_and_folds_digits(self):
        self.assertTrue(pipeline._digits_compatible("א זהרה סמטה 4", "אל-ט'הרה סמ4"))
        self.assertTrue(pipeline._digits_compatible("א זהרה סמטה ٤", "אל-ט'הרה סמ۴"))
        self.assertFalse(pipeline._digits_compatible("א זהרה סמטה 4", "א זהרה"))
        self.assertFalse(pipeline._digits_compatible("א זהרה סמטה 4", "אל-ט'הרה סמ3"))
        self.assertFalse(pipeline._digits_compatible("גדוד 21 רחוב 4", "גדוד 22 רחוב 4"))
        self.assertFalse(pipeline._digits_compatible("רחוב ללא מספר", "רחוב 4"))

    def test_finalize_mappings_approves_fuzzy_and_verified_ai_matches(self):
        candidates = pd.DataFrame(
            {
                "osm_id": ["fuzzy", "ai", "miss"],
                "normalized_name": ["רחוב הרצל", "דוד בן גוריון", "רחוב לא קיים"],
                "status": ["CONFIDENT", "NEEDS_AI", "NEEDS_AI"],
                "best_score": [95.0, 82.0, 20.0],
                "best_LAMAS_id": ["101", "202", "999"],
                "best_LAMAS_name": ["רחוב הרצל", "בן גוריון", "שם שגוי"],
            }
        )
        ai_decisions = pd.DataFrame(
            {
                "osm_id": ["ai", "miss"],
                "ai_suggested_LAMAS_id": ["202", None],
                "ai_confidence": [0.89, 0.9],
                "ai_reasoning": ["Laya selected street_2", "Laya selected no_match"],
                "ai_method": ["local_laya", "local_laya"],
            }
        )

        merged, approved = _finalize_mappings(
            candidates,
            ai_decisions,
            lamas_name_by_id={"101": "רחוב הרצל", "202": "שדרות בן גוריון"},
            city_name="עיר בדיקה",
        )

        by_id = merged.set_index("osm_id")
        self.assertEqual(by_id.loc["fuzzy", "mapping_status"], "APPROVED_FUZZY")
        self.assertEqual(by_id.loc["ai", "mapping_status"], "APPROVED_AI")
        self.assertEqual(by_id.loc["ai", "best_LAMAS_name"], "שדרות בן גוריון")
        self.assertEqual(by_id.loc["miss", "mapping_status"], "UNMATCHED")

        approved_by_id = approved.set_index("osm_id")["final_LAMAS_id"].to_dict()
        self.assertEqual(approved_by_id, {"fuzzy": "101", "ai": "202"})

    def test_finalize_mappings_rejects_magnets_and_guardrail_violations(self):
        candidates = pd.DataFrame(
            {
                "osm_id": [
                    "low-conf",
                    "low-sim",
                    "digit-mismatch",
                    "city-name",
                    "mag-1",
                    "mag-2",
                    "mag-3",
                    "multi-seg-a",
                    "multi-seg-b",
                    "multi-seg-c",
                ],
                "normalized_name": [
                    "דוד בן גוריון",
                    "אלקטרה מול הנוף",
                    "גדוד 21",
                    "צומת יודפת",
                    "סמטת האלון",
                    "דרך האלון",
                    "שביל האלון",
                    "סמטת אורן",
                    "סמטת אורן",
                    "סמטת אורן",
                ],
                "status": ["NEEDS_AI"] * 10,
                "best_score": [82.0] * 10,
                "best_LAMAS_id": [
                    "202",  # conf 0.65 < override 0.80
                    "303",  # core_wratio < override 80
                    "404",  # 21 != 22
                    "505",  # LAMAS name equals city_name
                    "606",  # 3 unique streets -> post_hits > 2
                    "606",
                    "606",
                    "707",  # 3 segments of SAME normalized_name -> 1 unique street (OK!)
                    "707",
                    "707",
                ],
                "best_LAMAS_name": [
                    "בן גוריון",
                    "בנין המשטרה",
                    "גדוד 22",
                    "יודפת",
                    "האלון",
                    "האלון",
                    "האלון",
                    "אורן",
                    "אורן",
                    "אורן",
                ],
            }
        )
        ai_decisions = pd.DataFrame(
            {
                "osm_id": candidates["osm_id"].tolist(),
                "ai_suggested_LAMAS_id": [
                    "202",
                    "303",
                    "404",
                    "505",
                    "606",
                    "606",
                    "606",
                    "707",
                    "707",
                    "707",
                ],
                "ai_confidence": [
                    0.65,
                    0.98,
                    0.95,
                    0.99,
                    0.95,
                    0.95,
                    0.95,
                    0.85,
                    0.85,
                    0.85,
                ],
                "ai_reasoning": ["Laya"] * 10,
                "ai_method": ["local_laya"] * 10,
            }
        )
        lamas_names = {
            "202": "בן גוריון",
            "303": "בנין המשטרה",
            "404": "גדוד 22",
            "505": "יודפת",
            "606": "האלון",
            "707": "אורן",
        }

        merged, approved = _finalize_mappings(
            candidates,
            ai_decisions,
            lamas_name_by_id=lamas_names,
            city_name="יודפת",
        )
        by_id = merged.set_index("osm_id")
        for rejected in (
            "low-conf",
            "low-sim",
            "digit-mismatch",
            "city-name",
            "mag-1",
            "mag-2",
            "mag-3",
        ):
            self.assertEqual(by_id.loc[rejected, "mapping_status"], "UNMATCHED", rejected)
            self.assertIn("[filtered:", by_id.loc[rejected, "ai_reasoning"])
        # The rejections carry gate-specific reasons: 'low-conf' fails the
        # agreement confidence threshold (0.70) and 'low-sim' the agreement
        # core-WRatio threshold (75.0). Override rejections are covered by
        # their dedicated tests below.
        self.assertIn("low_confidence(0.65<0.70)", by_id.loc["low-conf", "ai_reasoning"])
        self.assertIn("low_core_wratio(23.1<75.0)", by_id.loc["low-sim", "ai_reasoning"])

        # Same street split into 3 OSM segments counts as 1 unique street hit -> APPROVED_AI
        for seg in ("multi-seg-a", "multi-seg-b", "multi-seg-c"):
            self.assertEqual(by_id.loc[seg, "mapping_status"], "APPROVED_AI")
        self.assertEqual(set(approved["osm_id"]), {"multi-seg-a", "multi-seg-b", "multi-seg-c"})

    def test_override_with_strong_evidence_beats_wrong_fuzzy_top1(self):
        # The fuzzy stage picked a wrong top-1 ("שם שגוי"); Laya disagrees and
        # proposes 202 with strong confidence — the override is approved.
        candidates = pd.DataFrame(
            {
                "osm_id": ["override"],
                "normalized_name": ["דוד בן גוריון"],
                "status": ["NEEDS_AI"],
                "best_score": [42.0],
                "best_LAMAS_id": ["999"],
                "best_LAMAS_name": ["שם שגוי"],
            }
        )
        ai_decisions = pd.DataFrame(
            {
                "osm_id": ["override"],
                "ai_suggested_LAMAS_id": ["202"],
                "ai_confidence": [0.85],
                "ai_reasoning": ["Laya selected street_2"],
                "ai_method": ["local_laya"],
            }
        )

        merged, approved = _finalize_mappings(
            candidates,
            ai_decisions,
            lamas_name_by_id={"999": "שם שגוי", "202": "בן גוריון"},
            city_name="עיר בדיקה",
        )

        row = merged.set_index("osm_id").loc["override"]
        self.assertEqual(row["mapping_status"], "APPROVED_AI")
        self.assertEqual(row["best_LAMAS_name"], "בן גוריון")
        self.assertEqual(approved.set_index("osm_id").loc["override", "final_LAMAS_id"], "202")

    def test_override_rejected_below_strict_confidence(self):
        # 0.79 confidence would pass the agreement gate (0.70) but not the
        # override gate (0.80) because the AI contradicts the fuzzy top-1.
        candidates = pd.DataFrame(
            {
                "osm_id": ["weak-override"],
                "normalized_name": ["דוד בן גוריון"],
                "status": ["NEEDS_AI"],
                "best_score": [42.0],
                "best_LAMAS_id": ["999"],
                "best_LAMAS_name": ["שם שגוי"],
            }
        )
        ai_decisions = pd.DataFrame(
            {
                "osm_id": ["weak-override"],
                "ai_suggested_LAMAS_id": ["202"],
                "ai_confidence": [0.79],
                "ai_reasoning": ["Laya selected street_2"],
                "ai_method": ["local_laya"],
            }
        )

        merged, approved = _finalize_mappings(
            candidates,
            ai_decisions,
            lamas_name_by_id={"999": "שם שגוי", "202": "בן גוריון"},
            city_name="עיר בדיקה",
        )

        row = merged.set_index("osm_id").loc["weak-override"]
        self.assertEqual(row["mapping_status"], "UNMATCHED")
        self.assertIn("override_low_confidence", row["ai_reasoning"])
        self.assertTrue(approved.empty)

    def test_agreement_gate_unchanged(self):
        # When Laya agrees with the fuzzy top-1, the original thresholds
        # (0.70 confidence / 75.0 core WRatio) still apply.
        def finalize_with_conf(ai_conf):
            candidates = pd.DataFrame(
                {
                    "osm_id": ["agree"],
                    "normalized_name": ["רחוב הרצל"],
                    "status": ["NEEDS_AI"],
                    "best_score": [80.0],
                    "best_LAMAS_id": ["101"],
                    "best_LAMAS_name": ["הרצל"],
                }
            )
            ai_decisions = pd.DataFrame(
                {
                    "osm_id": ["agree"],
                    "ai_suggested_LAMAS_id": ["101"],
                    "ai_confidence": [ai_conf],
                    "ai_reasoning": ["Laya selected street_1"],
                    "ai_method": ["local_laya"],
                }
            )
            merged, _ = _finalize_mappings(
                candidates,
                ai_decisions,
                lamas_name_by_id={"101": "הרצל"},
                city_name="עיר בדיקה",
            )
            return merged.set_index("osm_id").loc["agree"]

        self.assertEqual(finalize_with_conf(0.70)["mapping_status"], "APPROVED_AI")
        self.assertEqual(finalize_with_conf(0.69)["mapping_status"], "UNMATCHED")

    def test_core_gate_scores_against_the_best_alias_of_the_lamas_id(self):
        # The LAMAS display name is one alias among several; the gate must
        # score the OSM name against the best alias of the matched id, so a
        # bad alphabetical display pick cannot sink a correct match.
        candidates = pd.DataFrame(
            {
                "osm_id": ["alias"],
                "normalized_name": ["האלון"],
                "status": ["NEEDS_AI"],
                "best_score": [80.0],
                "best_LAMAS_id": ["101"],
                "best_LAMAS_name": ["בנין המשטרה"],
            }
        )
        ai_decisions = pd.DataFrame(
            {
                "osm_id": ["alias"],
                "ai_suggested_LAMAS_id": ["101"],
                "ai_confidence": [0.9],
                "ai_reasoning": ["Laya selected street_1"],
                "ai_method": ["local_laya"],
            }
        )
        common_kwargs = dict(
            lamas_name_by_id={"101": "בנין המשטרה"},
            city_name="עיר בדיקה",
        )

        # Display alias alone scores 30.0 -> rejected.
        merged_only, _ = _finalize_mappings(candidates, ai_decisions, **common_kwargs)
        self.assertEqual(
            merged_only.set_index("osm_id").loc["alias", "mapping_status"], "UNMATCHED"
        )

        # With the full alias list the best alias ("האלון") scores 100 -> approved.
        merged_alias, approved_alias = _finalize_mappings(
            candidates,
            ai_decisions,
            lamas_aliases_by_id={"101": ["בנין המשטרה", "האלון"]},
            **common_kwargs,
        )
        self.assertEqual(
            merged_alias.set_index("osm_id").loc["alias", "mapping_status"], "APPROVED_AI"
        )
        self.assertEqual(set(approved_alias["osm_id"]), {"alias"})

    def test_pipeline_sends_all_below_90_streets_in_city_to_laya_and_approves(self):
        osm_gdf = gpd.GeoDataFrame(
            {
                "osm_id": ["osm-exact", "osm-low"],
                "osm_name": ["הרצל", "דוד בן גוריון"],
                "city": ["יישוב בדיקה", "יישוב בדיקה"],
                "geometry": [
                    LineString([(34.80, 32.00), (34.801, 32.00)]),
                    LineString([(34.802, 32.00), (34.803, 32.00)]),
                ],
            },
            crs="EPSG:4326",
        )
        lamas_df = pd.DataFrame(
            {
                "LAMAS_id": ["101", "202"],
                "LAMAS_name": ["הרצל", "בן גוריון"],
                "city": ["יישוב בדיקה", "יישוב בדיקה"],
            }
        )
        resolver = Mock()
        resolver.resolve_city.return_value = {
            "דוד בן גוריון": {
                "lamas_id": "202",
                "confidence": 0.91,
                "reasoning": "Laya selected street_2",
                "method": "local_laya",
            }
        }
        saved = {}

        with (
            patch.object(pipeline, "load_or_fetch_LAMAS", return_value=lamas_df),
            patch.object(pipeline, "load_or_fetch_osm", return_value=osm_gdf),
            patch.object(pipeline, "_get_laya_resolver", return_value=resolver),
            patch.object(
                pipeline,
                "save_intermediate_df",
                side_effect=lambda df, name, place: saved.setdefault(name, df.copy()),
            ),
        ):
            status = pipeline.run_pipeline(
                "יישוב בדיקה",
                use_ai=True,
                skip_html=True,
            )

        self.assertEqual(status, PipelineStatus.SUCCESS)
        resolver.resolve_city.assert_called_once_with(
            "יישוב בדיקה",
            ["דוד בן גוריון"],
            {"101": ["הרצל"], "202": ["בן גוריון"]},
        )

        diagnostic = saved["diagnostic_report"].set_index("osm_id")
        self.assertEqual(diagnostic.loc["osm-exact", "mapping_status"], "APPROVED_FUZZY")
        self.assertEqual(diagnostic.loc["osm-exact", "final_LAMAS_id"], "101")
        self.assertEqual(diagnostic.loc["osm-low", "mapping_status"], "APPROVED_AI")
        self.assertEqual(diagnostic.loc["osm-low", "final_LAMAS_id"], "202")
        self.assertEqual(diagnostic.loc["osm-low", "best_LAMAS_name"], "בן גוריון")

    def test_diagnostic_report_includes_globally_unique_lamas_key(self):
        osm_gdf = gpd.GeoDataFrame(
            {
                "osm_id": ["osm-1"],
                "osm_name": ["רחוב ארוך"],
                "city": ["עיר בדיקה"],
                "geometry": [LineString([(34.80, 32.00), (34.801, 32.00)])],
            },
            crs="EPSG:4326",
        )
        lamas_df = pd.DataFrame(
            {
                "LAMAS_id": ["1457"],
                "LAMAS_name": ["רחוב ארוך"],
                "city": ["עיר בדיקה"],
                "city_code": ["3000"],
                "official_code": ["1457"],
                "street_code": ["1457"],
                "street_name_status": ["official"],
                "is_official": [True],
                "LAMAS_key": ["3000:1457"],
            }
        )
        saved = {}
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
                "עיר בדיקה", use_ai=False, skip_html=True
            )
        diagnostic = saved["diagnostic_report"]
        self.assertEqual(status, PipelineStatus.SUCCESS)
        self.assertEqual(diagnostic.iloc[0]["final_LAMAS_id"], "1457")
        self.assertEqual(diagnostic.iloc[0]["final_LAMAS_key"], "3000:1457")
        self.assertEqual(diagnostic.iloc[0]["final_city_code"], "3000")
        self.assertEqual(diagnostic.iloc[0]["final_official_code"], "1457")

    def test_source_provenance_reaches_page_renderer(self):
        osm_gdf = gpd.GeoDataFrame(
            {
                "osm_id": ["osm-1"],
                "osm_name": ["רחוב ארוך"],
                "city": ["עיר בדיקה"],
                "geometry": [LineString([(34.80, 32.00), (34.801, 32.00)])],
            },
            crs="EPSG:4326",
        )
        osm_gdf.attrs["provenance"] = {"source": "pbf", "osm_snapshot_at": "2026-11-19T20:21:00+00:00"}
        lamas_df = pd.DataFrame(
            {
                "LAMAS_id": ["1457"],
                "LAMAS_name": ["רחוב ארוך"],
                "city": ["עיר בדיקה"],
                "city_code": ["3000"],
                "official_code": ["1457"],
                "street_code": ["1457"],
                "street_name_status": ["official"],
                "is_official": [True],
                "LAMAS_key": ["3000:1457"],
            }
        )
        lamas_df.attrs["provenance"] = {"source": "data.gov.il", "retrieved_at": "2026-11-20T08:00:00+00:00"}
        with (
            patch.object(pipeline, "load_or_fetch_LAMAS", return_value=lamas_df),
            patch.object(pipeline, "load_or_fetch_osm", return_value=osm_gdf),
            patch.object(pipeline, "save_intermediate_df"),
            patch("generate_html.create_html_from_gdf") as render,
        ):
            status = pipeline.run_pipeline("עיר בדיקה", use_ai=False)
        self.assertEqual(status, PipelineStatus.SUCCESS)
        sources = render.call_args.kwargs["provenance"]
        self.assertEqual(sources["osm"]["osm_snapshot_at"], "2026-11-19T20:21:00+00:00")
        self.assertEqual(sources["lamas"]["retrieved_at"], "2026-11-20T08:00:00+00:00")

    def test_finalize_rejects_feature_type_mismatch_and_given_name_only_collisions(self):
        candidates = pd.DataFrame(
            {
                "osm_id": ["sq-1", "sq-2", "br-1", "gn-1", "pat-1", "sur-1"],
                "normalized_name": [
                    "כיכר חנוך לוין",
                    "כיכר מנחם גולן",
                    "גשר יצחק נבון",
                    "נפתלי הרץ אימבר",
                    "יחזקאל בן בוזי",
                    "מנדלסון משה",
                ],
                "status": ["NEEDS_AI"] * 6,
                "best_score": [70.0] * 6,
                "best_LAMAS_id": ["101", "102", "103", "104", "105", "106"],
                "best_LAMAS_name": ["לויתן", "הגולן", "יצחק שדה", "נפתלי", "יחזקאל", "מנדלסון"],
            }
        )
        ai_decisions = pd.DataFrame(
            {
                "osm_id": candidates["osm_id"].tolist(),
                "ai_suggested_LAMAS_id": ["101", "102", "103", "104", "105", "106"],
                "ai_confidence": [0.97, 1.0, 0.95, 1.0, 1.0, 1.0],
                "ai_reasoning": ["Laya"] * 6,
                "ai_method": ["local_laya"] * 6,
            }
        )
        lamas_names = {
            "101": "לויתן",
            "102": "הגולן",
            "103": "יצחק שדה",
            "104": "נפתלי",
            "105": "יחזקאל",
            "106": "מנדלסון",
        }
        merged, approved = _finalize_mappings(
            candidates,
            ai_decisions,
            lamas_name_by_id=lamas_names,
            city_name="נתניה",
        )
        by_id = merged.set_index("osm_id")
        for bad in ("sq-1", "sq-2", "br-1"):
            self.assertEqual(by_id.loc[bad, "mapping_status"], "UNMATCHED", bad)
            self.assertIn("feature_type_mismatch", by_id.loc[bad, "ai_reasoning"])
        self.assertEqual(by_id.loc["gn-1", "mapping_status"], "UNMATCHED")
        self.assertIn("given_name_only_match", by_id.loc["gn-1", "ai_reasoning"])
        self.assertEqual(by_id.loc["pat-1", "mapping_status"], "APPROVED_AI")
        self.assertEqual(by_id.loc["sur-1", "mapping_status"], "APPROVED_AI")
        self.assertEqual(set(approved["osm_id"]), {"pat-1", "sur-1"})


if __name__ == "__main__":
    unittest.main()

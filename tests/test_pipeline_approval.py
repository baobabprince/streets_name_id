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

    def test_finalize_rejects_distant_anchor_and_keeps_connected_multi_segment(self):
        osm_gdf = gpd.GeoDataFrame(
            {
                "osm_id": ["anchor-1", "far-old", "conn-near", "conn-far-tail"],
                "geometry": [
                    LineString([(35.220, 31.750), (35.222, 31.750)]),
                    LineString([(35.246, 31.762), (35.247, 31.763)]),
                    LineString([(35.222, 31.750), (35.226, 31.750)]),
                    LineString([(35.226, 31.750), (35.232, 31.750)]),
                ],
            },
            crs="EPSG:4326",
        )
        candidates = pd.DataFrame(
            {
                "osm_id": ["anchor-1", "far-old", "conn-near", "conn-far-tail"],
                "normalized_name": [
                    "דרך בית לחם",
                    "דרך בית לחם הישנה",
                    "שדרות בית לחם",
                    "שדרות בית לחם",
                ],
                "status": ["CONFIDENT", "NEEDS_AI", "NEEDS_AI", "NEEDS_AI"],
                "best_score": [100.0, 87.1, 88.0, 88.0],
                "best_LAMAS_id": ["1753", "1753", "1753", "1753"],
                "best_LAMAS_name": ["דרך בית לחם"] * 4,
            }
        )
        ai_decisions = pd.DataFrame(
            {
                "osm_id": ["far-old", "conn-near", "conn-far-tail"],
                "ai_suggested_LAMAS_id": ["1753", "1753", "1753"],
                "ai_confidence": [0.95, 0.90, 0.90],
                "ai_reasoning": ["OpenRouter"] * 3,
                "ai_method": ["openrouter:perplexity/pplx-decider-v1.3:free"] * 3,
            }
        )
        merged, approved = _finalize_mappings(
            candidates,
            ai_decisions,
            lamas_name_by_id={"1753": "דרך בית לחם"},
            city_name="ירושלים",
            lamas_aliases_by_id={"1753": ["דרך בית לחם", "בית לחם"]},
            osm_geometries_by_id=pipeline._build_projected_geometries(osm_gdf),
        )
        by_id = merged.set_index("osm_id")
        self.assertEqual(by_id.loc["far-old", "mapping_status"], "UNMATCHED")
        self.assertIn("geographic_distance(", by_id.loc["far-old", "ai_reasoning"])
        self.assertEqual(by_id.loc["conn-near", "mapping_status"], "APPROVED_AI")
        self.assertEqual(by_id.loc["conn-far-tail", "mapping_status"], "APPROVED_AI")
        self.assertEqual(
            set(approved["osm_id"]), {"anchor-1", "conn-near", "conn-far-tail"}
        )

    def test_finalize_tightens_synonym_subset_and_feature_family_calibration(self):
        candidates = pd.DataFrame(
            {
                "osm_id": ["bakman", "prushim", "leviyim", "karpel", "reifman"],
                "normalized_name": [
                    "משה בקמן",
                    "פרושים נבאים",
                    "דרך הלווים",
                    "קרפל ליפה",
                    "יעקב ריפמן",
                ],
                "status": ["NEEDS_AI"] * 5,
                "best_score": [80.0, 81.8, 82.4, 76.9, 78.0],
                "best_LAMAS_id": ["367", "348", "6008", "125", "2685"],
                "best_LAMAS_name": [
                    "בקמן נח",
                    "הנביאים",
                    "ככר הלווים",
                    'קרפל ד"ר',
                    "הרב רייפמן",
                ],
            }
        )
        ai_decisions = pd.DataFrame(
            {
                "osm_id": candidates["osm_id"].tolist(),
                "ai_suggested_LAMAS_id": ["367", "348", "6008", "125", "2685"],
                "ai_confidence": [0.601, 0.601, 0.531, 0.638, 0.640],
                "ai_reasoning": ["OpenRouter"] * 5,
                "ai_method": ["openrouter:perplexity/pplx-decider-v1.3:free"] * 5,
            }
        )
        lamas_names = {
            "367": "בקמן נח",
            "348": "הנביאים",
            "6008": "ככר הלווים",
            "125": 'קרפל ד"ר',
            "2685": "הרב רייפמן",
        }
        lamas_aliases = {
            "367": ["בקמן נח", "בקמן"],
            "348": ["הנביאים", "הנבאים"],
            "6008": ["ככר הלווים", "הלווים"],
            "125": ['קרפל ד"ר', 'ד"ר קרפל'],
            "2685": ["הרב רייפמן", "רייפמן"],
        }
        merged, _ = _finalize_mappings(
            candidates,
            ai_decisions,
            lamas_name_by_id=lamas_names,
            city_name="רחובות",
            lamas_aliases_by_id=lamas_aliases,
        )
        by_id = merged.set_index("osm_id")
        for rejected in ("bakman", "prushim", "leviyim"):
            self.assertEqual(by_id.loc[rejected, "mapping_status"], "UNMATCHED", rejected)
            self.assertIn("low_confidence", by_id.loc[rejected, "ai_reasoning"])
        for approved in ("karpel", "reifman"):
            self.assertEqual(by_id.loc[approved, "mapping_status"], "APPROVED_AI", approved)

    def test_run_pipeline_uses_official_aliases_and_geographic_anchor_gate(self):
        osm_gdf = gpd.GeoDataFrame(
            {
                "osm_id": ["osm-anchor", "osm-near", "osm-far"],
                "osm_name": ["דרך בית לחם", "שלוחת בית לחם העתיקה", "דרך בית לחם הישנה"],
                "city": ["עיר בדיקה", "עיר בדיקה", "עיר בדיקה"],
                "geometry": [
                    LineString([(35.220, 31.750), (35.222, 31.750)]),
                    LineString([(35.2222, 31.7502), (35.2226, 31.7504)]),
                    LineString([(35.246, 31.762), (35.247, 31.763)]),
                ],
            },
            crs="EPSG:4326",
        )
        lamas_df = pd.DataFrame(
            {
                "LAMAS_id": ["1753", "1753", "1753"],
                "LAMAS_name": ["ב זקנים ב ל", "בית לחם", "דרך בית לחם"],
                "city": ["עיר בדיקה", "עיר בדיקה", "עיר בדיקה"],
                "city_code": ["3000", "3000", "3000"],
                "official_code": ["1753", "1753", "1753"],
                "street_code": ["12006", "12009", "1753"],
                "street_name_status": ["synonym of 1753", "synonym of 1753", "official"],
                "is_official": [False, False, True],
                "LAMAS_key": ["3000:1753", "3000:1753", "3000:1753"],
            }
        )
        captured_aliases = {}

        def _fake_resolve(city, names, aliases, preferred_ids=None):
            captured_aliases.update(aliases)
            return {
                n: {
                    "lamas_id": "1753",
                    "confidence": 0.91,
                    "reasoning": "Mock AI",
                    "method": "openrouter:perplexity/pplx-decider-v1.3:free",
                }
                for n in names
            }

        resolver = Mock()
        resolver.resolve_city.side_effect = _fake_resolve
        saved = {}
        with (
            patch.object(pipeline, "load_or_fetch_LAMAS", return_value=lamas_df),
            patch.object(pipeline, "load_or_fetch_osm", return_value=osm_gdf),
            patch.object(pipeline, "_get_ai_resolver", return_value=resolver),
            patch.object(
                pipeline,
                "save_intermediate_df",
                side_effect=lambda df, name, place: saved.setdefault(name, df.copy()),
            ),
        ):
            status = pipeline.run_pipeline(
                "עיר בדיקה", use_ai=True, skip_html=True
            )
        self.assertEqual(status, PipelineStatus.SUCCESS)
        self.assertEqual(captured_aliases["1753"][0], "דרך בית לחם")
        self.assertNotIn("ב זקנים ב ל", captured_aliases["1753"])

        diagnostic = saved["diagnostic_report"].set_index("osm_id")
        self.assertEqual(diagnostic.loc["osm-near", "mapping_status"], "APPROVED_AI")
        self.assertEqual(diagnostic.loc["osm-near", "best_LAMAS_name"], "דרך בית לחם")
        self.assertTrue(bool(diagnostic.loc["osm-near", "final_is_official"]))
        self.assertEqual(diagnostic.loc["osm-far", "mapping_status"], "UNMATCHED")
        self.assertIn("geographic_distance(", diagnostic.loc["osm-far", "ai_reasoning"])
        self.assertEqual(diagnostic.loc["osm-far", "best_LAMAS_name"], "דרך בית לחם")

    def test_openrouter_compound_token_subset_and_2to2_guard(self):
        candidates = pd.DataFrame(
            {
                "osm_id": ["barlev", "aladra", "rashmiya", "aliza"],
                "normalized_name": [
                    "חיים ברלב",
                    "אל עדרא",
                    "מבצר ראשמיה",
                    "דרך סובב נווה עליזה",
                ],
                "status": ["NEEDS_AI"] * 4,
                "best_score": [77.8, 70.0, 68.0, 72.0],
                "best_LAMAS_id": ["2007", "127", "1128", "231"],
                "best_LAMAS_name": ["חביב חיים", "מרים אלעדרא", "ראש מיה", "נוה עליזה"],
            }
        )
        ai_decisions = pd.DataFrame(
            {
                "osm_id": ["barlev", "aladra", "rashmiya", "aliza"],
                "ai_suggested_LAMAS_id": ["4113", "127", "1128", "231"],
                "ai_confidence": [0.669, 0.593, 0.453, 0.527],
                "ai_reasoning": ["OpenRouter s_1"] * 4,
                "ai_method": ["openrouter:perplexity/pplx-decider-v1.3:free"] * 4,
            }
        )
        lamas_names = {
            "2007": "חביב חיים",
            "4113": "דרך בר-לב",
            "127": "מרים אלעדרא",
            "1128": "ראש מיה",
            "231": "נוה עליזה",
        }
        lamas_aliases = {
            "4113": ["דרך בר-לב"],
            "127": ["מרים אלעדרא"],
            "1128": ["ראש מיה"],
            "231": ["נוה עליזה"],
        }
        merged, _ = _finalize_mappings(
            candidates,
            ai_decisions,
            lamas_name_by_id=lamas_names,
            city_name="עיר בדיקה",
            lamas_aliases_by_id=lamas_aliases,
        )
        by_id = merged.set_index("osm_id")
        self.assertEqual(by_id.loc["barlev", "mapping_status"], "APPROVED_AI")
        self.assertEqual(by_id.loc["barlev", "best_LAMAS_name"], "דרך בר-לב")
        self.assertEqual(by_id.loc["aladra", "mapping_status"], "APPROVED_AI")
        self.assertEqual(by_id.loc["rashmiya", "mapping_status"], "UNMATCHED")
        self.assertIn("low_confidence", by_id.loc["rashmiya", "ai_reasoning"])
        self.assertEqual(by_id.loc["aliza", "mapping_status"], "UNMATCHED")

    def test_ktiv_male_variant_with_dropped_given_name_is_approved(self):
        """Issue #50: Ra'anana 'הרב ניסים' (w75728031) -> LAMAS 'הרב נסים יצחק' [285]."""
        self.assertGreaterEqual(
            pipeline._core_wratio("הרב ניסים", "הרב נסים יצחק"), pipeline.AI_MIN_CORE_WRATIO
        )
        # Unrelated names must not be lifted by ktiv alignment.
        self.assertLess(pipeline._core_wratio("הרב ניסים", "הרב קוק"), pipeline.AI_MIN_CORE_WRATIO)

        candidates = pd.DataFrame(
            {
                "osm_id": ["w75728031"],
                "normalized_name": ["הרב ניסים"],
                "status": ["NEEDS_AI"],
                "best_score": [72.7],
                "best_LAMAS_id": ["285"],
                "best_LAMAS_name": ["הרב נסים יצחק"],
            }
        )
        ai_decisions = pd.DataFrame(
            {
                "osm_id": ["w75728031"],
                "ai_suggested_LAMAS_id": ["285"],
                "ai_confidence": [0.8517],
                "ai_reasoning": ["OpenRouter selected s_1"],
                "ai_method": ["openrouter:perplexity/pplx-decider-v1.3:free"],
            }
        )
        merged, _ = _finalize_mappings(
            candidates,
            ai_decisions,
            lamas_name_by_id={"285": "הרב נסים יצחק"},
            city_name="רעננה",
            lamas_aliases_by_id={"285": ["הרב נסים יצחק", "יצחק נסים", "נסים יצחק"]},
        )
        row = merged.set_index("osm_id").loc["w75728031"]
        self.assertEqual(row["mapping_status"], "APPROVED_AI")
        self.assertEqual(row["best_LAMAS_name"], "הרב נסים יצחק")

    def test_unrelated_historical_synonym_anchor_does_not_block_ai_match(self):
        """Issue #54: unrelated historical synonym ('פנחס ספיר' -> 180 'הרשקוביץ')
        707m away must not act as a geographic anchor blocking 'חיים הרשקוביץ'."""
        osm_gdf = gpd.GeoDataFrame(
            {
                "osm_id": ["w147984284", "w408878547", "w_official_far"],
                "geometry": [
                    LineString([(34.8460, 31.8553), (34.8461, 31.8557)]),
                    LineString([(34.8421, 31.8471), (34.8430, 31.8495)]),
                    LineString([(34.8460, 31.8553), (34.8461, 31.8557)]),
                ],
            },
            crs="EPSG:4326",
        )
        proj = pipeline._build_projected_geometries(osm_gdf)

        # Case 1: Only the unrelated synonym 'פנחס ספיר' is CONFIDENT for 180.
        cands_syn = pd.DataFrame(
            {
                "osm_id": ["w147984284", "w408878547"],
                "normalized_name": ["פנחס ספיר", "חיים הרשקוביץ"],
                "status": ["CONFIDENT", "NEEDS_AI"],
                "best_score": [100.0, 85.7],
                "best_LAMAS_id": ["180", "180"],
                "best_LAMAS_name": ["הרשקוביץ", "הרשקוביץ"],
            }
        )
        ai_dec = pd.DataFrame(
            {
                "osm_id": ["w408878547"],
                "ai_suggested_LAMAS_id": ["180"],
                "ai_confidence": [0.90],
                "ai_reasoning": ["OpenRouter selected s_1"],
                "ai_method": ["openrouter:perplexity/pplx-decider-v1.3:free"],
            }
        )
        merged_syn, _ = _finalize_mappings(
            cands_syn,
            ai_dec,
            lamas_name_by_id={"180": "הרשקוביץ"},
            city_name="מזכרת בתיה",
            lamas_aliases_by_id={"180": ["הרשקוביץ", "אליהו משה הרשקוביץ", "פנחס ספיר"]},
            osm_geometries_by_id=proj,
        )
        self.assertEqual(
            merged_syn.set_index("osm_id").loc["w408878547", "mapping_status"],
            "APPROVED_AI",
        )

        # Case 2: A genuine official-name anchor ('הרשקוביץ') 707m away still blocks.
        cands_off = pd.DataFrame(
            {
                "osm_id": ["w_official_far", "w408878547"],
                "normalized_name": ["הרשקוביץ", "חיים הרשקוביץ"],
                "status": ["CONFIDENT", "NEEDS_AI"],
                "best_score": [100.0, 85.7],
                "best_LAMAS_id": ["180", "180"],
                "best_LAMAS_name": ["הרשקוביץ", "הרשקוביץ"],
            }
        )
        merged_off, _ = _finalize_mappings(
            cands_off,
            ai_dec,
            lamas_name_by_id={"180": "הרשקוביץ"},
            city_name="מזכרת בתיה",
            lamas_aliases_by_id={"180": ["הרשקוביץ", "אליהו משה הרשקוביץ"]},
            osm_geometries_by_id=proj,
        )
        row_off = merged_off.set_index("osm_id").loc["w408878547"]
        self.assertEqual(row_off["mapping_status"], "UNMATCHED")
        self.assertIn("geographic_distance(", row_off["ai_reasoning"])

    def test_morphological_noun_mismatch_blocks_hayozmim_vs_hayozma(self):
        """Issue #68: קרית מלאכי 'היוזמים' (w692489376) must not be AI-approved as 'היוזמה'."""
        self.assertTrue(
            pipeline._is_hebrew_morphological_noun_mismatch("היוזמים", ["היוזמה", "היזמה"])
        )
        # Must not block when a valid non-conflicting alias exists (e.g. 'הערבה' on 'הנוטעים').
        self.assertFalse(
            pipeline._is_hebrew_morphological_noun_mismatch("הערבה", ["הנוטעים", "ערבה"])
        )

        candidates = pd.DataFrame(
            {
                "osm_id": ["w692489376"],
                "normalized_name": ["היוזמים"],
                "status": ["NEEDS_AI"],
                "best_score": [76.9],
                "best_LAMAS_id": ["189"],
                "best_LAMAS_name": ["היוזמה"],
            }
        )
        ai_decisions = pd.DataFrame(
            {
                "osm_id": ["w692489376"],
                "ai_suggested_LAMAS_id": ["189"],
                "ai_confidence": [0.701],
                "ai_reasoning": ["OpenRouter selected s_1"],
                "ai_method": ["openrouter:perplexity/pplx-decider-v1.3:free"],
            }
        )
        merged, approved = _finalize_mappings(
            candidates,
            ai_decisions,
            lamas_name_by_id={"189": "היוזמה"},
            city_name="קרית מלאכי",
            lamas_aliases_by_id={"189": ["היוזמה", "היזמה"]},
        )
        row = merged.set_index("osm_id").loc["w692489376"]
        self.assertEqual(row["mapping_status"], "UNMATCHED")
        self.assertIn("morphological_noun_mismatch", row["ai_reasoning"])
        self.assertTrue(approved.empty)

    def test_ai_collision_rejects_incompatible_names_but_keeps_variants(self):
        """Issues #77 & #78: Tiberias 'לבונה' and 'ליבנה' both hitting 178 'לבנה' must be rejected."""
        candidates = pd.DataFrame(
            {
                "osm_id": ["w123437829", "w97362074", "w_a", "w_b"],
                "normalized_name": ["לבונה", "ליבנה", "מנדלסון משה", "משה מנדלסון"],
                "status": ["NEEDS_AI"] * 4,
                "best_score": [88.9, 88.9, 80.0, 80.0],
                "best_LAMAS_id": ["178", "178", "183", "183"],
                "best_LAMAS_name": ["לבנה", "לבנה", "מנדלסון", "מנדלסון"],
            }
        )
        ai_decisions = pd.DataFrame(
            {
                "osm_id": ["w123437829", "w97362074", "w_a", "w_b"],
                "ai_suggested_LAMAS_id": ["178", "178", "183", "183"],
                "ai_confidence": [0.86, 0.90, 0.90, 0.90],
                "ai_reasoning": ["OpenRouter"] * 4,
                "ai_method": ["openrouter:perplexity/pplx-decider-v1.3:free"] * 4,
            }
        )
        merged, approved = _finalize_mappings(
            candidates,
            ai_decisions,
            lamas_name_by_id={"178": "לבנה", "183": "מנדלסון"},
            city_name="טבריה",
            lamas_aliases_by_id={"178": ["לבנה"], "183": ["מנדלסון"]},
        )
        by_id = merged.set_index("osm_id")
        for oid in ("w123437829", "w97362074"):
            self.assertEqual(by_id.loc[oid, "mapping_status"], "UNMATCHED")
            self.assertIn("ai_collision_multiple_osm_names", by_id.loc[oid, "ai_reasoning"])
        for oid in ("w_a", "w_b"):
            self.assertEqual(by_id.loc[oid, "mapping_status"], "APPROVED_AI")
        self.assertEqual(set(approved["osm_id"]), {"w_a", "w_b"})

    def test_openrouter_trailing_he_variant_approved_but_infix_rejected(self):
        """Issue #88: 'אפרתה' -> 'אפרת' (conf=0.564) approved, while 'המצוק' -> 'הצוק' stays rejected."""
        candidates = pd.DataFrame(
            {
                "osm_id": ["w250958219", "w_infix"],
                "normalized_name": ["אפרתה", "המצוק"],
                "status": ["NEEDS_AI", "NEEDS_AI"],
                "best_score": [88.9, 88.9],
                "best_LAMAS_id": ["360", "878"],
                "best_LAMAS_name": ["אפרת", "הצוק"],
            }
        )
        ai_decisions = pd.DataFrame(
            {
                "osm_id": ["w250958219", "w_infix"],
                "ai_suggested_LAMAS_id": ["360", "878"],
                "ai_confidence": [0.564, 0.589],
                "ai_reasoning": ["OpenRouter"] * 2,
                "ai_method": ["openrouter:perplexity/pplx-decider-v1.3:free"] * 2,
            }
        )
        merged, _ = _finalize_mappings(
            candidates,
            ai_decisions,
            lamas_name_by_id={"360": "אפרת", "878": "הצוק"},
            city_name="קרית גת",
            lamas_aliases_by_id={"360": ["אפרת"], "878": ["הצוק"]},
        )
        by_id = merged.set_index("osm_id")
        self.assertEqual(by_id.loc["w250958219", "mapping_status"], "APPROVED_AI")
        self.assertEqual(by_id.loc["w_infix", "mapping_status"], "UNMATCHED")


if __name__ == "__main__":
    unittest.main()

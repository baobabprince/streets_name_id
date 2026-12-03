import csv
import hashlib
import json
import pickle
import re
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd

import export_results as er


STANDARD_COLS = [
    "osm_id",
    "osm_name",
    "name:he",
    "osm_name_original",
    "normalized_name",
    "city",
    "status",
    "mapping_status",
    "best_score",
    "best_LAMAS_id",
    "best_LAMAS_name",
    "ai_suggested_LAMAS_id",
    "ai_confidence",
    "ai_reasoning",
    "ai_method",
    "final_LAMAS_id",
    "final_LAMAS_key",
    "final_city_code",
    "final_official_code",
    "final_street_code",
    "final_street_name_status",
    "final_is_official",
    "final_id_source",
]

SPILLOVER_COLS = STANDARD_COLS + [
    "spillover_city",
    "spillover_LAMAS_id",
    "spillover_LAMAS_name",
    "spillover_in_city_pct",
]

NO_LAMAS_COLS = [
    "osm_id",
    "osm_name",
    "name:he",
    "osm_name_original",
    "normalized_name",
    "city",
    "status",
    "mapping_status",
    "best_score",
    "best_LAMAS_id",
    "best_LAMAS_name",
    "ai_suggested_LAMAS_id",
    "ai_confidence",
    "ai_reasoning",
    "ai_method",
    "final_LAMAS_id",
]

LEGACY_NO_NAME_HE_COLS = [c for c in STANDARD_COLS if c != "name:he"]


def _write_diag_csv(path: Path, cols: list[str], rows: list[dict[str, str]]) -> None:
    with path.open("w", encoding="utf-8-sig", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=cols, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({c: row.get(c, "") for c in cols})


class TestExportResults(unittest.TestCase):
    def test_parse_osm_id_variants(self):
        self.assertEqual(er.parse_osm_id("w123"), ("w123", "way"))
        self.assertEqual(er.parse_osm_id("123"), ("w123", "way"))
        self.assertEqual(er.parse_osm_id("R45"), ("r45", "relation"))
        self.assertEqual(er.parse_osm_id("n67"), ("n67", "node"))
        self.assertEqual(er.parse_osm_id("12-34-0"), ("12-34-0", "osmnx_edge"))
        self.assertEqual(er.parse_osm_id(""), ("", "osmnx_edge"))

    def test_export_all_lean_12_cols_details_and_legacy_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            out_dir = root / "dist"
            data_dir.mkdir()
            out_dir.mkdir()

            # Stale legacy files must be removed on export.
            for legacy_name in er.LEGACY_EXPORT_FILES:
                (out_dir / legacy_name).write_bytes(b"stale")

            lamas_df = pd.DataFrame(
                [
                    {
                        "city": "אופקים",
                        "city_code": "31",
                        "LAMAS_id": "121",
                        "official_code": "121",
                        "street_code": "9553",
                        "LAMAS_name": "בן יהודה",
                        "street_name_status": "synonym of 121",
                        "is_official": False,
                        "LAMAS_key": "31:121",
                    },
                    {
                        "city": "אופקים",
                        "city_code": "31",
                        "LAMAS_id": "121",
                        "official_code": "121",
                        "street_code": "121",
                        "LAMAS_name": "גולומב",
                        "street_name_status": "official",
                        "is_official": True,
                        "LAMAS_key": "31:121",
                    },
                    {
                        "city": "עיר אחרת",
                        "city_code": "99",
                        "LAMAS_id": "500",
                        "official_code": "500",
                        "street_code": "500",
                        "LAMAS_name": "השלום",
                        "street_name_status": "official",
                        "is_official": True,
                        "LAMAS_key": "99:500",
                    },
                    {
                        "city": "ללא שם עברי",
                        "city_code": "88",
                        "LAMAS_id": "777",
                        "official_code": "777",
                        "street_code": "777",
                        "LAMAS_name": "אלמוני א",
                        "street_name_status": "official",
                        "is_official": True,
                        "LAMAS_key": "88:777",
                    },
                    {
                        "city": "ללא שם עברי",
                        "city_code": "88",
                        "LAMAS_id": "778",
                        "official_code": "778",
                        "street_code": "778",
                        "LAMAS_name": "אלמוני ב",
                        "street_name_status": "official",
                        "is_official": True,
                        "LAMAS_key": "88:778",
                    },
                    {
                        "city": "יישוב ללא רחובות",
                        "city_code": "77",
                        "LAMAS_id": "9000",
                        "official_code": "9000",
                        "street_code": "9000",
                        "LAMAS_name": "יישוב ללא רחובות",
                        "street_name_status": "official",
                        "is_official": True,
                        "LAMAS_key": "77:9000",
                    },
                ]
            )
            (data_dir / "LAMAS_data.pkl").write_bytes(pickle.dumps(lamas_df))
            (data_dir / "LAMAS_data.pkl.provenance.json").write_text(
                json.dumps({"retrieved_at": "2026-11-25T22:46:41+00:00", "source": "data.gov.il"}),
                encoding="utf-8",
            )
            (data_dir / "israel_named_streets.pkl.provenance.json").write_text(
                json.dumps({"osm_snapshot_at": "2026-11-24T21:21:23+00:00", "source": "pbf"}),
                encoding="utf-8",
            )

            # 1. Standard 23-col schema: AI match + duplicate same-city way + fuzzy match with Arabic original & synonym
            _write_diag_csv(
                data_dir / "diagnostic_report_אופקים.csv",
                STANDARD_COLS,
                [
                    {
                        "osm_id": "w100",
                        "osm_name": "אליהו גולומב",
                        "name:he": "אליהו גולומב",
                        "osm_name_original": "אליהו גולומב",
                        "city": "אופקים",
                        "status": "NEEDS_AI",
                        "mapping_status": "APPROVED_AI",
                        "best_score": "85.7142857",
                        "best_LAMAS_id": "121",
                        "best_LAMAS_name": "בן יהודה",
                        "ai_suggested_LAMAS_id": "121",
                        "ai_confidence": "0.9126",
                        "ai_reasoning": "OpenRouter selected s_1\nwith multiline note",
                        "ai_method": "openrouter:perplexity/pplx-decider-v1.3:free",
                        "final_LAMAS_id": "121",
                        "final_LAMAS_key": "31:121",
                        "final_city_code": "31",
                    },
                    {
                        # Duplicate same-city osm_id w100 that was unmatched -> matched row must win
                        "osm_id": "w100",
                        "osm_name": "אליהו גולומב",
                        "name:he": "אליהו גולומב",
                        "osm_name_original": "אליהו גולומב",
                        "city": "אופקים",
                        "status": "NEEDS_AI",
                        "mapping_status": "UNMATCHED",
                        "best_score": "40.0",
                        "final_LAMAS_id": "",
                    },
                    {
                        # Shared border way w200 matched via synonym in אופקים, with different osm_name_original
                        "osm_id": "w200",
                        "osm_name": "השלום",
                        "name:he": "השלום",
                        "osm_name_original": "شارع السلام",
                        "city": "אופקים",
                        "status": "CONFIDENT",
                        "mapping_status": "APPROVED_FUZZY",
                        "best_score": "100.0",
                        "best_LAMAS_id": "121",
                        "best_LAMAS_name": "בן יהודה",
                        "ai_confidence": "0.5",  # non-AI rows must leave ai_confidence empty
                        "final_LAMAS_id": "121",
                        "final_LAMAS_key": "31:121",
                        "final_city_code": "31",
                    },
                ],
            )

            # 2. Spillover 27-col schema with straightforward fuzzy match + border spillover + synthetic edge
            _write_diag_csv(
                data_dir / "diagnostic_report_עיר_אחרת.csv",
                SPILLOVER_COLS,
                [
                    {
                        "osm_id": "w200",
                        "osm_name": "השלום",
                        "name:he": "השלום",
                        "osm_name_original": "השלום",
                        "city": "עיר אחרת",
                        "status": "CONFIDENT",
                        "mapping_status": "APPROVED_FUZZY",
                        "best_score": "100.0",
                        "best_LAMAS_id": "500",
                        "best_LAMAS_name": "השלום",
                        "final_LAMAS_id": "500",
                        "final_LAMAS_key": "99:500",
                        "final_city_code": "99",
                    },
                    {
                        "osm_id": "w300",
                        "osm_name": "כביש גבול",
                        "city": "עיר אחרת",
                        "status": "NEEDS_AI",
                        "mapping_status": "BORDER_SPILLOVER",
                        "best_score": "35.0",
                        "ai_confidence": "0.7702",
                        "spillover_city": "אופקים",
                        "spillover_LAMAS_id": "121",
                        "spillover_LAMAS_name": "גולומב",
                        "spillover_in_city_pct": "5.4",
                    },
                    {
                        "osm_id": "12-34-0",
                        "osm_name": "השלום",
                        "city": "עיר אחרת",
                        "status": "CONFIDENT",
                        "mapping_status": "APPROVED_FUZZY",
                        "best_score": "95.0",
                        "best_LAMAS_id": "500",
                        "best_LAMAS_name": "השלום",
                        "final_LAMAS_id": "500",
                        "final_LAMAS_key": "99:500",
                        "final_city_code": "99",
                    },
                ],
            )

            # 3. 16-col NO_LAMAS_STREETS schema
            _write_diag_csv(
                data_dir / "diagnostic_report_יישוב_ללא_רחובות.csv",
                NO_LAMAS_COLS,
                [
                    {
                        "osm_id": "r45",
                        "osm_name": "רחוב א",
                        "city": "יישוב ללא רחובות",
                        "status": "NO_LAMAS_STREETS",
                        "mapping_status": "UNMATCHED",
                        "best_score": "0.0",
                        "ai_reasoning": "LAMAS contains only the settlement-name record",
                    }
                ],
            )

            # 4. 22-col legacy without name:he, unmatched with rejected AI suggestion
            _write_diag_csv(
                data_dir / "diagnostic_report_ללא_שם_עברי.csv",
                LEGACY_NO_NAME_HE_COLS,
                [
                    {
                        "osm_id": "n67",
                        "osm_name": "אלמוני",
                        "osm_name_original": "אלמוני",
                        "city": "ללא שם עברי",
                        "status": "NEEDS_AI",
                        "mapping_status": "UNMATCHED",
                        "best_score": "50.0",
                        "best_LAMAS_id": "777",
                        "best_LAMAS_name": "אלמוני א",
                        "ai_suggested_LAMAS_id": "778",
                        "ai_confidence": "0.6124",
                        "ai_reasoning": "Filtered below threshold",
                    }
                ],
            )

            manifest = er.export_all(data_dir=data_dir, out_dir=out_dir)

            # Only osm_lamas_streets.csv and release_manifest.json exist; legacy files removed.
            self.assertEqual(
                sorted(p.name for p in out_dir.iterdir()),
                [er.CONSOLIDATED_CSV_NAME, er.MANIFEST_NAME],
            )
            self.assertEqual(manifest["schema_version"], 2)
            self.assertEqual(len(manifest["files"]), 1)
            self.assertEqual(manifest["files"][0]["filename"], er.CONSOLIDATED_CSV_NAME)

            summary = manifest["summary"]
            self.assertEqual(summary["diagnostic_files"], 4)
            self.assertEqual(summary["no_results_settlements_included"], 0)
            self.assertEqual(summary["settlements_total"], 4)
            self.assertEqual(summary["settlements_with_matches"], 2)
            self.assertEqual(summary["total_segments"], 7)
            self.assertEqual(summary["matched_segments"], 4)
            self.assertEqual(summary["matched_fuzzy_segments"], 3)
            self.assertEqual(summary["matched_ai_segments"], 1)
            self.assertEqual(summary["border_spillover_segments"], 1)
            self.assertEqual(summary["no_lamas_streets_segments"], 1)
            self.assertEqual(summary["unmatched_segments"], 1)
            self.assertEqual(summary["unmatched_lamas_streets"], 2)
            self.assertEqual(summary["unmatched_lamas_settlements"], 1)
            self.assertEqual(summary["total_rows"], 9)
            self.assertEqual(summary["all_export_rows"], 9)
            self.assertEqual(summary["matched_unique_streets"], 3)
            self.assertEqual(summary["matched_osm_types"], {"osmnx_edge": 1, "way": 3})

            csv_path = out_dir / er.CONSOLIDATED_CSV_NAME
            raw_bytes = csv_path.read_bytes()
            self.assertTrue(raw_bytes.startswith(b"\xef\xbb\xbf"))
            self.assertNotIn(b"\r\n", raw_bytes)

            with csv_path.open("r", encoding="utf-8-sig", newline="") as fh:
                reader = csv.DictReader(fh)
                self.assertEqual(len(reader.fieldnames), 12)
                self.assertEqual(reader.fieldnames, er.CONSOLIDATED_FIELDNAMES)
                rows = list(reader)

            self.assertEqual(len(rows), 9)
            self.assertEqual(len(raw_bytes.decode("utf-8-sig").splitlines()), 10)  # header + 9 single-line rows

            # Matched AI row (w100): identical osm_name_original cleared; multiline reasoning flattened
            w100 = next(r for r in rows if r["osm_id"] == "w100")
            self.assertEqual(w100["match_status"], "APPROVED_AI")
            self.assertEqual(w100["osm_name_original"], "")
            self.assertEqual(w100["lamas_street_name"], "גולומב")
            self.assertEqual(w100["match_score"], "85.7")
            self.assertEqual(w100["ai_confidence"], "0.913")
            self.assertEqual(w100["detail"], "OpenRouter selected s_1 with multiline note")

            # Synonym APPROVED_FUZZY row (w200 in אופקים) keeps Arabic original & synonym detail
            w200_ofakim = next(
                r for r in rows if r["osm_id"] == "w200" and r["lamas_city_code"] == "31"
            )
            self.assertEqual(w200_ofakim["match_status"], "APPROVED_FUZZY")
            self.assertEqual(w200_ofakim["osm_name_original"], "شارع السلام")
            self.assertEqual(w200_ofakim["lamas_street_name"], "גולומב")
            self.assertEqual(w200_ofakim["ai_confidence"], "")
            self.assertEqual(w200_ofakim["detail"], "כינוי למ״ס: בן יהודה")

            # Straightforward APPROVED_FUZZY row (w200 in עיר אחרת) leaves detail & original empty
            w200_other = next(
                r for r in rows if r["osm_id"] == "w200" and r["lamas_city_code"] == "99"
            )
            self.assertEqual(w200_other["osm_name_original"], "")
            self.assertEqual(w200_other["detail"], "")

            # Unmatched OSM row (n67) preserves score, ai_confidence & concise detail
            n67 = next(r for r in rows if r["osm_id"] == "n67")
            self.assertEqual(n67["match_status"], "UNMATCHED")
            self.assertEqual(n67["lamas_street_id"], "")
            self.assertEqual(n67["lamas_street_name"], "")
            self.assertEqual(n67["lamas_key"], "")
            self.assertEqual(n67["match_score"], "50.0")
            self.assertEqual(n67["ai_confidence"], "0.612")
            self.assertEqual(
                n67["detail"],
                "מועמד קרוב: אלמוני א [777]; הצעת AI שנדחתה: אלמוני ב [778]; Filtered below threshold",
            )

            # BORDER_SPILLOVER row preserves score, ai_confidence & concise spillover detail
            w300 = next(r for r in rows if r["osm_id"] == "w300")
            self.assertEqual(w300["match_status"], "BORDER_SPILLOVER")
            self.assertEqual(w300["match_score"], "35.0")
            self.assertEqual(w300["ai_confidence"], "0.770")
            self.assertEqual(w300["detail"], "גלישה מיישוב אופקים: גולומב [121] (5.4%)")

            # NO_LAMAS_STREETS row clears placeholder 0.0 score & keeps concise detail
            r45 = next(r for r in rows if r["osm_id"] == "r45")
            self.assertEqual(r45["match_status"], "NO_LAMAS_STREETS")
            self.assertEqual(r45["match_score"], "")
            self.assertEqual(r45["ai_confidence"], "")
            self.assertEqual(r45["detail"], "LAMAS contains only the settlement-name record")

            # UNMATCHED_LAMAS rows from diagnostic settlement leave detail empty
            ul_rows = [r for r in rows if r["match_status"] == "UNMATCHED_LAMAS"]
            self.assertEqual(len(ul_rows), 2)
            self.assertEqual({r["lamas_key"] for r in ul_rows}, {"88:777", "88:778"})
            for ul in ul_rows:
                self.assertEqual(ul["osm_id"], "")
                self.assertEqual(ul["lamas_city_code"], "88")
                self.assertEqual(ul["detail"], "")

            actual_sha = hashlib.sha256(raw_bytes).hexdigest()
            self.assertEqual(actual_sha, manifest["files"][0]["sha256"])

    def test_unmatched_lamas_includes_no_results_only_when_configured(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            out_dir = root / "dist"
            data_dir.mkdir()

            lamas_df = pd.DataFrame(
                [
                    {
                        "city": "ירושלים",
                        "city_code": "3000",
                        "LAMAS_id": "4113",
                        "official_code": "4113",
                        "street_code": "4113",
                        "LAMAS_name": "דרך בר-לב",
                        "street_name_status": "official",
                        "is_official": True,
                        "LAMAS_key": "3000:4113",
                    },
                    {
                        "city": "ירושלים",
                        "city_code": "3000",
                        "LAMAS_id": "3261",
                        "official_code": "3261",
                        "street_code": "9999",
                        "LAMAS_name": "כינוי ישן",
                        "street_name_status": "synonym of 3261",
                        "is_official": False,
                        "LAMAS_key": "3000:3261",
                    },
                    {
                        "city": "ירושלים",
                        "city_code": "3000",
                        "LAMAS_id": "3261",
                        "official_code": "3261",
                        "street_code": "3261",
                        "LAMAS_name": "פרדס רימונים",
                        "street_name_status": "official",
                        "is_official": True,
                        "LAMAS_key": "3000:3261",
                    },
                    {
                        "city": "ירושלים",
                        "city_code": "3000",
                        "LAMAS_id": "9999",
                        "official_code": "9999",
                        "street_code": "9999",
                        "LAMAS_name": "ירושלים",
                        "street_name_status": "official",
                        "is_official": True,
                        "LAMAS_key": "3000:9999",
                    },
                    {
                        "city": "זרזיר",
                        "city_code": "975",
                        "LAMAS_id": "101",
                        "official_code": "101",
                        "street_code": "101",
                        "LAMAS_name": "אל-גזאלי",
                        "street_name_status": "official",
                        "is_official": True,
                        "LAMAS_key": "975:101",
                    },
                    {
                        "city": "אתגר",
                        "city_code": "1359",
                        "LAMAS_id": "10",
                        "official_code": "10",
                        "street_code": "10",
                        "LAMAS_name": "נוף כרמל",
                        "street_name_status": "official",
                        "is_official": True,
                        "LAMAS_key": "1359:10",
                    },
                    {
                        "city": "עיר שלא עובדה",
                        "city_code": "8888",
                        "LAMAS_id": "10",
                        "official_code": "10",
                        "street_code": "10",
                        "LAMAS_name": "רחוב חיצוני",
                        "street_name_status": "official",
                        "is_official": True,
                        "LAMAS_key": "8888:10",
                    },
                ]
            )
            (data_dir / "LAMAS_data.pkl").write_bytes(pickle.dumps(lamas_df))

            _write_diag_csv(
                data_dir / "diagnostic_report_ירושלים.csv",
                STANDARD_COLS,
                [
                    {
                        "osm_id": "w88828866",
                        "osm_name": "חיים ברלב",
                        "name:he": "חיים ברלב",
                        "osm_name_original": "חיים ברלב",
                        "city": "ירושלים",
                        "status": "NEEDS_AI",
                        "mapping_status": "APPROVED_AI",
                        "best_score": "77.8",
                        "best_LAMAS_id": "4113",
                        "best_LAMAS_name": "דרך בר-לב",
                        "ai_suggested_LAMAS_id": "4113",
                        "ai_confidence": "0.669",
                        "ai_method": "local_laya",
                        "ai_reasoning": "Laya selected s_1",
                        "final_LAMAS_id": "4113",
                        "final_LAMAS_key": "3000:4113",
                        "final_city_code": "3000",
                    },
                    {
                        "osm_id": "w324944731",
                        "osm_name": "קברי בית דוד",
                        "name:he": "קברי בית דוד",
                        "osm_name_original": "קברי בית דוד",
                        "city": "ירושלים",
                        "status": "NEEDS_AI",
                        "mapping_status": "UNMATCHED",
                        "best_score": "84.2",
                        "best_LAMAS_id": "3261",
                        "best_LAMAS_name": "פרדס רימונים",
                        "ai_reasoning": "Laya selected no_match",
                    },
                ],
            )

            no_results_path = root / "no_results.json"
            no_results_path.write_text(
                json.dumps(
                    [
                        {
                            "name": "זרזיר",
                            "category": "no_named_streets",
                            "reason": "אין רחובות בעלי שם ב-OSM",
                            "detail": "",
                            "lamas": 1,
                            "has_lamas_streets": True,
                        },
                        {
                            "name": "אתגר",
                            "category": "unresolved",
                            "reason": "לא נמצא יישוב מתאים ב-OSM",
                            "detail": "Inside טירת כרמל",
                            "lamas": 1,
                            "has_lamas_streets": True,
                        },
                    ],
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )

            # Without no_results_path on a custom data_dir, repo's no_results.json must not leak in.
            manifest_diag_only = er.export_all(data_dir=data_dir, out_dir=out_dir)
            self.assertEqual(manifest_diag_only["summary"]["no_results_settlements_included"], 0)
            self.assertEqual(manifest_diag_only["summary"]["unmatched_lamas_streets"], 1)
            self.assertEqual(manifest_diag_only["summary"]["total_rows"], 3)

            # With explicit no_results_path, no_named_streets & unresolved are included with concise detail.
            manifest = er.export_all(
                data_dir=data_dir,
                out_dir=out_dir,
                no_results_path=no_results_path,
            )
            summary = manifest["summary"]
            self.assertEqual(summary["no_results_settlements_included"], 2)
            self.assertEqual(summary["settlements_total"], 3)
            self.assertEqual(summary["unmatched_lamas_streets"], 3)
            self.assertEqual(summary["total_rows"], 5)

            with (out_dir / er.CONSOLIDATED_CSV_NAME).open("r", encoding="utf-8-sig", newline="") as fh:
                rows = list(csv.DictReader(fh))
            by_key = {r["lamas_key"]: r for r in rows if r["match_status"] == "UNMATCHED_LAMAS"}
            self.assertEqual(set(by_key), {"3000:3261", "975:101", "1359:10"})
            self.assertEqual(by_key["3000:3261"]["lamas_street_name"], "פרדס רימונים")
            self.assertEqual(by_key["3000:3261"]["detail"], "")
            self.assertEqual(by_key["975:101"]["detail"], "אין רחובות בעלי שם ב-OSM")
            self.assertEqual(by_key["1359:10"]["detail"], "יישוב לא זוהה ב-OSM (Inside טירת כרמל)")
            # Unprocessed settlement outside diagnostic and no_results must stay excluded.
            self.assertNotIn("8888:10", {r["lamas_key"] for r in rows})

            # include_no_results=False overrides no_results_path
            manifest_off = er.export_all(
                data_dir=data_dir,
                out_dir=out_dir,
                no_results_path=no_results_path,
                include_no_results=False,
            )
            self.assertEqual(manifest_off["summary"]["unmatched_lamas_streets"], 1)

            notes = er.build_release_notes(manifest, "data-2026-12-03-075500")
            self.assertIn(er.CONSOLIDATED_CSV_NAME, notes)
            self.assertIn("UNMATCHED_LAMAS", notes)
            for col in er.CONSOLIDATED_FIELDNAMES:
                self.assertIn(f"`{col}`", notes)
            self.assertIn(manifest["files"][0]["sha256"], notes)

    def test_load_lamas_lookups_csv_fallback_and_missing(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            csv_path = root / "lamas_data.csv"
            with csv_path.open("w", encoding="utf-8-sig", newline="") as fh:
                writer = csv.DictWriter(
                    fh,
                    fieldnames=["city_name", "city_code", "official_code", "street_name", "street_name_status"],
                )
                writer.writeheader()
                writer.writerow(
                    {
                        "city_name": "חיפה",
                        "city_code": "4000",
                        "official_code": "101.0",
                        "street_name": "שם נרדף",
                        "street_name_status": "synonym of 101",
                    }
                )
                writer.writerow(
                    {
                        "city_name": "חיפה",
                        "city_code": "4000",
                        "official_code": "101.0",
                        "street_name": "הנמל",
                        "street_name_status": "official",
                    }
                )
            lookups = er.load_lamas_lookups(lamas_pkl=root / "missing.pkl", lamas_csv=csv_path)
            self.assertEqual(lookups.official_name_by_key["4000:101"], "הנמל")
            self.assertEqual(lookups.city_code_by_city["חיפה"], "4000")

            empty = er.load_lamas_lookups(lamas_pkl=root / "missing.pkl", lamas_csv=root / "missing.csv")
            self.assertEqual(empty.official_name_by_key, {})

    def _make_manifest_dir(self, root: Path) -> dict:
        out_dir = root / "dist"
        out_dir.mkdir()
        (out_dir / er.CONSOLIDATED_CSV_NAME).write_bytes(b"stub")
        files = [
            {
                "filename": er.CONSOLIDATED_CSV_NAME,
                "rows": 1,
                "size_bytes": 4,
                "sha256": "0" * 64,
            }
        ]
        manifest = {
            "schema_version": 2,
            "generated_at": "2026-12-03T00:00:00+00:00",
            "provenance": {},
            "summary": {"settlements_total": 1, "total_rows": 1, "matched_segments": 1},
            "files": files,
        }
        (out_dir / er.MANIFEST_NAME).write_text(json.dumps(manifest), encoding="utf-8")
        return manifest

    def test_publish_github_release_creates_new_timestamped_release_single_asset(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest = self._make_manifest_dir(root)
            calls = []

            def fake_run(cmd, **kwargs):
                calls.append(cmd)
                if cmd[:3] == ["gh", "release", "view"]:
                    return type("P", (), {"returncode": 1, "stdout": "", "stderr": "release not found"})()
                tag_arg = cmd[3]
                return type("P", (), {"returncode": 0, "stdout": f"https://github.com/o/r/releases/tag/{tag_arg}\n", "stderr": ""})()

            with (
                patch("shutil.which", return_value="/usr/bin/gh"),
                patch("subprocess.run", side_effect=fake_run),
            ):
                res = er.publish_github_release(manifest, root / "dist", repo="o/r")

            self.assertEqual(res["action"], "created")
            self.assertRegex(res["tag"], r"^data-\d{4}-\d{2}-\d{2}-\d{6}$")
            self.assertEqual(res["assets"], [er.CONSOLIDATED_CSV_NAME])
            self.assertEqual(len(calls), 2)
            create_cmd = calls[1]
            self.assertEqual(create_cmd[:4], ["gh", "release", "create", res["tag"]])
            self.assertEqual(create_cmd[4], str(root / "dist" / er.CONSOLIDATED_CSV_NAME))
            self.assertNotEqual(create_cmd[5], str(root / "dist" / er.MANIFEST_NAME))
            self.assertIn("--latest", create_cmd)
            self.assertIn("--notes-file", create_cmd)
            self.assertNotIn("--draft", create_cmd)
            self.assertNotIn("--prerelease", create_cmd)

    def test_publish_github_release_disambiguates_existing_timestamp_tag(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest = self._make_manifest_dir(root)
            calls = []

            def fake_run(cmd, **kwargs):
                calls.append(cmd)
                if cmd[:3] == ["gh", "release", "view"]:
                    tag = cmd[3]
                    rc = 0 if not tag.endswith("-2") else 1
                    return type("P", (), {"returncode": rc, "stdout": "{}", "stderr": ""})()
                return type("P", (), {"returncode": 0, "stdout": f"https://github.com/o/r/releases/tag/{cmd[3]}\n", "stderr": ""})()

            with (
                patch("shutil.which", return_value="/usr/bin/gh"),
                patch("subprocess.run", side_effect=fake_run),
            ):
                res = er.publish_github_release(
                    manifest, root / "dist", tag_prefix="cities", repo="o/r", prerelease=True
                )

            self.assertEqual(res["action"], "created")
            self.assertRegex(res["tag"], r"^cities-\d{4}-\d{2}-\d{2}-\d{6}-2$")
            create_cmd = calls[-1]
            self.assertEqual(create_cmd[:4], ["gh", "release", "create", res["tag"]])
            self.assertIn("--prerelease", create_cmd)
            self.assertNotIn("--latest", create_cmd)

    def test_publish_github_release_explicit_tag_guards_overwrite_unless_allow_update(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest = self._make_manifest_dir(root)
            calls = []

            def fake_run(cmd, **kwargs):
                calls.append(cmd)
                if cmd[:3] == ["gh", "release", "view"]:
                    return type("P", (), {"returncode": 0, "stdout": "{}", "stderr": ""})()
                return type("P", (), {"returncode": 0, "stdout": "https://github.com/o/r/releases/tag/v2\n", "stderr": ""})()

            with (
                patch("shutil.which", return_value="/usr/bin/gh"),
                patch("subprocess.run", side_effect=fake_run),
            ):
                with self.assertRaisesRegex(RuntimeError, "already exists"):
                    er.publish_github_release(manifest, root / "dist", tag="v2", repo="o/r")

                calls.clear()
                res = er.publish_github_release(
                    manifest,
                    root / "dist",
                    tag="v2",
                    repo="o/r",
                    prerelease=True,
                    allow_update=True,
                )

            self.assertEqual(res["action"], "updated")
            self.assertEqual(calls[1][:4], ["gh", "release", "upload", "v2"])
            self.assertIn("--clobber", calls[1])
            edit_cmd = calls[2]
            self.assertEqual(edit_cmd[:4], ["gh", "release", "edit", "v2"])
            self.assertIn("--prerelease", edit_cmd)

    def test_publish_github_release_dry_run_and_validation(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest = self._make_manifest_dir(root)
            with patch("subprocess.run") as run_mock:
                res = er.publish_github_release(
                    manifest, root / "dist", repo="o/r", draft=True, dry_run=True
                )
            run_mock.assert_not_called()
            self.assertEqual(res["action"], "dry_run")
            self.assertTrue(re.match(r"^data-\d{4}-\d{2}-\d{2}-\d{6}$", res["tag"]))
            self.assertEqual(res["assets"], [er.CONSOLIDATED_CSV_NAME])
            with self.assertRaises(ValueError):
                er.publish_github_release(
                    manifest, root / "dist", tag="v-bad", draft=True, prerelease=True
                )


if __name__ == "__main__":
    unittest.main()

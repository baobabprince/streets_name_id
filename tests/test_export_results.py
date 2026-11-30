import csv
import gzip
import hashlib
import io
import json
import pickle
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

    def test_export_all_schemas_official_names_dedupe_and_manifest(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_dir = root / "data"
            out_dir = root / "dist"
            data_dir.mkdir()

            # LAMAS table where official_code=121 has a synonym 'בן יהודה' and official 'גולומב'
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

            # 1. Standard 23-col schema: AI match using synonym best_LAMAS_name + shared border way + duplicate way in same city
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
                        # Shared border way w200 matched in אופקים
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

            # 2. Spillover 27-col schema with shared border way w200 + border spillover + legacy synthetic edge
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
                        "spillover_city": "אופקים",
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
                    }
                ],
            )

            # 4. 22-col legacy without name:he, unmatched with relation id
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
                    }
                ],
            )

            manifest = er.export_all(data_dir=data_dir, out_dir=out_dir)

            # Verify summary counts
            summary = manifest["summary"]
            self.assertEqual(summary["diagnostic_files"], 4)
            self.assertEqual(summary["settlements_total"], 4)
            self.assertEqual(summary["settlements_with_matches"], 2)
            self.assertEqual(summary["total_segments"], 7)
            self.assertEqual(summary["matched_segments"], 4)
            self.assertEqual(summary["matched_fuzzy_segments"], 3)
            self.assertEqual(summary["matched_ai_segments"], 1)
            self.assertEqual(summary["border_spillover_segments"], 1)
            self.assertEqual(summary["no_lamas_streets_segments"], 1)
            self.assertEqual(summary["unmatched_segments"], 1)
            self.assertEqual(summary["unmatched_lamas_streets"], 0)
            self.assertEqual(summary["unmatched_lamas_settlements"], 0)
            self.assertEqual(summary["all_export_rows"], 7)
            self.assertEqual(summary["matched_unique_streets"], 3)
            self.assertEqual(len(manifest["files"]), 5)

            # Verify UTF-8 BOM + LF and contents of osm_lamas_streets.csv
            matched_raw = (out_dir / er.MATCHED_CSV_NAME).read_bytes()
            self.assertTrue(matched_raw.startswith(b"\xef\xbb\xbf"))
            self.assertNotIn(b"\r\n", matched_raw)
            with (out_dir / er.MATCHED_CSV_NAME).open("r", encoding="utf-8-sig", newline="") as fh:
                matched_rows = list(csv.DictReader(fh))
            self.assertEqual(len(matched_rows), 4)

            w100 = next(r for r in matched_rows if r["osm_id"] == "w100")
            self.assertEqual(w100["lamas_street_name"], "גולומב")  # official overrides synonym 'בן יהודה'
            self.assertEqual(w100["match_score"], "85.7")
            self.assertEqual(w100["ai_confidence"], "0.913")
            self.assertEqual(w100["osm_type"], "way")

            # Shared border way w200 preserved for both cities
            w200_rows = [r for r in matched_rows if r["osm_id"] == "w200"]
            self.assertEqual({r["lamas_city_code"] for r in w200_rows}, {"31", "99"})
            ofakim_w200 = next(r for r in w200_rows if r["lamas_city_code"] == "31")
            self.assertEqual(ofakim_w200["osm_name_original"], "شارع السلام")
            self.assertEqual(ofakim_w200["ai_confidence"], "")

            edge_row = next(r for r in matched_rows if r["osm_id"] == "12-34-0")
            self.assertEqual(edge_row["osm_type"], "osmnx_edge")

            # Verify gzipped matched equals raw CSV
            gz_raw = gzip.decompress((out_dir / er.MATCHED_GZ_NAME).read_bytes())
            self.assertEqual(gz_raw, matched_raw)

            # Verify street rollup
            with (out_dir / er.BY_STREET_CSV_NAME).open("r", encoding="utf-8-sig", newline="") as fh:
                street_rows = list(csv.DictReader(fh))
            self.assertEqual(len(street_rows), 3)
            other_city = next(r for r in street_rows if r["lamas_city_code"] == "99")
            self.assertEqual(other_city["osm_way_count"], "2")
            self.assertEqual(other_city["match_score"], "100.0")
            self.assertEqual(other_city["sample_osm_id"], "12-34-0")

            # Verify all-segments gzipped CSV
            all_text = gzip.decompress((out_dir / er.ALL_GZ_NAME).read_bytes()).decode("utf-8-sig")
            all_rows = list(csv.DictReader(io.StringIO(all_text)))
            self.assertEqual(len(all_rows), 7)
            no_lamas_row = next(r for r in all_rows if r["osm_id"] == "r45")
            self.assertEqual(no_lamas_row["osm_type"], "relation")
            self.assertEqual(no_lamas_row["lamas_city_code"], "77")
            self.assertEqual(no_lamas_row["match_status"], "NO_LAMAS_STREETS")
            self.assertEqual(no_lamas_row["match_score"], "")

            # Verify SHA-256 checksums in manifest
            for item in manifest["files"]:
                actual = hashlib.sha256((out_dir / item["filename"]).read_bytes()).hexdigest()
                self.assertEqual(actual, item["sha256"])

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
        files = []
        for fname in (
            er.MATCHED_CSV_NAME,
            er.MATCHED_GZ_NAME,
            er.BY_STREET_CSV_NAME,
            er.UNMATCHED_LAMAS_CSV_NAME,
            er.ALL_GZ_NAME,
        ):
            (out_dir / fname).write_bytes(b"stub")
            files.append({"filename": fname, "rows": 1, "size_bytes": 4, "sha256": "0" * 64})
        manifest = {
            "generated_at": "2026-11-30T00:00:00+00:00",
            "provenance": {},
            "summary": {"settlements_total": 1, "matched_segments": 1},
            "files": files,
        }
        (out_dir / er.MANIFEST_NAME).write_text(json.dumps(manifest), encoding="utf-8")
        return manifest

    def test_publish_github_release_creates_new_release(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest = self._make_manifest_dir(root)
            calls = []

            def fake_run(cmd, **kwargs):
                calls.append(cmd)
                if cmd[:3] == ["gh", "release", "view"]:
                    return type("P", (), {"returncode": 1, "stdout": "", "stderr": "release not found"})()
                return type("P", (), {"returncode": 0, "stdout": "https://github.com/o/r/releases/tag/v1\n", "stderr": ""})()

            with (
                patch("shutil.which", return_value="/usr/bin/gh"),
                patch("subprocess.run", side_effect=fake_run),
            ):
                res = er.publish_github_release(manifest, root / "dist", tag="v1", repo="o/r")

            self.assertEqual(res["action"], "created")
            self.assertEqual(len(res["assets"]), 6)
            create_cmd = calls[1]
            self.assertEqual(create_cmd[:4], ["gh", "release", "create", "v1"])
            self.assertIn("--latest", create_cmd)
            self.assertIn("--notes-file", create_cmd)
            self.assertNotIn("--draft", create_cmd)
            self.assertNotIn("--prerelease", create_cmd)

    def test_publish_github_release_updates_existing_release_and_prerelease_flags(self):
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
                res = er.publish_github_release(
                    manifest, root / "dist", tag="v2", repo="o/r", prerelease=True
                )

            self.assertEqual(res["action"], "updated")
            self.assertEqual(calls[1][:4], ["gh", "release", "upload", "v2"])
            self.assertIn("--clobber", calls[1])
            edit_cmd = calls[2]
            self.assertEqual(edit_cmd[:4], ["gh", "release", "edit", "v2"])
            self.assertIn("--prerelease", edit_cmd)
            self.assertNotIn("--latest", edit_cmd)

    def test_publish_github_release_dry_run_and_validation(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest = self._make_manifest_dir(root)
            with patch("subprocess.run") as run_mock:
                res = er.publish_github_release(
                    manifest, root / "dist", tag="v-dry", repo="o/r", draft=True, dry_run=True
                )
            run_mock.assert_not_called()
            self.assertEqual(res["action"], "dry_run")
            with self.assertRaises(ValueError):
                er.publish_github_release(
                    manifest, root / "dist", tag="v-bad", draft=True, prerelease=True
                )

    def test_unmatched_lamas_streets_exported_for_processed_settlements_only(self):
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
                    },
                ],
            )

            manifest = er.export_all(data_dir=data_dir, out_dir=out_dir)
            summary = manifest["summary"]
            self.assertEqual(summary["total_segments"], 2)
            self.assertEqual(summary["unmatched_lamas_streets"], 1)
            self.assertEqual(summary["unmatched_lamas_settlements"], 1)
            self.assertEqual(summary["all_export_rows"], 3)

            unmatched_path = out_dir / er.UNMATCHED_LAMAS_CSV_NAME
            raw = unmatched_path.read_bytes()
            self.assertTrue(raw.startswith(b"\xef\xbb\xbf"))
            self.assertNotIn(b"\r\n", raw)
            with unmatched_path.open("r", encoding="utf-8-sig", newline="") as fh:
                reader = csv.DictReader(fh)
                self.assertEqual(reader.fieldnames, er.UNMATCHED_LAMAS_FIELDNAMES)
                unmatched_rows = list(reader)
            self.assertEqual(
                unmatched_rows,
                [
                    {
                        "lamas_city_name": "ירושלים",
                        "lamas_city_code": "3000",
                        "lamas_street_name": "פרדס רימונים",
                        "lamas_street_id": "3261",
                        "lamas_key": "3000:3261",
                        "match_status": "UNMATCHED_LAMAS",
                    }
                ],
            )

            with (out_dir / er.MATCHED_CSV_NAME).open("r", encoding="utf-8-sig", newline="") as fh:
                matched = list(csv.DictReader(fh))
            self.assertTrue(all(r["match_status"] != "UNMATCHED_LAMAS" for r in matched))
            gz_matched = gzip.decompress((out_dir / er.MATCHED_GZ_NAME).read_bytes()).decode("utf-8-sig")
            self.assertNotIn("UNMATCHED_LAMAS", gz_matched)
            with (out_dir / er.BY_STREET_CSV_NAME).open("r", encoding="utf-8-sig", newline="") as fh:
                by_street = list(csv.DictReader(fh))
            self.assertTrue(all(r["match_status"] != "UNMATCHED_LAMAS" for r in by_street))

            all_text = gzip.decompress((out_dir / er.ALL_GZ_NAME).read_bytes()).decode("utf-8-sig")
            all_rows = list(csv.DictReader(io.StringIO(all_text)))
            self.assertEqual(len(all_rows), 3)
            ul_rows = [r for r in all_rows if r["match_status"] == "UNMATCHED_LAMAS"]
            self.assertEqual(len(ul_rows), 1)
            self.assertEqual(ul_rows[0]["osm_id"], "")
            self.assertEqual(ul_rows[0]["osm_type"], "")
            self.assertEqual(ul_rows[0]["osm_name"], "")
            self.assertEqual(ul_rows[0]["osm_name_original"], "")
            self.assertEqual(ul_rows[0]["lamas_street_name"], "פרדס רימונים")
            self.assertEqual(ul_rows[0]["lamas_key"], "3000:3261")

            notes = er.build_release_notes(manifest, "data-2026-11-30")
            self.assertIn(er.UNMATCHED_LAMAS_CSV_NAME, notes)
            self.assertIn("UNMATCHED_LAMAS", notes)


if __name__ == "__main__":
    unittest.main()

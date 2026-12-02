import json
import re
from datetime import datetime
from unittest import mock
import os
import tempfile
import unittest
from pathlib import Path

from generate_index import aggregate, build_dashboard, parse_page, scan_settlements, _method_defaults


NEW_PAGE = """<!DOCTYPE html><html lang="he"><head><title>x</title>
<script id="street-records" type="application/json">[]</script>
<script id="page-meta" type="application/json">{"place":"עיר חדשה","match_pct":80.0,
"total_segments":4,"counts":{"perfect":3,"partial":1,"ai":1,"geo-review":0,"unmatched":1,"unnamed":0},
"diagnostics":{"total_osm_streets":5,"total_lamas_streets":8,"total_matched":4,
"unmatched_osm_streets":1,"ai_proposed_matches":1,"geographic_review_matches":0}}</script>
</head><body><h1>עיר חדשה</h1>
<path class="street-path" data-status="perfect"></path>
</body></html>"""

LEGACY_PAGE = """<!DOCTYPE html><html lang="he"><head><title>x</title></head><body>
<h1>מפת רחובות — כפר ותיק</h1>
<div class="diagnostics">
  <div class="diagnostics-grid">
    <div class="diagnostics-card"><div class="label">סה"כ רחובות OSM</div><div class="value">10</div></div>
    <div class="diagnostics-card"><div class="label">סה"כ רחובות למ"ס</div><div class="value">12</div></div>
    <div class="diagnostics-card"><div class="label">התאמות ודאיות</div><div class="value">3</div></div>
    <div class="diagnostics-card"><div class="label">התאמות בעזרת AI</div><div class="value">2</div></div>
    <div class="diagnostics-card"><div class="label">סה"כ התאמות</div><div class="value">3</div></div>
    <div class="diagnostics-card"><div class="label">רחובות OSM ללא התאמה</div><div class="value">7</div></div>
  </div>
</div>
<path class="street-path" data-status="unmatched"></path>
<path class="street-path" data-status="unmatched"></path>
</body></html>"""


class TestGenerateIndex(unittest.TestCase):
    def _write_pages(self, directory: Path):
        (directory / "עיר_חדשה_roads.html").write_text(NEW_PAGE, encoding="utf-8")
        (directory / "כפר_ותיק_roads.html").write_text(LEGACY_PAGE, encoding="utf-8")
        # duplicate legacy export should be deduplicated
        shutil_copy = (directory / "כפר_ותיק__Israel_roads.html")
        shutil_copy.write_text(LEGACY_PAGE, encoding="utf-8")

    def test_scan_extracts_meta_and_legacy_diagnostics(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            self._write_pages(directory)
            cities = scan_settlements(str(directory))

        self.assertEqual([c["name"] for c in cities], ["כפר ותיק", "עיר חדשה"])
        new_city = next(c for c in cities if c["name"] == "עיר חדשה")
        self.assertEqual(new_city["osm"], 5)
        self.assertEqual(new_city["matched"], 4)
        self.assertEqual(new_city["coverage"], 80.0)
        self.assertEqual(new_city["tier"], "good")
        self.assertEqual(new_city["counts"]["perfect"], 3)

        legacy = next(c for c in cities if c["name"] == "כפר ותיק")
        self.assertEqual(legacy["osm"], 10)
        self.assertEqual(legacy["matched"], 3)
        self.assertEqual(legacy["unmatched"], 7)
        self.assertEqual(legacy["coverage"], 30.0)
        self.assertEqual(legacy["tier"], "poor")

    def test_aggregate_and_dashboard_payload(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            self._write_pages(directory)
            cities = scan_settlements(str(directory))
            totals = aggregate(cities)
            output = directory / "index.html"
            data_out = directory / "dashboard_data.json"
            build_dashboard(cities, output=str(output), data_out=str(data_out))

            html = output.read_text(encoding="utf-8")
            payload = json.loads(data_out.read_text(encoding="utf-8"))

        self.assertEqual(totals["cities"], 2)
        self.assertEqual(totals["osm"], 15)
        self.assertEqual(totals["matched"], 7)
        self.assertEqual(totals["coverage"], 46.7)
        self.assertEqual(totals["buckets"][3], 1)  # legacy city, 30%
        self.assertEqual(totals["buckets"][8], 1)  # new city, 80%
        self.assertIn("התאמת רחובות OSM", html)
        for removed in ("תמונת אמת אחת", "קישור שאפשר לבדוק", "הקשר לפני הכול", "אפשר לבחון את ההחלטה", 'class="value-strip"', 'class="hero-principles"', "קופסה שחורה"):
            self.assertNotIn(removed, html)
        self.assertIn('id="dash-data"', html)
        self.assertEqual(len(payload["cities"]), 2)
        self.assertEqual(payload["totals"]["osm"], 15)

    def test_ai_approval_requires_record_evidence_not_legacy_field_name(self):
        records = [
            ["ai", "א", "רשמי א", "101", 88.5, "101", .9],
            ["ai", "ב", "רשמי ב", "", 80, "102", .8],
        ]
        with tempfile.TemporaryDirectory() as tmp:
            page = Path(tmp) / "ai.html"
            page.write_text(NEW_PAGE.replace('type="application/json">[]', 'type="application/json">' + json.dumps(records)), encoding="utf-8")
            city = parse_page(str(page))
        self.assertEqual(city["ai"], 2)
        self.assertEqual(city["ai_approved"], 1)
        self.assertEqual(city["ai_pending"], 1)
        self.assertEqual(city["ai_unknown"], 0)

    def test_legacy_ai_status_is_unknown_and_not_double_counted(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            self._write_pages(directory)
            cities = scan_settlements(str(directory))
        totals = aggregate(cities)
        self.assertEqual(totals["ai"], 3)
        self.assertEqual(totals["ai_unknown"], 3)
        self.assertEqual(totals["ai_approved"], 0)
        self.assertEqual(totals["open"], 8)  # AI is not subtracted again.
        self.assertEqual(totals["matched"] + totals["unmatched"], totals["osm"])
        self.assertIsNone(totals["lamas_coverage"])  # names / codes is not coverage

    def test_current_ai_defaults_are_exposed_without_loading_models(self):
        method = _method_defaults()
        self.assertEqual(method["DEFAULT_CONFIDENT_THRESHOLD"], 90.0)
        self.assertEqual(method["AI_MIN_CONFIDENCE"], .70)
        self.assertEqual(method["AI_MIN_CORE_WRATIO"], 75.0)
        self.assertEqual(method["AI_MAX_RAW_HITS_PER_ID"], 10)
        self.assertEqual(method["AI_MAX_APPROVED_HITS_PER_ID"], 2)

    def test_production_index_is_reproducible_and_ai_stats_reconcile(self):
        root = Path(__file__).resolve().parents[1]
        cities = scan_settlements(str(root / "HTML"))
        totals = aggregate(cities)
        self.assertEqual(totals["ai_approved"] + totals["ai_pending"] + totals["ai_unknown"], totals["ai"])
        petah = next(c for c in cities if c["name"] == "פתח תקווה")
        self.assertEqual(petah["ai_approved"], petah["ai"])
        self.assertGreaterEqual(petah["ai_approved"], 9)
        self.assertEqual(petah["ai_pending"], 0)
        self.assertEqual(petah["ai_unknown"], 0)
        checked_in = (root / "index.html").read_text(encoding="utf-8")
        stamp = re.search(r'"generated_at": "([^"]+)"', checked_in).group(1)
        epoch = str(int(datetime.fromisoformat(stamp).timestamp()))
        with tempfile.TemporaryDirectory() as tmp, mock.patch.dict(os.environ, {"SOURCE_DATE_EPOCH": epoch}):
            html = build_dashboard(cities, str(Path(tmp) / "index.html"), data_out=None)
        # With the creation stamp pinned, the rebuild must be byte-identical.
        self.assertEqual(html, checked_in)
        self.assertIn("הדף נוצר", html)
        self.assertIn("הרצת אצווה אחרונה", html)
        self.assertNotIn("@@", html)
        self.assertIn("city_code:official_code", html)
        self.assertIn("לא ייבוא אוטומטי", html)
        self.assertIn("אין בכך אישור של קהילת OSM", html)

    def test_page_creation_dates_are_read_only_when_recorded(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            self._write_pages(directory)
            meta = {"place": "עיר מתועדת", "diagnostics": {"total_osm_streets": 2, "total_matched": 1},
                    "provenance": {"generated_at": "2026-11-23T13:05:00+00:00",
                                   "osm": {"osm_snapshot_at": "2026-11-19T20:21:00+00:00"},
                                   "lamas": {"retrieved_at": "2026-11-20T08:00:00+00:00"}}}
            (directory / "dated_roads.html").write_text(
                '<html><body><script id="page-meta" type="application/json">'
                + json.dumps(meta, ensure_ascii=False) + "</script></body></html>", encoding="utf-8")
            cities = scan_settlements(str(directory))
            with mock.patch.dict(os.environ, {"SOURCE_DATE_EPOCH": "1700000000"}):
                html = build_dashboard(cities, str(directory / "index.html"), data_out=None)
        dated = next(c for c in cities if c["name"] == "עיר מתועדת")
        self.assertEqual(dated["dates"], {"generated_at": "2026-11-23T13:05:00+00:00",
                                          "generated": "23.11.2026, 15:05",
                                          "osm": "19.11.2026", "lamas": "20.11.2026"})
        self.assertTrue(all("dates" not in c for c in cities if c is not dated))
        totals = aggregate(cities)
        self.assertEqual(totals["dated_pages"], 1)
        self.assertEqual(totals["newest_page_at"], "2026-11-23T13:05:00+00:00")
        self.assertIn('<time datetime="2023-11-14T22:13:20+00:00">15.11.2023, 00:13</time>', html)
        self.assertIn("1 מתוך 3 דפי יישוב", html)
        self.assertIn("מועדי היצירה המתועדים: 23.11.2026.", html)

    def test_embedded_data_is_escaped_and_not_recursively_templated(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            self._write_pages(directory)
            cities = scan_settlements(str(directory))
            cities[0]["name"] = '@@CITIES@@</script><script>alert(1)</script>'
            html = build_dashboard(cities, str(directory / "index.html"), data_out=None)
        self.assertNotIn('</script><script>alert(1)</script>', html)
        self.assertIn('@@CITIES@@\\u003c/script>', html)

    def test_parse_page_handles_missing_geometry(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "x_roads.html"
            path.write_text("<html><body><h1>מפת רחובות — מבחן</h1></body></html>", encoding="utf-8")
            parsed = parse_page(str(path))
        self.assertEqual(parsed["name"], "מבחן")
        self.assertEqual(parsed["tier"], "none")
        self.assertEqual(parsed["coverage"], 0.0)

    def test_border_spillover_excluded_from_coverage_and_unmatched(self):
        meta = {
            "place": "גבעת שמואל בדיקה",
            "counts": {
                "perfect": 4,
                "partial": 0,
                "ai": 0,
                "geo-review": 0,
                "unmatched": 0,
                "border-spillover": 1,
                "unnamed": 0,
            },
            "diagnostics": {
                "total_osm_streets": 5,
                "total_lamas_streets": 4,
                "total_matched": 4,
                "unmatched_osm_streets": 0,
                "border_spillover_osm_streets": 1,
            },
        }
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "gs_roads.html"
            path.write_text(
                '<html><body><script id="page-meta" type="application/json">'
                + json.dumps(meta, ensure_ascii=False)
                + '</script><script id="street-records" type="application/json">[]</script></body></html>',
                encoding="utf-8",
            )
            city = parse_page(str(path))
        self.assertEqual(city["unmatched"], 0)
        self.assertEqual(city["border_spillover"], 1)
        self.assertEqual(city["coverage"], 100.0)
        totals = aggregate([city])
        self.assertEqual(totals["border_spillover"], 1)
        self.assertEqual(totals["coverage"], 100.0)
        self.assertEqual(totals["segments"]["border-spillover"], 1)


if __name__ == "__main__":
    unittest.main()

    def test_non_addressable_excluded_from_coverage_and_unmatched(self):
        meta = {
            "place": "יישוב בדיקה",
            "counts": {
                "perfect": 8,
                "partial": 0,
                "ai": 0,
                "geo-review": 0,
                "unmatched": 2,
                "non-addressable": 3,
                "border-spillover": 1,
                "unnamed": 0,
            },
            "diagnostics": {
                "total_osm_streets": 14,
                "total_lamas_streets": 10,
                "total_matched": 8,
                "unmatched_osm_streets": 2,
                "non_addressable_osm_streets": 3,
                "border_spillover_osm_streets": 1,
            },
        }
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "x_roads.html"
            path.write_text(
                '<html><body><script id="page-meta" type="application/json">'
                + json.dumps(meta, ensure_ascii=False)
                + '</script><script id="street-records" type="application/json">[]</script></body></html>',
                encoding="utf-8",
            )
            city = parse_page(str(path))
        # 8 matched out of 14 - 1 spillover - 3 non-addressable = 10.
        self.assertEqual(city["non_addressable"], 3)
        self.assertEqual(city["unmatched"], 2)
        self.assertEqual(city["coverage"], 80.0)
        totals = aggregate([city])
        self.assertEqual(totals["non_addressable"], 3)
        self.assertEqual(totals["segments"]["non-addressable"], 3)
        self.assertEqual(totals["coverage"], 80.0)

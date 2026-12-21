import base64
import csv
import hashlib
import json
import os
import stat
import tempfile
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path
from unittest.mock import MagicMock, patch

import osm_uploader as ou


CSV_COLS = [
    "lamas_city_name",
    "lamas_city_code",
    "osm_id",
    "osm_name",
    "osm_name_original",
    "lamas_street_name",
    "lamas_street_id",
    "lamas_key",
    "match_status",
    "match_score",
    "ai_confidence",
    "detail",
]


def _write_export_csv(path: Path, rows: list[dict[str, str]]) -> None:
    with path.open("w", encoding="utf-8-sig", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=CSV_COLS)
        writer.writeheader()
        for row in rows:
            writer.writerow({col: row.get(col, "") for col in CSV_COLS})


def _make_way_xml(
    way_id: int,
    *,
    version: int = 3,
    visible: str = "true",
    nds: tuple[int, ...] = (1001, 1002),
    tags: dict[str, str] | None = None,
) -> ET.Element:
    attrs = {"id": str(way_id), "version": str(version), "visible": visible}
    if version:
        attrs["timestamp"] = "2026-01-01T00:00:00Z"
        attrs["uid"] = "42"
        attrs["user"] = "mapper"
    way = ET.Element("way", attrs)
    for ref in nds:
        ET.SubElement(way, "nd", {"ref": str(ref)})
    for k, v in (tags or {}).items():
        ET.SubElement(way, "tag", {"k": k, "v": v})
    return way


def _make_node_xml(
    node_id: int,
    *,
    lat: str = "32.382",
    lon: str = "34.864",
    visible: str = "true",
    tags: dict[str, str] | None = None,
) -> ET.Element:
    node = ET.Element(
        "node",
        {"id": str(node_id), "version": "1", "lat": lat, "lon": lon, "visible": visible},
    )
    for k, v in (tags or {}).items():
        ET.SubElement(node, "tag", {"k": k, "v": v})
    return node


def _make_candidate(
    way_id: int = 101,
    target_way_id: int | None = None,
    *,
    city: str = "בית ינאי",
    city_code: str = "200",
    osm_name: str = "הים",
    osm_name_original: str = "",
    lamas_key: str = "200:101",
    street_id: str = "101",
    target_value: str | None = None,
) -> ou.StreetCandidate:
    return ou.StreetCandidate(
        way_id=way_id,
        target_way_id=way_id if target_way_id is None else target_way_id,
        lamas_city_name=city,
        lamas_city_code=city_code,
        osm_name=osm_name,
        osm_name_original=osm_name_original,
        lamas_street_name=osm_name,
        lamas_street_id=street_id,
        lamas_key=lamas_key,
        target_value=lamas_key if target_value is None else target_value,
        match_status="APPROVED_FUZZY",
        match_score=100.0,
    )


class _MockResponse:
    def __init__(self, status_code: int, body: str | bytes, url: str = "https://mock/api") -> None:
        self.status_code = status_code
        self.url = url
        self.headers: dict[str, str] = {}
        if isinstance(body, bytes):
            self.content = body
            self.text = body.decode("utf-8", errors="replace")
        else:
            self.text = body
            self.content = body.encode("utf-8")

    def json(self) -> dict:
        return json.loads(self.text)


class TestCsvLoadingAndCollisionGuard(unittest.TestCase):
    def test_csv_parsing_bom_dedup_non_way_and_filters(self):
        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "streets.csv"
            _write_export_csv(
                csv_path,
                [
                    {
                        "lamas_city_name": "בית ינאי",
                        "lamas_city_code": "200",
                        "osm_id": "w10",
                        "osm_name": "הים",
                        "lamas_street_name": "הים",
                        "lamas_street_id": "101",
                        "lamas_key": "200:101",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "95.0",
                    },
                    # Duplicate identical (way_id, target_value)
                    {
                        "lamas_city_name": "בית ינאי",
                        "lamas_city_code": "200",
                        "osm_id": "w10",
                        "osm_name": "הים",
                        "lamas_street_name": "הים",
                        "lamas_street_id": "101",
                        "lamas_key": "200:101",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "95.0",
                    },
                    # osmnx_edge non-way ID
                    {
                        "lamas_city_name": "בית ינאי",
                        "lamas_city_code": "200",
                        "osm_id": "12345-67890-0",
                        "osm_name": "שביל",
                        "lamas_street_name": "שביל",
                        "lamas_street_id": "102",
                        "lamas_key": "200:102",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "92.0",
                    },
                    # AI match below 90 with passing confidence
                    {
                        "lamas_city_name": "בית ינאי",
                        "lamas_city_code": "200",
                        "osm_id": "w11",
                        "osm_name": "אלון",
                        "lamas_street_name": "האלון",
                        "lamas_street_id": "103",
                        "lamas_key": "200:103",
                        "match_status": "APPROVED_AI",
                        "match_score": "80.0",
                        "ai_confidence": "0.95",
                    },
                    # Unmatched row must be ignored
                    {
                        "lamas_city_name": "בית ינאי",
                        "lamas_city_code": "200",
                        "osm_id": "w12",
                        "osm_name": "לא מותאם",
                        "match_status": "UNMATCHED",
                        "match_score": "40.0",
                    },
                    # Other city
                    {
                        "lamas_city_name": "קריית שמונה",
                        "lamas_city_code": "2800",
                        "osm_id": "w20",
                        "osm_name": "הרצל",
                        "lamas_street_name": "הרצל",
                        "lamas_street_id": "1",
                        "lamas_key": "2800:1",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "100.0",
                    },
                ],
            )

            res = ou.load_candidates_from_csv(csv_path, settlement="בית ינאי")
            self.assertEqual([c.way_id for c in res.candidates], [10, 11])
            self.assertEqual(len(res.skipped_records), 1)
            self.assertEqual(res.skipped_records[0].action, "SKIP_NON_WAY_ID")

            # Fuzzy-only and min-score
            res_fuzzy = ou.load_candidates_from_csv(
                csv_path,
                settlement="200",
                allowed_statuses=("APPROVED_FUZZY",),
                min_score=93.0,
            )
            self.assertEqual([c.way_id for c in res_fuzzy.candidates], [10])

            # Canonical settlement spelling variant ("קרית שמונה" vs "קריית שמונה")
            res_canon = ou.load_candidates_from_csv(csv_path, settlement="קרית שמונה")
            self.assertEqual([c.way_id for c in res_canon.candidates], [20])

            # Limit and street_id value format
            res_limit = ou.load_candidates_from_csv(
                csv_path, value_format="street_id", limit=1
            )
            self.assertEqual(len(res_limit.candidates), 1)
            self.assertEqual(res_limit.candidates[0].target_value, "101")

    def test_global_collision_guard_catches_cross_settlement_conflict_even_when_filtered(self):
        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "streets.csv"
            _write_export_csv(
                csv_path,
                [
                    {
                        "lamas_city_name": "אביחיל",
                        "lamas_city_code": "175",
                        "osm_id": "w26816727",
                        "osm_name": "הגדוד העברי",
                        "lamas_street_name": "הגדוד העברי",
                        "lamas_street_id": "102",
                        "lamas_key": "175:102",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "100.0",
                    },
                    {
                        "lamas_city_name": "אביחיל",
                        "lamas_city_code": "175",
                        "osm_id": "w999",
                        "osm_name": "המייסדים",
                        "lamas_street_name": "המייסדים",
                        "lamas_street_id": "103",
                        "lamas_key": "175:103",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "100.0",
                    },
                    {
                        "lamas_city_name": "נתניה",
                        "lamas_city_code": "7400",
                        "osm_id": "w26816727",
                        "osm_name": "הגדוד העברי",
                        "lamas_street_name": "הגדוד העברי",
                        "lamas_street_id": "207",
                        "lamas_key": "7400:207",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "100.0",
                    },
                ],
            )

            # Even though filtered ONLY to אביחיל, w26816727 must still be blocked!
            res = ou.load_candidates_from_csv(csv_path, settlement="אביחיל")
            self.assertEqual(res.conflicting_way_count, 1)
            self.assertEqual([c.way_id for c in res.candidates], [999])
            self.assertEqual(len(res.skipped_records), 1)
            self.assertEqual(res.skipped_records[0].action, "SKIP_CONFLICTING_CSV_KEYS")
            self.assertIn("7400:207", res.skipped_records[0].reason)

    def test_id_map_translation_from_seed_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "streets.csv"
            seed_path = Path(tmp) / "seed.json"
            _write_export_csv(
                csv_path,
                [
                    {
                        "lamas_city_name": "בית ינאי",
                        "lamas_city_code": "200",
                        "osm_id": "w10",
                        "osm_name": "הים",
                        "lamas_street_name": "הים",
                        "lamas_street_id": "101",
                        "lamas_key": "200:101",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "100.0",
                    },
                    {
                        "lamas_city_name": "בית ינאי",
                        "lamas_city_code": "200",
                        "osm_id": "w11",
                        "osm_name": "הגלים",
                        "lamas_street_name": "הגלים",
                        "lamas_street_id": "102",
                        "lamas_key": "200:102",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "100.0",
                    },
                ],
            )
            seed_path.write_text(
                json.dumps({"id_map": {"w10": "w50001"}}),
                encoding="utf-8",
            )
            id_map = ou.load_id_map(seed_path)
            res = ou.load_candidates_from_csv(csv_path, id_map=id_map)
            self.assertEqual(len(res.candidates), 1)
            self.assertEqual(res.candidates[0].way_id, 10)
            self.assertEqual(res.candidates[0].target_way_id, 50001)
            self.assertEqual(res.outside_id_map_count, 1)

    def test_multi_settlement_filters_and_settlements_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            csv_path = tmp_dir / "streets.csv"
            list_path = tmp_dir / "pilot.txt"
            _write_export_csv(
                csv_path,
                [
                    {
                        "lamas_city_name": "בית ינאי",
                        "lamas_city_code": "200",
                        "osm_id": "w10",
                        "osm_name": "הים",
                        "lamas_street_name": "הים",
                        "lamas_street_id": "101",
                        "lamas_key": "200:101",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "100.0",
                    },
                    {
                        "lamas_city_name": "קריית שמונה",
                        "lamas_city_code": "2800",
                        "osm_id": "w20",
                        "osm_name": "הרצל",
                        "lamas_street_name": "הרצל",
                        "lamas_street_id": "1",
                        "lamas_key": "2800:1",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "100.0",
                    },
                    {
                        "lamas_city_name": "חיפה",
                        "lamas_city_code": "4000",
                        "osm_id": "w30",
                        "osm_name": "הנביאים",
                        "lamas_street_name": "הנביאים",
                        "lamas_street_id": "2",
                        "lamas_key": "4000:2",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "100.0",
                    },
                ],
            )
            list_path.write_text(
                "# comment line\n\nבית ינאי\n  קריית שמונה  \n",
                encoding="utf-8",
            )

            res_seq = ou.load_candidates_from_csv(
                csv_path, settlement=["בית ינאי", "קריית שמונה"]
            )
            self.assertEqual([c.way_id for c in res_seq.candidates], [10, 20])

            res_comma = ou.load_candidates_from_csv(
                csv_path, settlement="בית ינאי,קריית שמונה"
            )
            self.assertEqual([c.way_id for c in res_comma.candidates], [10, 20])

            res_file = ou.load_candidates_from_csv(
                csv_path, settlements_file=list_path
            )
            self.assertEqual([c.way_id for c in res_file.candidates], [10, 20])

    def test_min_ai_confidence_guard_and_collision_participation(self):
        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "streets.csv"
            _write_export_csv(
                csv_path,
                [
                    {
                        "lamas_city_name": "ארבל",
                        "lamas_city_code": "700",
                        "osm_id": "w1",
                        "osm_name": "הערבה",
                        "lamas_street_name": "הנוטעים",
                        "lamas_street_id": "1",
                        "lamas_key": "700:1",
                        "match_status": "APPROVED_AI",
                        "match_score": "88.9",
                        "ai_confidence": "0.691",
                    },
                    {
                        "lamas_city_name": "ארבל",
                        "lamas_city_code": "700",
                        "osm_id": "w2",
                        "osm_name": "הרימון",
                        "lamas_street_name": "הרימון",
                        "lamas_street_id": "2",
                        "lamas_key": "700:2",
                        "match_status": "APPROVED_AI",
                        "match_score": "85.0",
                        "ai_confidence": "",
                    },
                    {
                        "lamas_city_name": "ארבל",
                        "lamas_city_code": "700",
                        "osm_id": "w3",
                        "osm_name": "התמר",
                        "lamas_street_name": "התמר",
                        "lamas_street_id": "3",
                        "lamas_key": "700:3",
                        "match_status": "APPROVED_AI",
                        "match_score": "88.0",
                        "ai_confidence": "0.95",
                    },
                    # Border collision: w4 matches ARBEL in fuzzy AND OTHER_CITY in low-conf AI
                    {
                        "lamas_city_name": "ארבל",
                        "lamas_city_code": "700",
                        "osm_id": "w4",
                        "osm_name": "הזית",
                        "lamas_street_name": "הזית",
                        "lamas_street_id": "4",
                        "lamas_key": "700:4",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "100.0",
                    },
                    {
                        "lamas_city_name": "שכן",
                        "lamas_city_code": "701",
                        "osm_id": "w4",
                        "osm_name": "הזית",
                        "lamas_street_name": "זית",
                        "lamas_street_id": "9",
                        "lamas_key": "701:9",
                        "match_status": "APPROVED_AI",
                        "match_score": "80.0",
                        "ai_confidence": "0.50",
                    },
                ],
            )

            res = ou.load_candidates_from_csv(csv_path, settlement="ארבל")
            self.assertEqual([c.way_id for c in res.candidates], [3])
            self.assertEqual(res.candidates[0].ai_confidence, 0.95)
            actions = {r.prod_way_id: r.action for r in res.skipped_records}
            self.assertEqual(actions["w1"], "SKIP_LOW_AI_CONFIDENCE")
            self.assertEqual(actions["w2"], "SKIP_LOW_AI_CONFIDENCE")
            self.assertEqual(actions["w4"], "SKIP_CONFLICTING_CSV_KEYS")

            res_zero = ou.load_candidates_from_csv(
                csv_path, settlement="ארבל", min_ai_confidence=0.0
            )
            self.assertEqual([c.way_id for c in res_zero.candidates], [1, 2, 3])


class TestWayEvaluationAndXmlMutation(unittest.TestCase):
    def test_evaluate_way_outcomes(self):
        cand = _make_candidate(101, osm_name="הים", lamas_key="200:101")

        # 1. Missing or deleted
        self.assertEqual(
            ou.evaluate_way_update(cand, None).status,
            "SKIP_NOT_FOUND_OR_DELETED",
        )
        self.assertEqual(
            ou.evaluate_way_update(cand, _make_way_xml(101, visible="false")).status,
            "SKIP_NOT_FOUND_OR_DELETED",
        )

        # 2. Invalid geometry (< 2 nodes)
        self.assertEqual(
            ou.evaluate_way_update(
                cand, _make_way_xml(101, nds=(1001,), tags={"highway": "residential", "name": "הים"})
            ).status,
            "SKIP_INVALID_GEOMETRY",
        )

        # 3. Not highway
        self.assertEqual(
            ou.evaluate_way_update(
                cand, _make_way_xml(101, tags={"landuse": "residential", "name": "הים"})
            ).status,
            "SKIP_NOT_HIGHWAY",
        )

        # 4. Name mismatch vs --skip-name-check
        renamed_way = _make_way_xml(101, tags={"highway": "residential", "name": "הגפן"})
        self.assertEqual(ou.evaluate_way_update(cand, renamed_way).status, "SKIP_NAME_MISMATCH")
        self.assertEqual(
            ou.evaluate_way_update(cand, renamed_way, skip_name_check=True).status,
            "MODIFY",
        )

        # 5. Arabic name + Hebrew name:he match
        arabic_cand = _make_candidate(
            41818949,
            city="אבו גוש",
            city_code="472",
            osm_name="אל ראשיד",
            osm_name_original="الرشيد",
            lamas_key="472:159",
        )
        arabic_way = _make_way_xml(
            41818949,
            tags={"highway": "service", "name": "الرشيد", "name:he": "אל ראשיד"},
        )
        self.assertEqual(ou.evaluate_way_update(arabic_cand, arabic_way).status, "MODIFY")

        # 6. Already tagged -> idempotent skip
        already_way = _make_way_xml(
            101, tags={"highway": "residential", "name": "הים", "ref:IL:cbs": "200:101"}
        )
        self.assertEqual(ou.evaluate_way_update(cand, already_way).status, "SKIP_ALREADY_TAGGED")

        # 7. Existing conflict vs overwrite
        conflict_way = _make_way_xml(
            101, tags={"highway": "residential", "name": "הים", "ref:IL:cbs": "200:999"}
        )
        self.assertEqual(
            ou.evaluate_way_update(cand, conflict_way, on_conflict="skip").status,
            "SKIP_EXISTING_TAG_CONFLICT",
        )
        overwrite_dec = ou.evaluate_way_update(cand, conflict_way, on_conflict="overwrite")
        self.assertEqual(overwrite_dec.status, "MODIFY")
        self.assertEqual(overwrite_dec.old_tag_value, "200:999")

    def test_build_modified_way_xml_preserves_nds_and_tags_and_removes_on_none(self):
        live_way = _make_way_xml(
            555,
            version=7,
            nds=(30, 10, 20),
            tags={"highway": "residential", "name": "הים", "surface": "asphalt"},
        )
        updated = ou.build_modified_way_xml(live_way, "ref:IL:cbs", "200:101")
        self.assertEqual(updated.attrib, {"id": "555", "version": "7"})
        self.assertEqual([nd.get("ref") for nd in updated.findall("nd")], ["30", "10", "20"])
        self.assertEqual(
            [(t.get("k"), t.get("v")) for t in updated.findall("tag")],
            [
                ("highway", "residential"),
                ("name", "הים"),
                ("surface", "asphalt"),
                ("ref:IL:cbs", "200:101"),
            ],
        )

        # Overwrite in place
        overwritten = ou.build_modified_way_xml(updated, "ref:IL:cbs", "200:999")
        self.assertEqual(
            [(t.get("k"), t.get("v")) for t in overwritten.findall("tag")],
            [
                ("highway", "residential"),
                ("name", "הים"),
                ("surface", "asphalt"),
                ("ref:IL:cbs", "200:999"),
            ],
        )

        # Remove tag when tag_value is None
        removed = ou.build_modified_way_xml(overwritten, "ref:IL:cbs", None)
        self.assertEqual(
            [(t.get("k"), t.get("v")) for t in removed.findall("tag")],
            [("highway", "residential"), ("name", "הים"), ("surface", "asphalt")],
        )


class TestOsmApiClientFetchBisection(unittest.TestCase):
    def test_fetch_ways_bisects_on_404_and_recovers_valid_ways(self):
        w1 = _make_way_xml(1, tags={"highway": "residential"})
        w3 = _make_way_xml(3, tags={"highway": "residential"})

        def fake_request(method, url, params=None, **kwargs):
            if url.endswith("/ways"):
                ids = params["ways"].split(",")
                if "2" in ids:
                    return _MockResponse(404, "Not Found", url)
                osm = ET.Element("osm")
                for i in ids:
                    if i == "1":
                        osm.append(w1)
                    elif i == "3":
                        osm.append(w3)
                return _MockResponse(200, ET.tostring(osm), url)
            if url.endswith("/way/1"):
                osm = ET.Element("osm")
                osm.append(w1)
                return _MockResponse(200, ET.tostring(osm), url)
            if url.endswith("/way/2"):
                return _MockResponse(410, "Gone", url)
            if url.endswith("/way/3"):
                osm = ET.Element("osm")
                osm.append(w3)
                return _MockResponse(200, ET.tostring(osm), url)
            raise AssertionError(f"Unexpected URL: {url}")

        sess = MagicMock()
        sess.request.side_effect = fake_request
        client = ou.OsmApiClient(is_sandbox=True, session=sess)

        res = client.fetch_ways([1, 2, 3])
        self.assertIsNotNone(res[1])
        self.assertIsNone(res[2])
        self.assertIsNotNone(res[3])


class TestUploadSeedAndRevertFlows(unittest.TestCase):
    def test_safety_latches(self):
        with self.assertRaises(ValueError):
            ou.run_upload(is_sandbox=False, dry_run=False, i_have_community_approval=False)

        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "streets.csv"
            report_path = Path(tmp) / "report.json"
            _write_export_csv(
                csv_path,
                [
                    {
                        "lamas_city_name": "בית ינאי",
                        "lamas_city_code": "200",
                        "osm_id": "w10",
                        "osm_name": "הים",
                        "lamas_street_name": "הים",
                        "lamas_street_id": "101",
                        "lamas_key": "200:101",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "100.0",
                    }
                ],
            )
            mock_client = MagicMock(spec=ou.OsmApiClient)
            mock_client.is_sandbox = False
            mock_client.fetch_ways.return_value = {
                10: _make_way_xml(10, version=4, tags={"highway": "residential", "name": "הים"})
            }
            # Read-only --live --dry-run succeeds without approval flag or token
            rep = ou.run_upload(
                csv_path=csv_path,
                is_sandbox=False,
                dry_run=True,
                i_have_community_approval=False,
                report_out=report_path,
                client=mock_client,
            )
            self.assertEqual(rep["summary"]["action_counts"], {"DRY_RUN_MODIFY": 1})
            mock_client.create_changeset.assert_not_called()

        # seed-sandbox refuses non-sandbox client
        prod_client = ou.OsmApiClient(is_sandbox=False)
        with self.assertRaises(ValueError):
            ou.run_seed_sandbox(settlement="בית ינאי", sandbox_client=prod_client)

    def test_upload_per_settlement_batching_and_diffresult(self):
        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "streets.csv"
            report_path = Path(tmp) / "report.json"
            _write_export_csv(
                csv_path,
                [
                    {
                        "lamas_city_name": "יישוב א",
                        "lamas_city_code": "10",
                        "osm_id": "w1",
                        "osm_name": "אחד",
                        "lamas_street_name": "אחד",
                        "lamas_street_id": "1",
                        "lamas_key": "10:1",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "100.0",
                    },
                    {
                        "lamas_city_name": "יישוב ב",
                        "lamas_city_code": "20",
                        "osm_id": "w2",
                        "osm_name": "שתיים",
                        "lamas_street_name": "שתיים",
                        "lamas_street_id": "2",
                        "lamas_key": "20:2",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "100.0",
                    },
                ],
            )

            mock_client = MagicMock(spec=ou.OsmApiClient)
            mock_client.is_sandbox = True
            mock_client.get_user_details.return_value = {"id": "1", "display_name": "bot"}
            mock_client.get_capabilities.return_value = {"maximum_elements": 10000}
            mock_client.fetch_ways.return_value = {
                1: _make_way_xml(1, version=2, tags={"highway": "residential", "name": "אחד"}),
                2: _make_way_xml(2, version=5, tags={"highway": "residential", "name": "שתיים"}),
            }
            mock_client.create_changeset.side_effect = ["7001", "7002"]
            mock_client.changeset_url.side_effect = lambda cid: f"https://master.apis.dev.openstreetmap.org/changeset/{cid}"
            mock_client.upload_osmchange.side_effect = [
                ET.fromstring('<diffResult><way old_id="1" new_id="1" new_version="3"/></diffResult>'),
                ET.fromstring('<diffResult><way old_id="2" new_id="2" new_version="6"/></diffResult>'),
            ]

            rep = ou.run_upload(
                csv_path=csv_path,
                is_sandbox=True,
                dry_run=False,
                report_out=report_path,
                client=mock_client,
            )
            self.assertEqual(mock_client.create_changeset.call_count, 2)
            self.assertEqual(mock_client.close_changeset.call_count, 2)
            self.assertEqual(rep["summary"]["action_counts"], {"MODIFIED": 2})
            self.assertEqual([r["new_version"] for r in rep["records"]], [3, 6])

    def test_upload_conflict_fallback_and_fatal_401_no_fallback(self):
        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "streets.csv"
            _write_export_csv(
                csv_path,
                [
                    {
                        "lamas_city_name": "בית ינאי",
                        "lamas_city_code": "200",
                        "osm_id": "w1",
                        "osm_name": "הים",
                        "lamas_street_name": "הים",
                        "lamas_street_id": "101",
                        "lamas_key": "200:101",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "100.0",
                    },
                    {
                        "lamas_city_name": "בית ינאי",
                        "lamas_city_code": "200",
                        "osm_id": "w2",
                        "osm_name": "החוף",
                        "lamas_street_name": "החוף",
                        "lamas_street_id": "102",
                        "lamas_key": "200:102",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "100.0",
                    },
                ],
            )

            # Case 1: 409 Conflict triggers per-way PUT fallback, one succeeds, one fails
            c1 = MagicMock(spec=ou.OsmApiClient)
            c1.is_sandbox = True
            c1.get_user_details.return_value = {"id": "1", "display_name": "bot"}
            c1.get_capabilities.return_value = {"maximum_elements": 10000}
            c1.fetch_ways.return_value = {
                1: _make_way_xml(1, version=1, tags={"highway": "residential", "name": "הים"}),
                2: _make_way_xml(2, version=1, tags={"highway": "residential", "name": "החוף"}),
            }
            c1.create_changeset.return_value = "8001"
            c1.changeset_url.return_value = "https://master.apis.dev.openstreetmap.org/changeset/8001"
            c1.upload_osmchange.side_effect = ou.OsmApiError(409, "url", "Version mismatch")
            c1.update_way.side_effect = [2, ou.OsmApiError(409, "url", "Conflict")]

            rep1 = ou.run_upload(
                csv_path=csv_path,
                is_sandbox=True,
                report_out=Path(tmp) / "rep1.json",
                client=c1,
            )
            self.assertEqual(rep1["summary"]["action_counts"], {"ERROR_UPLOAD": 1, "MODIFIED": 1})
            c1.close_changeset.assert_called_once_with("8001")

            # Case 2: 401 Unauthorized aborts immediately without individual PUT fallback
            c2 = MagicMock(spec=ou.OsmApiClient)
            c2.is_sandbox = True
            c2.get_user_details.return_value = {"id": "1", "display_name": "bot"}
            c2.get_capabilities.return_value = {"maximum_elements": 10000}
            c2.fetch_ways.return_value = {
                1: _make_way_xml(1, version=1, tags={"highway": "residential", "name": "הים"}),
                2: _make_way_xml(2, version=1, tags={"highway": "residential", "name": "החוף"}),
            }
            c2.create_changeset.return_value = "8002"
            c2.changeset_url.return_value = "https://master.apis.dev.openstreetmap.org/changeset/8002"
            c2.upload_osmchange.side_effect = ou.OsmApiError(401, "url", "Unauthorized")

            rep2 = ou.run_upload(
                csv_path=csv_path,
                is_sandbox=True,
                report_out=Path(tmp) / "rep2.json",
                client=c2,
            )
            self.assertEqual(rep2["summary"]["action_counts"], {"ERROR_UPLOAD": 2})
            c2.update_way.assert_not_called()
            c2.close_changeset.assert_called_once_with("8002")

    def test_seed_sandbox_then_upload_then_revert_end_to_end(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            csv_path = tmp_dir / "streets.csv"
            seed_path = tmp_dir / "seed.json"
            upload_report_path = tmp_dir / "upload_report.json"
            revert_report_path = tmp_dir / "revert_report.json"

            _write_export_csv(
                csv_path,
                [
                    {
                        "lamas_city_name": "בית ינאי",
                        "lamas_city_code": "200",
                        "osm_id": "w111",
                        "osm_name": "הים",
                        "lamas_street_name": "הים",
                        "lamas_street_id": "101",
                        "lamas_key": "200:101",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "100.0",
                    },
                    {
                        "lamas_city_name": "בית ינאי",
                        "lamas_city_code": "200",
                        "osm_id": "w222",
                        "osm_name": "החוף",
                        "lamas_street_name": "החוף",
                        "lamas_street_id": "102",
                        "lamas_key": "200:102",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "100.0",
                    },
                ],
            )

            # Production source client returns 2 ways sharing node 5000
            prod_client = MagicMock(spec=ou.OsmApiClient)
            prod_client.is_sandbox = False
            prod_client.fetch_ways.return_value = {
                111: _make_way_xml(
                    111,
                    version=9,
                    nds=(5000, 5001),
                    tags={"highway": "residential", "name": "הים", "ref:IL:cbs": "old"},
                ),
                222: _make_way_xml(
                    222,
                    version=3,
                    nds=(5000, 5002),
                    tags={"highway": "residential", "name": "החוף"},
                ),
            }
            prod_client.fetch_nodes.return_value = {
                5000: _make_node_xml(5000, lat="32.381", lon="34.861"),
                5001: _make_node_xml(5001, lat="32.382", lon="34.862"),
                5002: _make_node_xml(5002, lat="32.383", lon="34.863"),
            }

            sandbox_client = MagicMock(spec=ou.OsmApiClient)
            sandbox_client.is_sandbox = True
            sandbox_client.api_base = ou.SANDBOX_API_BASE
            sandbox_client.get_capabilities.return_value = {"maximum_elements": 10000}
            sandbox_client.get_user_details.return_value = {"id": "7", "display_name": "tester"}
            sandbox_client.create_changeset.side_effect = ["9001", "9002", "9003"]
            sandbox_client.changeset_url.side_effect = (
                lambda cid: f"https://master.apis.dev.openstreetmap.org/changeset/{cid}"
            )

            captured_seed_osmchange = []

            def seed_upload(cs_id, osmchange):
                captured_seed_osmchange.append(osmchange)
                # Negative IDs in order: 3 nodes (-1,-2,-3), 2 ways (-4,-5)
                ways = osmchange.findall("./create/way")
                diff = ET.Element("diffResult")
                for idx, w in enumerate(ways):
                    new_id = str(70001 + idx)
                    ET.SubElement(
                        diff,
                        "way",
                        {"old_id": w.get("id"), "new_id": new_id, "new_version": "1"},
                    )
                return diff

            sandbox_client.upload_osmchange.side_effect = seed_upload

            seed_res = ou.run_seed_sandbox(
                csv_path=csv_path,
                settlement="בית ינאי",
                limit=5,
                out_path=seed_path,
                prod_client=prod_client,
                sandbox_client=sandbox_client,
            )
            self.assertEqual(seed_res["id_map"], {"w111": "w70001", "w222": "w70002"})
            # Verify tag_key was stripped from seeded ways
            seeded_ways_xml = captured_seed_osmchange[0].findall("./create/way")
            for w_xml in seeded_ways_xml:
                tags = {t.get("k"): t.get("v") for t in w_xml.findall("tag")}
                self.assertNotIn("ref:IL:cbs", tags)
                self.assertIn("streets_name_id sandbox test copy", tags["note"])

            # Now run upload against the seeded sandbox ways
            sandbox_client.fetch_ways.return_value = {
                70001: _make_way_xml(70001, version=1, tags={"highway": "residential", "name": "הים"}),
                70002: _make_way_xml(70002, version=1, tags={"highway": "residential", "name": "החוף"}),
            }
            sandbox_client.upload_osmchange.side_effect = [
                ET.fromstring(
                    "<diffResult>"
                    '<way old_id="70001" new_id="70001" new_version="2"/>'
                    '<way old_id="70002" new_id="70002" new_version="2"/>'
                    "</diffResult>"
                )
            ]

            id_map = ou.load_id_map(seed_path)
            up_res = ou.run_upload(
                csv_path=csv_path,
                is_sandbox=True,
                id_map=id_map,
                report_out=upload_report_path,
                client=sandbox_client,
            )
            self.assertEqual(up_res["summary"]["action_counts"], {"MODIFIED": 2})

            # Now revert: w70001 still has 200:101 -> revert removes tag;
            # w70002 was edited by a human mapper to 200:999 -> must be skipped!
            sandbox_client.fetch_ways.return_value = {
                70001: _make_way_xml(
                    70001,
                    version=2,
                    tags={"highway": "residential", "name": "הים", "ref:IL:cbs": "200:101"},
                ),
                70002: _make_way_xml(
                    70002,
                    version=3,
                    tags={"highway": "residential", "name": "החוף", "ref:IL:cbs": "200:999"},
                ),
            }
            reverted_osmchanges = []

            def revert_upload(cs_id, osmchange):
                reverted_osmchanges.append(osmchange)
                return ET.fromstring(
                    '<diffResult><way old_id="70001" new_id="70001" new_version="3"/></diffResult>'
                )

            sandbox_client.upload_osmchange.side_effect = revert_upload

            rev_res = ou.run_revert(
                report_path=upload_report_path,
                is_sandbox=True,
                report_out=revert_report_path,
                client=sandbox_client,
            )
            self.assertEqual(
                rev_res["summary"]["action_counts"],
                {"REVERTED": 1, "SKIP_MODIFIED_BY_MAPPER": 1},
            )
            reverted_way = reverted_osmchanges[0].find("./modify/way")
            self.assertIsNotNone(reverted_way)
            self.assertNotIn(
                "ref:IL:cbs",
                {t.get("k") for t in reverted_way.findall("tag")},
            )

            # Cross-environment revert guard: sandbox report refused against --live
            with self.assertRaises(ValueError):
                ou.run_revert(
                    report_path=upload_report_path,
                    is_sandbox=False,
                    dry_run=True,
                )

    def test_max_elements_chunking_and_revert_restores_overwritten_tag(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            csv_path = tmp_dir / "streets.csv"
            up_report = tmp_dir / "up.json"
            rev_report = tmp_dir / "rev.json"
            _write_export_csv(
                csv_path,
                [
                    {
                        "lamas_city_name": "בית ינאי",
                        "lamas_city_code": "200",
                        "osm_id": f"w{i}",
                        "osm_name": f"רחוב {i}",
                        "lamas_street_name": f"רחוב {i}",
                        "lamas_street_id": str(i),
                        "lamas_key": f"200:{i}",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "100.0",
                    }
                    for i in (1, 2, 3)
                ],
            )
            mock_client = MagicMock(spec=ou.OsmApiClient)
            mock_client.is_sandbox = True
            mock_client.get_user_details.return_value = {"id": "1", "display_name": "bot"}
            mock_client.get_capabilities.return_value = {"maximum_elements": 10000}
            mock_client.fetch_ways.return_value = {
                1: _make_way_xml(1, version=2, tags={"highway": "residential", "name": "רחוב 1", "ref:IL:cbs": "old:1"}),
                2: _make_way_xml(2, version=2, tags={"highway": "residential", "name": "רחוב 2"}),
                3: _make_way_xml(3, version=2, tags={"highway": "residential", "name": "רחוב 3"}),
            }
            mock_client.create_changeset.side_effect = ["11", "12", "13", "14"]
            mock_client.changeset_url.side_effect = lambda c: f"https://sandbox/cs/{c}"
            mock_client.upload_osmchange.side_effect = [
                ET.fromstring(
                    '<diffResult><way old_id="1" new_id="1" new_version="3"/><way old_id="2" new_id="2" new_version="3"/></diffResult>'
                ),
                ET.fromstring('<diffResult><way old_id="3" new_id="3" new_version="3"/></diffResult>'),
            ]

            rep = ou.run_upload(
                csv_path=csv_path,
                is_sandbox=True,
                on_conflict="overwrite",
                max_elements=2,
                report_out=up_report,
                client=mock_client,
            )
            self.assertEqual(len(rep["changeset_urls"]), 2)
            self.assertEqual(rep["summary"]["action_counts"], {"MODIFIED": 3})

            # Verify revert restores way 1 back to "old:1" rather than deleting
            mock_client.fetch_ways.return_value = {
                1: _make_way_xml(1, version=3, tags={"highway": "residential", "name": "רחוב 1", "ref:IL:cbs": "200:1"}),
                2: _make_way_xml(2, version=3, tags={"highway": "residential", "name": "רחוב 2", "ref:IL:cbs": "200:2"}),
                3: _make_way_xml(3, version=3, tags={"highway": "residential", "name": "רחוב 3", "ref:IL:cbs": "200:3"}),
            }
            captured_reverts = []

            def _rev(cs_id, osmchange):
                captured_reverts.append(osmchange)
                return ET.fromstring(
                    "<diffResult>"
                    + "".join(
                        f'<way old_id="{w.get("id")}" new_id="{w.get("id")}" new_version="4"/>'
                        for w in osmchange.findall("./modify/way")
                    )
                    + "</diffResult>"
                )

            mock_client.upload_osmchange.side_effect = _rev
            rev = ou.run_revert(
                report_path=up_report,
                is_sandbox=True,
                max_elements=2,
                report_out=rev_report,
                client=mock_client,
            )
            self.assertEqual(rev["summary"]["action_counts"], {"REVERTED": 3})
            way1_rev = captured_reverts[0].findall("./modify/way")[0]
            tags1 = {t.get("k"): t.get("v") for t in way1_rev.findall("tag")}
            self.assertEqual(tags1.get("ref:IL:cbs"), "old:1")

    def test_cli_live_without_approval_exits_nonzero(self):
        rc = ou.main(["upload", "--live"])
        self.assertEqual(rc, 1)

    def test_changeset_comment_length_and_review_lines(self):
        comment = ou._build_changeset_comment(
            is_sandbox=False,
            base_message="Add ref:IL:cbs in מודיעין-מכבים-רעות (999 ways)",
            wiki_url=ou.DEFAULT_WIKI_URL,
            discussion_url=ou.DEFAULT_DISCUSSION_URL,
        )
        self.assertLessEqual(len(comment), 255)
        self.assertIn(ou.DEFAULT_WIKI_URL, comment)
        self.assertIn(ou.DEFAULT_DISCUSSION_URL, comment)
        self.assertIn(ou.DEFAULT_REPO_URL, comment)

        live_client = ou.OsmApiClient(is_sandbox=False)
        live_line = live_client.changeset_review_line("12345")
        self.assertIn("https://www.openstreetmap.org/changeset/12345", live_line)
        self.assertIn("https://osmcha.org/changesets/12345", live_line)
        self.assertIn("https://overpass-api.de/achavi/?changeset=12345", live_line)

        sb_client = ou.OsmApiClient(is_sandbox=True)
        sb_line = sb_client.changeset_review_line("12345")
        self.assertEqual(sb_line, "https://master.apis.dev.openstreetmap.org/changeset/12345")

    def test_multi_settlement_429_abort_records_skip_aborted(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            csv_path = tmp_dir / "streets.csv"
            _write_export_csv(
                csv_path,
                [
                    {
                        "lamas_city_name": "יישוב א",
                        "lamas_city_code": "10",
                        "osm_id": "w1",
                        "osm_name": "אחד",
                        "lamas_street_name": "אחד",
                        "lamas_street_id": "1",
                        "lamas_key": "10:1",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "100.0",
                    },
                    {
                        "lamas_city_name": "יישוב ב",
                        "lamas_city_code": "20",
                        "osm_id": "w2",
                        "osm_name": "שתיים",
                        "lamas_street_name": "שתיים",
                        "lamas_street_id": "2",
                        "lamas_key": "20:2",
                        "match_status": "APPROVED_FUZZY",
                        "match_score": "100.0",
                    },
                ],
            )
            mock_client = MagicMock(spec=ou.OsmApiClient)
            mock_client.is_sandbox = False
            mock_client.get_user_details.return_value = {"id": "1", "display_name": "bot"}
            mock_client.get_capabilities.return_value = {"maximum_elements": 10000}
            mock_client.fetch_ways.return_value = {
                1: _make_way_xml(1, version=1, tags={"highway": "residential", "name": "אחד"}),
                2: _make_way_xml(2, version=1, tags={"highway": "residential", "name": "שתיים"}),
            }
            mock_client.create_changeset.return_value = "9901"
            mock_client.changeset_url.return_value = "https://www.openstreetmap.org/changeset/9901"
            mock_client.changeset_review_line.return_value = "https://www.openstreetmap.org/changeset/9901"
            mock_client.upload_osmchange.side_effect = ou.OsmApiError(429, "url", "Rate limited")

            rep = ou.run_upload(
                csv_path=csv_path,
                is_sandbox=False,
                i_have_community_approval=True,
                pause_seconds=0.0,
                report_out=tmp_dir / "rep.json",
                client=mock_client,
            )
            self.assertEqual(
                rep["summary"]["action_counts"],
                {"ERROR_UPLOAD": 1, "SKIP_ABORTED": 1},
            )
            mock_client.update_way.assert_not_called()
            mock_client.close_changeset.assert_called_once_with("9901")


class TestOAuth2Pkce(unittest.TestCase):
    def test_pkce_challenge_and_authorize_url(self):
        verifier = "test-verifier-string-12345"
        expected = (
            base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest())
            .rstrip(b"=")
            .decode("ascii")
        )
        self.assertEqual(ou.compute_pkce_challenge(verifier), expected)

        url = ou.build_authorize_url(
            web_base=ou.SANDBOX_WEB_BASE,
            client_id="abc123",
            redirect_uri=ou.OOB_REDIRECT_URI,
            scopes="write_api read_prefs",
            state="st99",
            code_challenge=expected,
        )
        self.assertIn("https://master.apis.dev.openstreetmap.org/oauth2/authorize?", url)
        self.assertIn("code_challenge_method=S256", url)
        self.assertIn("urn%3Aietf%3Awg%3Aoauth%3A2.0%3Aoob", url)

    def test_run_auth_oob_saves_token_with_0600(self):
        with tempfile.TemporaryDirectory() as tmp:
            token_path = Path(tmp) / "sandbox_token.json"
            sess = MagicMock()
            sess.post.return_value = _MockResponse(
                200,
                json.dumps({"access_token": "secret-tok", "token_type": "Bearer", "scope": "write_api"}),
            )
            sess.request.return_value = _MockResponse(
                200,
                '<osm version="0.6"><user id="42" display_name="RotemSandbox"/></osm>',
            )

            rec = ou.run_auth(
                is_sandbox=True,
                client_id="cid-1",
                redirect_mode="oob",
                token_file=token_path,
                input_fn=lambda _: "auth-code-xyz",
                session=sess,
            )
            self.assertEqual(rec["user_display_name"], "RotemSandbox")
            self.assertEqual(rec["access_token"], "secret-tok")
            self.assertTrue(token_path.exists())
            file_mode = stat.S_IMODE(os.stat(token_path).st_mode)
            self.assertEqual(file_mode, 0o600)


if __name__ == "__main__":
    unittest.main()

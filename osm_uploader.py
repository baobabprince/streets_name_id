#!/usr/bin/env python3
"""Safe OpenStreetMap API 0.6 uploader for adding CBS/LAMAS street IDs to ways.

Reads matched OSM way segments from ``dist/osm_lamas_streets.csv`` and applies
the official CBS/LAMAS street identifier tag (default ``ref:IL:cbs``) onto
existing OSM ``way`` elements.

Design priorities (inspired by NeatNit's ``gtfs2osm-il`` and the OSM Automated
Edits Code of Conduct):

1. **Sandbox by default**: All write commands target the OSM editing sandbox
   (``master.apis.dev.openstreetmap.org``) unless ``--live`` *and*
   ``--i-have-community-approval`` are explicitly supplied.
2. **Global CSV collision guard**: Cross-settlement ``osm_id`` collisions (a
   border way matched to two different cities' LAMAS IDs) are detected across
   the entire CSV *before* any ``--settlement`` or ``--limit`` filter is run,
   and excluded automatically.
3. **Live verification before editing**: Current ``way`` XML is always fetched
   from the target OSM API so updates carry the latest ``version`` and exact
   ``<nd ref="..."/>`` list, verify ``highway=*`` and street name consistency,
   and never overwrite an existing conflicting tag unless explicitly asked.
4. **Clean batching & fallback**: Changesets are grouped per settlement (capped
   at ``--max-elements``), uploaded via ``osmChange 0.6``, and fall back to
   per-way ``PUT`` calls on element-level conflicts while always closing the
   changeset in ``finally``.
5. **End-to-end sandbox workflow & revert**: Includes ``auth`` (OAuth 2.0 PKCE),
   ``seed-sandbox`` (copies sample ways from live OSM into the sandbox),
   ``upload``, and ``revert`` (safe rollback from an upload JSON report).
"""

from __future__ import annotations

import argparse
import base64
import csv
import hashlib
import http.server
import json
import logging
import os
import re
import secrets
import sys
import time
import unicodedata
import urllib.parse
import webbrowser
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Mapping, Optional, Sequence, Union
from urllib.parse import urlencode

import requests

from settlement_names import canonical_key

logger = logging.getLogger("osm_uploader")

ROOT = Path(__file__).resolve().parent

SANDBOX_WEB_BASE = "https://master.apis.dev.openstreetmap.org"
SANDBOX_API_BASE = "https://master.apis.dev.openstreetmap.org/api/0.6"
LIVE_WEB_BASE = "https://www.openstreetmap.org"
LIVE_API_BASE = "https://api.openstreetmap.org/api/0.6"

OOB_REDIRECT_URI = "urn:ietf:wg:oauth:2.0:oob"
DEFAULT_SCOPES = "write_api read_prefs"

DEFAULT_CSV_PATH = ROOT / "dist" / "osm_lamas_streets.csv"
DEFAULT_TAG_KEY = "ref:IL:cbs"
DEFAULT_VALUE_FORMAT = "lamas_key"
DEFAULT_SOURCE = "data.gov.il (CBS / LAMAS street registry)"
DEFAULT_CREATED_BY = "streets_name_id-uploader/0.1"
DEFAULT_USER_AGENT = (
    "streets_name_id-uploader/0.1 (+https://github.com/baobabprince/streets_name_id)"
)
DEFAULT_REPO_URL = "https://github.com/baobabprince/streets_name_id"
DEFAULT_DISCUSSION_URL = "https://community.openstreetmap.org/t/refcbs/151183"
DEFAULT_WIKI_URL = "https://wiki.openstreetmap.org/wiki/Israel/imports/street-ids"
DEFAULT_MAX_ELEMENTS_PER_CHANGESET = 1000
DEFAULT_MIN_AI_CONFIDENCE = 0.70
DEFAULT_LIVE_PAUSE_SECONDS = 2.0
FETCH_WAYS_BATCH_SIZE = 100
FETCH_NODES_BATCH_SIZE = 200
MAX_OSM_TAG_LEN = 255

SANDBOX_TOKEN_FILE = ROOT / ".osm_sandbox_token.json"
LIVE_TOKEN_FILE = ROOT / ".osm_live_token.json"
DEFAULT_RUNS_DIR = ROOT / "sandbox_runs"
DEFAULT_LIVE_REPORTS_DIR = ROOT / "upload_reports"

APPROVED_STATUSES = ("APPROVED_FUZZY", "APPROVED_AI")
_CSV_WAY_ID_RE = re.compile(r"^w(\d+)$", re.IGNORECASE)
_FLEX_WAY_ID_RE = re.compile(r"^w?(\d+)$", re.IGNORECASE)
_TRANSIENT_HTTP_STATUSES = {429, 500, 502, 503, 504}
_FATAL_AUTH_HTTP_STATUSES = {401, 403, 429}


class OsmApiError(Exception):
    """Error raised on non-2xx responses or invalid XML from the OSM API."""

    def __init__(self, status_code: int, url: str, body: str) -> None:
        self.status_code = status_code
        self.url = url
        self.body = body
        snippet = body.strip().replace("\n", " ")[:300]
        super().__init__(f"OSM API HTTP {status_code} for {url}: {snippet}")


@dataclass(frozen=True)
class StreetCandidate:
    """One deduplicated, collision-free candidate way from the CSV."""

    way_id: int
    target_way_id: int
    lamas_city_name: str
    lamas_city_code: str
    osm_name: str
    osm_name_original: str
    lamas_street_name: str
    lamas_street_id: str
    lamas_key: str
    target_value: str
    match_status: str
    match_score: Optional[float]
    ai_confidence: Optional[float] = None


@dataclass
class WayDecision:
    """Evaluation result comparing a CSV candidate against a live OSM way."""

    candidate: StreetCandidate
    status: str
    reason: str
    old_version: Optional[int] = None
    old_tag_value: Optional[str] = None
    live_name: Optional[str] = None
    live_name_he: Optional[str] = None
    modified_way_xml: Optional[ET.Element] = None


@dataclass
class UploadRecord:
    """Audit record written to the run report and consumed by ``revert``."""

    prod_way_id: str
    target_way_id: str
    settlement: str
    lamas_key: str
    tag_key: str
    old_value: Optional[str]
    new_value: Optional[str]
    old_version: Optional[int]
    new_version: Optional[int]
    changeset_id: Optional[str]
    action: str
    reason: str


@dataclass
class CsvLoadResult:
    """Filtered upload candidates together with CSV-level skip records."""

    candidates: list[StreetCandidate] = field(default_factory=list)
    skipped_records: list[UploadRecord] = field(default_factory=list)
    total_approved_rows: int = 0
    conflicting_way_count: int = 0
    outside_id_map_count: int = 0


def _is_hebrew(text: str) -> bool:
    return any("\u0590" <= ch <= "\u05FF" for ch in text)


def _norm_name(text: Optional[str]) -> str:
    if not text:
        return ""
    return re.sub(r"\s+", " ", unicodedata.normalize("NFC", text)).strip()


def _parse_float(value: Any) -> Optional[float]:
    raw = str(value or "").strip()
    if not raw:
        return None
    try:
        return float(raw)
    except ValueError:
        return None


def _parse_way_id(raw_id: Any, *, require_w_prefix: bool = True) -> Optional[int]:
    text = str(raw_id or "").strip()
    pattern = _CSV_WAY_ID_RE if require_w_prefix else _FLEX_WAY_ID_RE
    match = pattern.match(text)
    if not match:
        return None
    return int(match.group(1))


def _format_way_id(way_id: int) -> str:
    return f"w{way_id}"


def _truncate_tag_value(value: str, max_len: int = MAX_OSM_TAG_LEN) -> str:
    """Keep OSM tag values within the API's 255-character limit."""
    text = re.sub(r"[\r\n]+", " ", value).strip()
    if len(text) <= max_len:
        return text
    return text[: max_len - 3].rstrip() + "..."


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _timestamp_slug() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


def _write_json_file(path: Path, payload: Any, *, mode: Optional[int] = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    if mode is not None:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(serialized)
        finally:
            os.chmod(path, mode)
    else:
        path.write_text(serialized, encoding="utf-8")


def load_id_map(path: Path) -> dict[int, int]:
    """Load a production-way-id -> sandbox-way-id mapping JSON file.

    Accepts either a ``seed-sandbox`` report JSON containing an ``id_map`` key
    or a flat ``{"w123": "w456"}`` / ``{"123": "456"}`` dictionary.
    """
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    raw_map = data["id_map"] if isinstance(data, dict) and "id_map" in data else data
    if not isinstance(raw_map, Mapping):
        raise ValueError(f"Invalid id_map JSON structure in {path}")
    parsed: dict[int, int] = {}
    for src_raw, dst_raw in raw_map.items():
        src_id = _parse_way_id(src_raw, require_w_prefix=False)
        dst_id = _parse_way_id(dst_raw, require_w_prefix=False)
        if src_id is None or dst_id is None:
            raise ValueError(f"Invalid way ID pair in id_map {path}: {src_raw!r} -> {dst_raw!r}")
        parsed[src_id] = dst_id
    return parsed


def parse_settlement_filters(
    settlement: Optional[Union[str, Sequence[str]]] = None,
    settlements_file: Optional[Path] = None,
) -> list[str]:
    """Combine CLI ``--settlement`` values and ``--settlements-file`` lines."""
    raw_items: list[str] = []
    if settlement is not None:
        items = [settlement] if isinstance(settlement, str) else list(settlement)
        for item in items:
            if item:
                raw_items.extend(part.strip() for part in str(item).split(","))

    if settlements_file is not None:
        text = Path(settlements_file).read_text(encoding="utf-8-sig")
        for line in text.splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            raw_items.extend(part.strip() for part in stripped.split(","))

    deduped: list[str] = []
    seen: set[str] = set()
    for entry in raw_items:
        if entry and entry not in seen:
            seen.add(entry)
            deduped.append(entry)
    return deduped


def _compile_settlement_filters(
    settlement_filters: Sequence[str],
) -> tuple[set[str], set[str]]:
    """Precompute exact and canonical settlement filter sets for O(1) lookup."""
    exact_targets = {s.strip() for s in settlement_filters if s and s.strip()}
    canon_targets = {k for s in exact_targets if (k := canonical_key(s))}
    return exact_targets, canon_targets


def _matches_settlement(
    row: Mapping[str, str],
    settlement_filters: Optional[Union[str, Sequence[str]]],
) -> bool:
    if not settlement_filters:
        return True
    filters = (
        [settlement_filters.strip()]
        if isinstance(settlement_filters, str)
        else [s.strip() for s in settlement_filters if s and s.strip()]
    )
    if not filters:
        return True

    city_name = (row.get("lamas_city_name") or "").strip()
    city_code = (row.get("lamas_city_code") or "").strip()
    city_canon = canonical_key(city_name)

    for target in filters:
        if target == city_code or target == city_name:
            return True
        target_key = canonical_key(target)
        if target_key and target_key == city_canon:
            return True
    return False


def _target_value_for_row(row: Mapping[str, str], value_format: str) -> str:
    if value_format == "lamas_key":
        return (row.get("lamas_key") or "").strip()
    if value_format == "street_id":
        return (row.get("lamas_street_id") or "").strip()
    raise ValueError(f"Unsupported value_format: {value_format!r}")


def load_candidates_from_csv(
    csv_path: Path,
    *,
    tag_key: str = DEFAULT_TAG_KEY,
    value_format: str = DEFAULT_VALUE_FORMAT,
    allowed_statuses: Sequence[str] = APPROVED_STATUSES,
    settlement: Optional[Union[str, Sequence[str]]] = None,
    settlements_file: Optional[Path] = None,
    min_score: Optional[float] = None,
    min_ai_confidence: Optional[float] = DEFAULT_MIN_AI_CONFIDENCE,
    id_map: Optional[Mapping[int, int]] = None,
    limit: Optional[int] = None,
) -> CsvLoadResult:
    """Load, validate, deduplicate, and filter way candidates from the export CSV.

    Performs a global first pass over the entire CSV *before* settlement or
    limit filtering so cross-settlement ``osm_id`` collisions are always caught.
    """
    settlement_filters = parse_settlement_filters(settlement, settlements_file)
    allowed_set = set(allowed_statuses)
    rows: list[dict[str, str]] = []
    values_by_way: dict[int, set[str]] = defaultdict(set)
    claims_by_way: dict[int, list[tuple[str, str]]] = defaultdict(list)

    with Path(csv_path).open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            status = (row.get("match_status") or "").strip()
            if status not in allowed_set:
                continue
            rows.append(row)
            way_id = _parse_way_id(row.get("osm_id"), require_w_prefix=True)
            target_value = _target_value_for_row(row, value_format)
            if way_id is not None and target_value:
                values_by_way[way_id].add(target_value)
                claims_by_way[way_id].append(
                    ((row.get("lamas_city_name") or "").strip(), target_value)
                )

    conflicting_way_ids = {wid for wid, vals in values_by_way.items() if len(vals) > 1}
    result = CsvLoadResult(
        total_approved_rows=len(rows),
        conflicting_way_count=len(conflicting_way_ids),
    )

    seen_pairs: set[tuple[int, str]] = set()
    seen_conflict_ways: set[int] = set()
    candidates: list[StreetCandidate] = []
    exact_targets, canon_targets = (
        _compile_settlement_filters(settlement_filters)
        if settlement_filters
        else (set(), set())
    )
    city_canon_cache: dict[str, str] = {}

    for row in rows:
        if exact_targets or canon_targets:
            city_name_raw = (row.get("lamas_city_name") or "").strip()
            city_code_raw = (row.get("lamas_city_code") or "").strip()
            if (
                city_code_raw not in exact_targets
                and city_name_raw not in exact_targets
            ):
                city_canon = city_canon_cache.get(city_name_raw)
                if city_canon is None:
                    city_canon = canonical_key(city_name_raw) or ""
                    city_canon_cache[city_name_raw] = city_canon
                if not city_canon or city_canon not in canon_targets:
                    continue
        score = _parse_float(row.get("match_score"))
        if min_score is not None and (score is None or score < min_score):
            continue

        raw_osm_id = (row.get("osm_id") or "").strip()
        city_name = (row.get("lamas_city_name") or "").strip()
        lamas_key = (row.get("lamas_key") or "").strip()
        target_value = _target_value_for_row(row, value_format)
        status = (row.get("match_status") or "").strip()
        ai_conf = _parse_float(row.get("ai_confidence"))

        way_id = _parse_way_id(raw_osm_id, require_w_prefix=True)
        if way_id is None:
            if id_map is None:
                result.skipped_records.append(
                    UploadRecord(
                        prod_way_id=raw_osm_id,
                        target_way_id=raw_osm_id,
                        settlement=city_name,
                        lamas_key=lamas_key,
                        tag_key=tag_key,
                        old_value=None,
                        new_value=target_value or None,
                        old_version=None,
                        new_version=None,
                        changeset_id=None,
                        action="SKIP_NON_WAY_ID",
                        reason=f"Non-way osm_id {raw_osm_id!r} cannot be tagged as an OSM way",
                    )
                )
            continue

        if not target_value:
            continue

        if id_map is not None and way_id not in id_map:
            result.outside_id_map_count += 1
            continue

        if way_id in conflicting_way_ids:
            if way_id not in seen_conflict_ways:
                seen_conflict_ways.add(way_id)
                distinct_claims = sorted(set(claims_by_way[way_id]))
                claim_desc = ", ".join(f"{c}={v}" for c, v in distinct_claims)
                result.skipped_records.append(
                    UploadRecord(
                        prod_way_id=_format_way_id(way_id),
                        target_way_id=_format_way_id(id_map[way_id] if id_map else way_id),
                        settlement=city_name,
                        lamas_key=lamas_key,
                        tag_key=tag_key,
                        old_value=None,
                        new_value=target_value,
                        old_version=None,
                        new_version=None,
                        changeset_id=None,
                        action="SKIP_CONFLICTING_CSV_KEYS",
                        reason=f"Multiple distinct target values in CSV for way w{way_id}: {claim_desc}",
                    )
                )
            continue

        if (
            status == "APPROVED_AI"
            and min_ai_confidence is not None
            and min_ai_confidence > 0
            and (ai_conf is None or ai_conf < min_ai_confidence)
        ):
            result.skipped_records.append(
                UploadRecord(
                    prod_way_id=_format_way_id(way_id),
                    target_way_id=_format_way_id(id_map[way_id] if id_map else way_id),
                    settlement=city_name,
                    lamas_key=lamas_key,
                    tag_key=tag_key,
                    old_value=None,
                    new_value=target_value,
                    old_version=None,
                    new_version=None,
                    changeset_id=None,
                    action="SKIP_LOW_AI_CONFIDENCE",
                    reason=f"APPROVED_AI confidence {ai_conf} < {min_ai_confidence}",
                )
            )
            continue

        pair = (way_id, target_value)
        if pair in seen_pairs:
            continue
        seen_pairs.add(pair)

        target_way_id = id_map[way_id] if id_map is not None else way_id
        candidates.append(
            StreetCandidate(
                way_id=way_id,
                target_way_id=target_way_id,
                lamas_city_name=city_name,
                lamas_city_code=(row.get("lamas_city_code") or "").strip(),
                osm_name=(row.get("osm_name") or "").strip(),
                osm_name_original=(row.get("osm_name_original") or "").strip(),
                lamas_street_name=(row.get("lamas_street_name") or "").strip(),
                lamas_street_id=(row.get("lamas_street_id") or "").strip(),
                lamas_key=lamas_key,
                target_value=target_value,
                match_status=status,
                match_score=score,
                ai_confidence=ai_conf,
            )
        )

    candidates.sort(key=lambda c: (c.lamas_city_name, c.target_way_id))
    if limit is not None:
        if limit < 0:
            raise ValueError("--limit must be non-negative")
        candidates = candidates[:limit]
    result.candidates = candidates
    return result


def build_modified_way_xml(
    way_elem: ET.Element,
    tag_key: str,
    tag_value: Optional[str],
) -> ET.Element:
    """Return a clean ``<way>`` copy with ``tag_key`` set/replaced or removed.

    Preserves all ``<nd>`` node references and unrelated ``<tag>`` entries in
    their exact original order. Passing ``tag_value=None`` removes ``tag_key``.
    """
    way_id = way_elem.get("id")
    version = way_elem.get("version")
    if not way_id or not version:
        raise ValueError("Live <way> element is missing required 'id' or 'version' attribute")

    new_way = ET.Element("way", {"id": way_id, "version": version})
    for nd in way_elem.findall("nd"):
        ref = nd.get("ref")
        if ref:
            ET.SubElement(new_way, "nd", {"ref": ref})

    replaced = False
    for tag in way_elem.findall("tag"):
        key = tag.get("k")
        val = tag.get("v", "")
        if key is None:
            continue
        if key == tag_key:
            if tag_value is not None and not replaced:
                ET.SubElement(new_way, "tag", {"k": tag_key, "v": tag_value})
                replaced = True
            continue
        ET.SubElement(new_way, "tag", {"k": key, "v": val})

    if tag_value is not None and not replaced:
        ET.SubElement(new_way, "tag", {"k": tag_key, "v": tag_value})

    return new_way


def _way_tags_dict(way_elem: ET.Element) -> dict[str, str]:
    tags: dict[str, str] = {}
    for tag in way_elem.findall("tag"):
        k = tag.get("k")
        if k is not None:
            tags[k] = tag.get("v", "")
    return tags


def evaluate_way_update(
    candidate: StreetCandidate,
    live_way_elem: Optional[ET.Element],
    *,
    tag_key: str = DEFAULT_TAG_KEY,
    on_conflict: str = "skip",
    skip_name_check: bool = False,
) -> WayDecision:
    """Decide whether a live OSM ``way`` may safely receive ``tag_key``."""
    if live_way_elem is None or live_way_elem.get("visible") == "false":
        return WayDecision(
            candidate=candidate,
            status="SKIP_NOT_FOUND_OR_DELETED",
            reason=f"Way w{candidate.target_way_id} was not found or is deleted on target OSM server",
        )

    version_str = live_way_elem.get("version")
    old_version = int(version_str) if version_str and version_str.isdigit() else None
    nds = live_way_elem.findall("nd")
    if len(nds) < 2:
        return WayDecision(
            candidate=candidate,
            status="SKIP_INVALID_GEOMETRY",
            reason=f"Way w{candidate.target_way_id} has fewer than 2 nodes ({len(nds)})",
            old_version=old_version,
        )

    tags = _way_tags_dict(live_way_elem)
    live_raw = _norm_name(tags.get("name"))
    live_he = _norm_name(tags.get("name:he"))

    if not tags.get("highway"):
        return WayDecision(
            candidate=candidate,
            status="SKIP_NOT_HIGHWAY",
            reason=f"Way w{candidate.target_way_id} has no 'highway' tag",
            old_version=old_version,
            live_name=live_raw or None,
            live_name_he=live_he or None,
        )

    if not skip_name_check:
        live_effective = live_he if (live_he and _is_hebrew(live_he)) else live_raw
        exp_name = _norm_name(candidate.osm_name)
        exp_orig = _norm_name(candidate.osm_name_original)
        name_matches = (
            (bool(exp_name) and live_effective == exp_name)
            or (bool(exp_orig) and live_raw == exp_orig)
            or (not live_he and bool(exp_name) and live_raw == exp_name)
        )
        if not name_matches:
            return WayDecision(
                candidate=candidate,
                status="SKIP_NAME_MISMATCH",
                reason=(
                    f"Live name mismatch on w{candidate.target_way_id}: "
                    f"expected {exp_name!r} (orig={exp_orig!r}), "
                    f"found name={live_raw!r}, name:he={live_he!r}"
                ),
                old_version=old_version,
                live_name=live_raw or None,
                live_name_he=live_he or None,
            )

    existing_val = tags.get(tag_key)
    if existing_val == candidate.target_value:
        return WayDecision(
            candidate=candidate,
            status="SKIP_ALREADY_TAGGED",
            reason=f"Way w{candidate.target_way_id} already has {tag_key}={existing_val!r}",
            old_version=old_version,
            old_tag_value=existing_val,
            live_name=live_raw or None,
            live_name_he=live_he or None,
        )

    if existing_val is not None and on_conflict != "overwrite":
        return WayDecision(
            candidate=candidate,
            status="SKIP_EXISTING_TAG_CONFLICT",
            reason=(
                f"Way w{candidate.target_way_id} already has {tag_key}={existing_val!r} "
                f"(candidate wants {candidate.target_value!r}; on_conflict={on_conflict})"
            ),
            old_version=old_version,
            old_tag_value=existing_val,
            live_name=live_raw or None,
            live_name_he=live_he or None,
        )

    modified_way = build_modified_way_xml(live_way_elem, tag_key, candidate.target_value)
    return WayDecision(
        candidate=candidate,
        status="MODIFY",
        reason="Overwrite existing tag" if existing_val is not None else "Add missing tag",
        old_version=old_version,
        old_tag_value=existing_val,
        live_name=live_raw or None,
        live_name_he=live_he or None,
        modified_way_xml=modified_way,
    )


class OsmApiClient:
    """Minimal OSM API 0.6 HTTP client with retry and multi-fetch 404 bisection."""

    def __init__(
        self,
        *,
        is_sandbox: bool = True,
        access_token: Optional[str] = None,
        user_agent: str = DEFAULT_USER_AGENT,
        timeout: int = 30,
        session: Optional[requests.Session] = None,
    ) -> None:
        self.is_sandbox = is_sandbox
        self.api_base = SANDBOX_API_BASE if is_sandbox else LIVE_API_BASE
        self.web_base = SANDBOX_WEB_BASE if is_sandbox else LIVE_WEB_BASE
        self.access_token = access_token
        self.user_agent = user_agent
        self.timeout = timeout
        self.session = session or requests.Session()

    def changeset_url(self, changeset_id: str) -> str:
        return f"{self.web_base}/changeset/{changeset_id}"

    def changeset_review_line(self, changeset_id: str) -> str:
        url = self.changeset_url(changeset_id)
        if self.is_sandbox:
            return url
        return (
            f"{url} | OSMCha: https://osmcha.org/changesets/{changeset_id} "
            f"| Achavi: https://overpass-api.de/achavi/?changeset={changeset_id}"
        )

    def _request(
        self,
        method: str,
        path: str,
        *,
        auth: bool = False,
        params: Optional[Mapping[str, str]] = None,
        data: Optional[bytes] = None,
        content_type: str = "application/xml; charset=utf-8",
        max_retries: int = 3,
    ) -> requests.Response:
        url = f"{self.api_base}/{path.lstrip('/')}"
        headers = {"User-Agent": self.user_agent}
        if data is not None:
            headers["Content-Type"] = content_type
        if auth:
            if not self.access_token:
                raise OsmApiError(401, url, "Missing OAuth2 access token for authenticated call")
            headers["Authorization"] = f"Bearer {self.access_token}"

        last_exc: Optional[Exception] = None
        for attempt in range(max_retries + 1):
            try:
                resp = self.session.request(
                    method,
                    url,
                    params=params,
                    data=data,
                    headers=headers,
                    timeout=self.timeout,
                )
            except requests.RequestException as exc:
                last_exc = exc
                if attempt < max_retries:
                    time.sleep(min(8.0, 0.5 * (2**attempt)))
                    continue
                raise OsmApiError(0, url, str(exc)) from exc

            if 200 <= resp.status_code < 300:
                return resp

            if resp.status_code in _TRANSIENT_HTTP_STATUSES and attempt < max_retries:
                retry_after = resp.headers.get("Retry-After", "").strip()
                delay = (
                    float(retry_after)
                    if retry_after.isdigit()
                    else min(10.0, 0.5 * (2**attempt))
                )
                logger.warning(
                    "Transient HTTP %d on %s %s; retrying in %.1fs",
                    resp.status_code,
                    method,
                    url,
                    delay,
                )
                time.sleep(delay)
                continue

            raise OsmApiError(resp.status_code, resp.url or url, resp.text)

        raise OsmApiError(0, url, str(last_exc or "Unknown request error"))

    def get_capabilities(self) -> dict[str, Any]:
        resp = self._request("GET", "capabilities", auth=False)
        root = ET.fromstring(resp.content)
        max_elems = 10000
        cs_elem = root.find(".//changesets")
        if cs_elem is not None:
            raw_max = cs_elem.get("maximum_elements", "")
            if raw_max.isdigit():
                max_elems = int(raw_max)
        status_elem = root.find(".//status")
        return {
            "maximum_elements": max_elems,
            "api_status": status_elem.get("api") if status_elem is not None else None,
            "database_status": status_elem.get("database") if status_elem is not None else None,
        }

    def get_user_details(self) -> dict[str, str]:
        resp = self._request("GET", "user/details", auth=True)
        root = ET.fromstring(resp.content)
        user_elem = root.find(".//user")
        if user_elem is None:
            raise OsmApiError(200, resp.url, "Unexpected user/details XML without <user>")
        return {
            "id": user_elem.get("id", ""),
            "display_name": user_elem.get("display_name", ""),
        }

    def _fetch_element_chunk(
        self,
        ids: Sequence[int],
        *,
        plural_path: str,
        singular_path: str,
        tag_name: str,
        query_key: str,
    ) -> dict[int, Optional[ET.Element]]:
        if not ids:
            return {}
        if len(ids) == 1:
            elem_id = ids[0]
            try:
                resp = self._request("GET", f"{singular_path}/{elem_id}", auth=False)
            except OsmApiError as exc:
                if exc.status_code in (404, 410):
                    return {elem_id: None}
                raise
            root = ET.fromstring(resp.content)
            found = root.find(tag_name)
            return {elem_id: found}

        joined = ",".join(str(x) for x in ids)
        try:
            resp = self._request("GET", plural_path, auth=False, params={query_key: joined})
        except OsmApiError as exc:
            if exc.status_code == 404:
                mid = len(ids) // 2
                left = self._fetch_element_chunk(
                    ids[:mid],
                    plural_path=plural_path,
                    singular_path=singular_path,
                    tag_name=tag_name,
                    query_key=query_key,
                )
                right = self._fetch_element_chunk(
                    ids[mid:],
                    plural_path=plural_path,
                    singular_path=singular_path,
                    tag_name=tag_name,
                    query_key=query_key,
                )
                left.update(right)
                return left
            raise

        root = ET.fromstring(resp.content)
        results: dict[int, Optional[ET.Element]] = {elem_id: None for elem_id in ids}
        for elem in root.findall(tag_name):
            raw_id = elem.get("id", "")
            if raw_id.isdigit():
                results[int(raw_id)] = elem
        return results

    def _fetch_elements(
        self,
        ids: Sequence[int],
        *,
        plural_path: str,
        singular_path: str,
        tag_name: str,
        query_key: str,
        batch_size: int,
    ) -> dict[int, Optional[ET.Element]]:
        unique_ids = list(dict.fromkeys(ids))
        collected: dict[int, Optional[ET.Element]] = {}
        for idx in range(0, len(unique_ids), batch_size):
            chunk = unique_ids[idx : idx + batch_size]
            collected.update(
                self._fetch_element_chunk(
                    chunk,
                    plural_path=plural_path,
                    singular_path=singular_path,
                    tag_name=tag_name,
                    query_key=query_key,
                )
            )
        return collected

    def fetch_ways(self, way_ids: Sequence[int]) -> dict[int, Optional[ET.Element]]:
        """Batch-fetch live ``<way>`` XML elements, isolating any missing IDs."""
        return self._fetch_elements(
            way_ids,
            plural_path="ways",
            singular_path="way",
            tag_name="way",
            query_key="ways",
            batch_size=FETCH_WAYS_BATCH_SIZE,
        )

    def fetch_nodes(self, node_ids: Sequence[int]) -> dict[int, Optional[ET.Element]]:
        """Batch-fetch live ``<node>`` XML elements, isolating any missing IDs."""
        return self._fetch_elements(
            node_ids,
            plural_path="nodes",
            singular_path="node",
            tag_name="node",
            query_key="nodes",
            batch_size=FETCH_NODES_BATCH_SIZE,
        )

    def create_changeset(self, tags: Mapping[str, str]) -> str:
        osm = ET.Element("osm", {"version": "0.6", "generator": DEFAULT_CREATED_BY})
        cs = ET.SubElement(osm, "changeset")
        for key, value in tags.items():
            if value:
                ET.SubElement(
                    cs,
                    "tag",
                    {"k": str(key), "v": _truncate_tag_value(str(value))},
                )
        payload = ET.tostring(osm, encoding="utf-8", xml_declaration=True)
        resp = self._request("PUT", "changeset/create", auth=True, data=payload)
        changeset_id = resp.text.strip()
        if not changeset_id.isdigit():
            raise OsmApiError(resp.status_code, resp.url, f"Invalid changeset ID: {changeset_id!r}")
        return changeset_id

    def upload_osmchange(self, changeset_id: str, osmchange_elem: ET.Element) -> ET.Element:
        payload = ET.tostring(osmchange_elem, encoding="utf-8", xml_declaration=True)
        resp = self._request(
            "POST",
            f"changeset/{changeset_id}/upload",
            auth=True,
            data=payload,
        )
        return ET.fromstring(resp.content)

    def update_way(self, changeset_id: str, way_elem: ET.Element) -> int:
        way_copy = _clone_elem_with_changeset(way_elem, changeset_id)
        way_id = way_copy.get("id")
        osm = ET.Element("osm", {"version": "0.6", "generator": DEFAULT_CREATED_BY})
        osm.append(way_copy)
        payload = ET.tostring(osm, encoding="utf-8", xml_declaration=True)
        resp = self._request("PUT", f"way/{way_id}", auth=True, data=payload)
        new_ver = resp.text.strip()
        if not new_ver.isdigit():
            raise OsmApiError(resp.status_code, resp.url, f"Invalid version reply: {new_ver!r}")
        return int(new_ver)

    def close_changeset(self, changeset_id: str) -> None:
        self._request("PUT", f"changeset/{changeset_id}/close", auth=True)


def _clone_elem_with_changeset(elem: ET.Element, changeset_id: str) -> ET.Element:
    cloned = ET.fromstring(ET.tostring(elem, encoding="unicode"))
    cloned.set("changeset", str(changeset_id))
    return cloned


def _build_changeset_comment(
    *,
    is_sandbox: bool,
    base_message: str,
    wiki_url: Optional[str] = None,
    discussion_url: Optional[str] = None,
    repo_url: str = DEFAULT_REPO_URL,
) -> str:
    prefix = "[SANDBOX TEST] " if is_sandbox else ""
    parts = [f"{prefix}{base_message}"]
    if wiki_url:
        parts.append(f"Wiki: {wiki_url}")
    if discussion_url:
        parts.append(f"Discussion: {discussion_url}")
    if repo_url:
        parts.append(f"Source: {repo_url}")

    comment = parts[0]
    for extra in parts[1:]:
        candidate = f"{comment} | {extra}"
        if len(candidate) <= MAX_OSM_TAG_LEN:
            comment = candidate
    return _truncate_tag_value(comment, MAX_OSM_TAG_LEN)


def _parse_diff_result_ways(diff_root: ET.Element) -> dict[str, tuple[str, Optional[int]]]:
    """Map ``old_id`` -> ``(new_id, new_version)`` from a ``<diffResult>``."""
    out: dict[str, tuple[str, Optional[int]]] = {}
    for way_elem in diff_root.findall("way"):
        old_id = way_elem.get("old_id", "")
        new_id = way_elem.get("new_id", old_id)
        ver_raw = way_elem.get("new_version", "")
        new_ver = int(ver_raw) if ver_raw.isdigit() else None
        if old_id:
            out[old_id] = (new_id, new_ver)
    return out


def _upload_way_modifications_batch(
    client: OsmApiClient,
    *,
    changeset_tags: Mapping[str, str],
    items: Sequence[tuple[ET.Element, Callable[[Optional[int], str, str, str], UploadRecord]]],
) -> tuple[Optional[str], list[UploadRecord], bool]:
    """Open one changeset, upload ``<modify>`` ways via osmChange with fallback.

    Returns ``(changeset_id, records, aborted_fatal)``. Always closes the
    changeset in ``finally``.
    """
    records: list[UploadRecord] = []
    aborted_fatal = False
    changeset_id = client.create_changeset(changeset_tags)
    try:
        osmchange = ET.Element(
            "osmChange",
            {"version": "0.6", "generator": DEFAULT_CREATED_BY},
        )
        modify_elem = ET.SubElement(osmchange, "modify")
        for way_xml, _ in items:
            modify_elem.append(_clone_elem_with_changeset(way_xml, changeset_id))

        try:
            diff_root = client.upload_osmchange(changeset_id, osmchange)
            diff_ways = _parse_diff_result_ways(diff_root)
            for way_xml, make_record in items:
                wid = way_xml.get("id", "")
                _, new_ver = diff_ways.get(wid, (wid, None))
                records.append(
                    make_record(new_ver, changeset_id, "MODIFIED", "Uploaded via osmChange")
                )
        except OsmApiError as exc:
            if exc.status_code in _FATAL_AUTH_HTTP_STATUSES:
                logger.error(
                    "Fatal HTTP %d during osmChange upload on changeset %s; aborting batch.",
                    exc.status_code,
                    changeset_id,
                )
                aborted_fatal = True
                for _, make_record in items:
                    records.append(
                        make_record(None, changeset_id, "ERROR_UPLOAD", str(exc))
                    )
            else:
                logger.warning(
                    "osmChange failed (HTTP %d) on changeset %s; falling back to per-way PUT: %s",
                    exc.status_code,
                    changeset_id,
                    exc,
                )
                for way_xml, make_record in items:
                    try:
                        new_ver = client.update_way(changeset_id, way_xml)
                        records.append(
                            make_record(
                                new_ver,
                                changeset_id,
                                "MODIFIED",
                                "Uploaded via individual PUT fallback",
                            )
                        )
                    except OsmApiError as item_exc:
                        records.append(
                            make_record(None, changeset_id, "ERROR_UPLOAD", str(item_exc))
                        )
                        if item_exc.status_code in _FATAL_AUTH_HTTP_STATUSES:
                            aborted_fatal = True
                            break
                if aborted_fatal and len(records) < len(items):
                    for _, make_record in items[len(records) :]:
                        records.append(
                            make_record(
                                None,
                                changeset_id,
                                "ERROR_UPLOAD",
                                "Aborted after fatal API response",
                            )
                        )
    finally:
        try:
            client.close_changeset(changeset_id)
        except OsmApiError as close_exc:
            logger.error("Failed to close changeset %s: %s", changeset_id, close_exc)

    return changeset_id, records, aborted_fatal


def resolve_token_file(is_sandbox: bool, token_file: Optional[Path] = None) -> Path:
    if token_file is not None:
        return Path(token_file)
    return SANDBOX_TOKEN_FILE if is_sandbox else LIVE_TOKEN_FILE


def load_access_token(
    *,
    is_sandbox: bool,
    token_arg: Optional[str] = None,
    token_file: Optional[Path] = None,
) -> Optional[str]:
    if token_arg and token_arg.strip():
        return token_arg.strip()
    env_key = "OSM_SANDBOX_TOKEN" if is_sandbox else "OSM_LIVE_TOKEN"
    for candidate_key in (env_key, "OSM_ACCESS_TOKEN"):
        val = os.environ.get(candidate_key, "").strip()
        if val:
            return val
    path = resolve_token_file(is_sandbox, token_file)
    if path.exists():
        data = json.loads(path.read_text(encoding="utf-8"))
        token = str(data.get("access_token") or "").strip()
        if token:
            return token
    return None


def _require_write_safety(is_sandbox: bool, dry_run: bool, i_have_community_approval: bool) -> None:
    if not is_sandbox and not dry_run and not i_have_community_approval:
        raise ValueError(
            "Refusing live production write without --i-have-community-approval. "
            "Use --sandbox (default) or --dry-run first, and only write to live OSM "
            "after community forum approval."
        )


def _print_decision_summary(
    *,
    env_label: str,
    dry_run: bool,
    tag_key: str,
    decisions: Sequence[WayDecision],
    csv_skipped: Sequence[UploadRecord],
) -> None:
    counts = Counter(d.status for d in decisions)
    for rec in csv_skipped:
        counts[rec.action] += 1

    print(f"\n=== OSM Upload Plan ({env_label}, dry_run={dry_run}, tag={tag_key}) ===")
    for status, cnt in sorted(counts.items()):
        print(f"  {status}: {cnt}")

    by_city: dict[str, Counter[str]] = defaultdict(Counter)
    for d in decisions:
        by_city[d.candidate.lamas_city_name][d.status] += 1
    for rec in csv_skipped:
        by_city[rec.settlement or "(unknown)"][rec.action] += 1

    if by_city:
        print("\nBy settlement:")
        for city in sorted(by_city):
            parts = ", ".join(f"{k}={v}" for k, v in sorted(by_city[city].items()))
            print(f"  {city}: {parts}")


def _default_report_dir(is_sandbox: bool) -> Path:
    return DEFAULT_RUNS_DIR if is_sandbox else DEFAULT_LIVE_REPORTS_DIR


def run_upload(
    *,
    csv_path: Path = DEFAULT_CSV_PATH,
    is_sandbox: bool = True,
    dry_run: bool = False,
    i_have_community_approval: bool = False,
    access_token: Optional[str] = None,
    settlement: Optional[Union[str, Sequence[str]]] = None,
    settlements_file: Optional[Path] = None,
    id_map: Optional[Mapping[int, int]] = None,
    tag_key: str = DEFAULT_TAG_KEY,
    value_format: str = DEFAULT_VALUE_FORMAT,
    allowed_statuses: Sequence[str] = APPROVED_STATUSES,
    min_score: Optional[float] = None,
    min_ai_confidence: Optional[float] = DEFAULT_MIN_AI_CONFIDENCE,
    limit: Optional[int] = None,
    on_conflict: str = "skip",
    skip_name_check: bool = False,
    max_elements: int = DEFAULT_MAX_ELEMENTS_PER_CHANGESET,
    source_tag: str = DEFAULT_SOURCE,
    discussion_url: Optional[str] = DEFAULT_DISCUSSION_URL,
    wiki_url: Optional[str] = DEFAULT_WIKI_URL,
    pause_seconds: Optional[float] = None,
    report_out: Optional[Path] = None,
    client: Optional[OsmApiClient] = None,
) -> dict[str, Any]:
    """Evaluate CSV candidates against live OSM ways and optionally upload tags."""
    _require_write_safety(is_sandbox, dry_run, i_have_community_approval)

    if max_elements <= 0:
        raise ValueError("--max-elements must be positive")

    settlement_filters = parse_settlement_filters(settlement, settlements_file)
    csv_loaded = load_candidates_from_csv(
        csv_path,
        tag_key=tag_key,
        value_format=value_format,
        allowed_statuses=allowed_statuses,
        settlement=settlement,
        settlements_file=settlements_file,
        min_score=min_score,
        min_ai_confidence=min_ai_confidence,
        id_map=id_map,
        limit=limit,
    )

    api_client = client or OsmApiClient(
        is_sandbox=is_sandbox,
        access_token=None if dry_run else access_token,
    )

    live_ways: dict[int, Optional[ET.Element]] = {}
    if csv_loaded.candidates:
        live_ways = api_client.fetch_ways([c.target_way_id for c in csv_loaded.candidates])

    decisions: list[WayDecision] = [
        evaluate_way_update(
            cand,
            live_ways.get(cand.target_way_id),
            tag_key=tag_key,
            on_conflict=on_conflict,
            skip_name_check=skip_name_check,
        )
        for cand in csv_loaded.candidates
    ]

    env_label = "sandbox" if is_sandbox else "live"
    _print_decision_summary(
        env_label=env_label,
        dry_run=dry_run,
        tag_key=tag_key,
        decisions=decisions,
        csv_skipped=csv_loaded.skipped_records,
    )

    records: list[UploadRecord] = list(csv_loaded.skipped_records)
    modify_decisions: list[WayDecision] = []
    for decision in decisions:
        if decision.status == "MODIFY":
            modify_decisions.append(decision)
        else:
            cand = decision.candidate
            records.append(
                UploadRecord(
                    prod_way_id=_format_way_id(cand.way_id),
                    target_way_id=_format_way_id(cand.target_way_id),
                    settlement=cand.lamas_city_name,
                    lamas_key=cand.lamas_key,
                    tag_key=tag_key,
                    old_value=decision.old_tag_value,
                    new_value=cand.target_value,
                    old_version=decision.old_version,
                    new_version=None,
                    changeset_id=None,
                    action=decision.status,
                    reason=decision.reason,
                )
            )

    changeset_urls: list[str] = []
    changeset_ids: list[str] = []
    user_info: Optional[dict[str, str]] = None

    if dry_run or not modify_decisions:
        for decision in modify_decisions:
            cand = decision.candidate
            records.append(
                UploadRecord(
                    prod_way_id=_format_way_id(cand.way_id),
                    target_way_id=_format_way_id(cand.target_way_id),
                    settlement=cand.lamas_city_name,
                    lamas_key=cand.lamas_key,
                    tag_key=tag_key,
                    old_value=decision.old_tag_value,
                    new_value=cand.target_value,
                    old_version=decision.old_version,
                    new_version=None,
                    changeset_id=None,
                    action="DRY_RUN_MODIFY",
                    reason=decision.reason,
                )
            )
    else:
        user_info = api_client.get_user_details()
        caps = api_client.get_capabilities()
        effective_max = min(max_elements, int(caps.get("maximum_elements", 10000)))
        effective_pause = (
            (0.0 if is_sandbox else DEFAULT_LIVE_PAUSE_SECONDS)
            if pause_seconds is None
            else max(0.0, pause_seconds)
        )

        grouped: dict[str, list[WayDecision]] = defaultdict(list)
        for decision in modify_decisions:
            grouped[decision.candidate.lamas_city_name].append(decision)

        batches_to_run: list[tuple[str, list[WayDecision]]] = []
        for city_name in sorted(grouped):
            city_decisions = grouped[city_name]
            for start in range(0, len(city_decisions), effective_max):
                batches_to_run.append((city_name, city_decisions[start : start + effective_max]))

        for idx, (city_name, batch) in enumerate(batches_to_run):
            comment = _build_changeset_comment(
                is_sandbox=is_sandbox,
                base_message=f"Add {tag_key} in {city_name} ({len(batch)} ways)",
                wiki_url=wiki_url,
                discussion_url=discussion_url,
            )
            cs_tags = {
                "created_by": DEFAULT_CREATED_BY,
                "comment": comment,
                "source": source_tag,
                "bot": "yes",
            }
            batch_items: list[
                tuple[ET.Element, Callable[[Optional[int], str, str, str], UploadRecord]]
            ] = []
            for decision in batch:
                assert decision.modified_way_xml is not None
                cand = decision.candidate

                def _make_record(
                    new_ver: Optional[int],
                    cs_id: str,
                    action: str,
                    reason: str,
                    *,
                    _cand: StreetCandidate = cand,
                    _dec: WayDecision = decision,
                ) -> UploadRecord:
                    return UploadRecord(
                        prod_way_id=_format_way_id(_cand.way_id),
                        target_way_id=_format_way_id(_cand.target_way_id),
                        settlement=_cand.lamas_city_name,
                        lamas_key=_cand.lamas_key,
                        tag_key=tag_key,
                        old_value=_dec.old_tag_value,
                        new_value=_cand.target_value,
                        old_version=_dec.old_version,
                        new_version=new_ver,
                        changeset_id=cs_id,
                        action=action,
                        reason=reason,
                    )

                batch_items.append((decision.modified_way_xml, _make_record))

            cs_id, batch_records, aborted_fatal = _upload_way_modifications_batch(
                api_client,
                changeset_tags=cs_tags,
                items=batch_items,
            )
            records.extend(batch_records)
            if cs_id:
                changeset_ids.append(cs_id)
                changeset_urls.append(api_client.changeset_url(cs_id))
            if aborted_fatal:
                for _, rem_batch in batches_to_run[idx + 1 :]:
                    for decision in rem_batch:
                        cand = decision.candidate
                        records.append(
                            UploadRecord(
                                prod_way_id=_format_way_id(cand.way_id),
                                target_way_id=_format_way_id(cand.target_way_id),
                                settlement=cand.lamas_city_name,
                                lamas_key=cand.lamas_key,
                                tag_key=tag_key,
                                old_value=decision.old_tag_value,
                                new_value=cand.target_value,
                                old_version=decision.old_version,
                                new_version=None,
                                changeset_id=None,
                                action="SKIP_ABORTED",
                                reason="Skipped after fatal API error in prior batch",
                            )
                        )
                break
            if effective_pause > 0 and idx + 1 < len(batches_to_run):
                time.sleep(effective_pause)

    action_counts = dict(sorted(Counter(r.action for r in records).items()))
    report_path = (
        Path(report_out)
        if report_out is not None
        else _default_report_dir(is_sandbox) / f"upload_report_{env_label}_{_timestamp_slug()}.json"
    )
    settlement_filter_meta: Any
    if not settlement_filters:
        settlement_filter_meta = None
    elif len(settlement_filters) == 1 and settlements_file is None:
        settlement_filter_meta = settlement_filters[0]
    else:
        settlement_filter_meta = settlement_filters

    report = {
        "schema_version": 1,
        "generated_at": _utc_now_iso(),
        "environment": env_label,
        "dry_run": dry_run,
        "csv_path": str(csv_path),
        "tag_key": tag_key,
        "value_format": value_format,
        "settlement_filter": settlement_filter_meta,
        "min_ai_confidence": min_ai_confidence,
        "user": user_info,
        "summary": {
            "total_approved_csv_rows": csv_loaded.total_approved_rows,
            "global_conflicting_ways_detected": csv_loaded.conflicting_way_count,
            "candidates_evaluated": len(csv_loaded.candidates),
            "outside_id_map_skipped": csv_loaded.outside_id_map_count,
            "action_counts": action_counts,
        },
        "changeset_urls": changeset_urls,
        "records": [asdict(r) for r in records],
    }
    _write_json_file(report_path, report)
    report["report_path"] = str(report_path)

    print(f"\nReport written: {report_path}")
    if changeset_ids:
        print("Changesets:")
        for cid in changeset_ids:
            print(f"  {api_client.changeset_review_line(cid)}")
    elif changeset_urls:
        print("Changesets:")
        for url in changeset_urls:
            print(f"  {url}")
    return report


def run_seed_sandbox(
    *,
    csv_path: Path = DEFAULT_CSV_PATH,
    settlement: str,
    limit: int = 15,
    tag_key: str = DEFAULT_TAG_KEY,
    value_format: str = DEFAULT_VALUE_FORMAT,
    allowed_statuses: Sequence[str] = APPROVED_STATUSES,
    min_ai_confidence: Optional[float] = DEFAULT_MIN_AI_CONFIDENCE,
    access_token: Optional[str] = None,
    out_path: Optional[Path] = None,
    prod_client: Optional[OsmApiClient] = None,
    sandbox_client: Optional[OsmApiClient] = None,
) -> dict[str, Any]:
    """Copy a small sample of real production ways into the OSM sandbox."""
    if limit <= 0:
        raise ValueError("--limit must be positive")

    target_sandbox = sandbox_client or OsmApiClient(is_sandbox=True, access_token=access_token)
    if not target_sandbox.is_sandbox or target_sandbox.api_base != SANDBOX_API_BASE:
        raise ValueError("seed-sandbox may only write to the OSM sandbox server")

    source_prod = prod_client or OsmApiClient(is_sandbox=False, access_token=None)

    csv_loaded = load_candidates_from_csv(
        csv_path,
        tag_key=tag_key,
        value_format=value_format,
        allowed_statuses=allowed_statuses,
        settlement=settlement,
        min_ai_confidence=min_ai_confidence,
    )
    if not csv_loaded.candidates:
        raise ValueError(f"No eligible candidates found in {csv_path} for settlement {settlement!r}")

    # Fetch slightly more than limit so deleted/invalid ways don't shrink the sample.
    probe_candidates = csv_loaded.candidates[: max(limit * 2, limit)]
    prod_ways = source_prod.fetch_ways([c.way_id for c in probe_candidates])

    selected: list[tuple[StreetCandidate, ET.Element]] = []
    for cand in probe_candidates:
        way_elem = prod_ways.get(cand.way_id)
        if way_elem is None or way_elem.get("visible") == "false":
            continue
        if len(way_elem.findall("nd")) < 2:
            continue
        if not _way_tags_dict(way_elem).get("highway"):
            continue
        selected.append((cand, way_elem))
        if len(selected) >= limit:
            break

    if not selected:
        raise ValueError(f"No live highway ways could be fetched from production for {settlement!r}")

    unique_prod_node_ids: list[int] = []
    seen_node_ids: set[int] = set()
    for _, way_elem in selected:
        for nd in way_elem.findall("nd"):
            ref = nd.get("ref", "")
            if ref.isdigit():
                nid = int(ref)
                if nid not in seen_node_ids:
                    seen_node_ids.add(nid)
                    unique_prod_node_ids.append(nid)

    prod_nodes = source_prod.fetch_nodes(unique_prod_node_ids)

    node_temp_ids: dict[str, str] = {}
    node_elements: list[ET.Element] = []
    next_temp_id = -1
    for nid in unique_prod_node_ids:
        node_elem = prod_nodes.get(nid)
        if node_elem is None or node_elem.get("visible") == "false":
            continue
        lat = node_elem.get("lat")
        lon = node_elem.get("lon")
        if lat is None or lon is None:
            continue
        temp_id = str(next_temp_id)
        next_temp_id -= 1
        node_temp_ids[str(nid)] = temp_id
        new_node = ET.Element("node", {"id": temp_id, "lat": lat, "lon": lon})
        for tag in node_elem.findall("tag"):
            k = tag.get("k")
            if k is not None:
                ET.SubElement(new_node, "tag", {"k": k, "v": tag.get("v", "")})
        node_elements.append(new_node)

    way_temp_map: list[tuple[str, StreetCandidate, ET.Element]] = []
    for cand, way_elem in selected:
        refs = [nd.get("ref", "") for nd in way_elem.findall("nd")]
        if len(refs) < 2 or any(r not in node_temp_ids for r in refs):
            logger.warning("Skipping prod w%d in seed because some nodes are missing", cand.way_id)
            continue
        temp_wid = str(next_temp_id)
        next_temp_id -= 1
        new_way = ET.Element("way", {"id": temp_wid})
        for r in refs:
            ET.SubElement(new_way, "nd", {"ref": node_temp_ids[r]})
        for tag in way_elem.findall("tag"):
            k = tag.get("k")
            if k is None or k == tag_key or k == "note":
                continue
            ET.SubElement(new_way, "tag", {"k": k, "v": tag.get("v", "")})
        ET.SubElement(
            new_way,
            "tag",
            {
                "k": "note",
                "v": _truncate_tag_value(
                    f"streets_name_id sandbox test copy of prod w{cand.way_id}"
                ),
            },
        )
        way_temp_map.append((temp_wid, cand, new_way))

    if not way_temp_map:
        raise ValueError("No complete ways with all nodes available to seed into sandbox")

    caps = target_sandbox.get_capabilities()
    max_elems = int(caps.get("maximum_elements", 10000))
    total_create_elems = len(node_elements) + len(way_temp_map)
    if total_create_elems > max_elems:
        raise ValueError(
            f"Seed batch needs {total_create_elems} elements, exceeding sandbox "
            f"changeset limit {max_elems}; reduce --limit."
        )

    user_info = target_sandbox.get_user_details()
    cs_tags = {
        "created_by": DEFAULT_CREATED_BY,
        "comment": _build_changeset_comment(
            is_sandbox=True,
            base_message=f"Seed {len(way_temp_map)} sample street ways from {settlement}",
        ),
        "source": "OpenStreetMap production sample",
        "bot": "yes",
    }

    cs_id = target_sandbox.create_changeset(cs_tags)
    try:
        osmchange = ET.Element(
            "osmChange",
            {"version": "0.6", "generator": DEFAULT_CREATED_BY},
        )
        create_elem = ET.SubElement(osmchange, "create")
        for node_xml in node_elements:
            node_xml.set("changeset", cs_id)
            create_elem.append(node_xml)
        for _, _, way_xml in way_temp_map:
            way_xml.set("changeset", cs_id)
            create_elem.append(way_xml)

        diff_root = target_sandbox.upload_osmchange(cs_id, osmchange)
    finally:
        try:
            target_sandbox.close_changeset(cs_id)
        except OsmApiError as close_exc:
            logger.error("Failed to close sandbox seed changeset %s: %s", cs_id, close_exc)

    diff_ways = _parse_diff_result_ways(diff_root)
    id_map: dict[str, str] = {}
    seeded_ways: list[dict[str, Any]] = []
    for temp_wid, cand, _ in way_temp_map:
        if temp_wid not in diff_ways:
            raise OsmApiError(500, target_sandbox.api_base, f"Missing diffResult for temp way {temp_wid}")
        new_wid_str, new_ver = diff_ways[temp_wid]
        prod_key = _format_way_id(cand.way_id)
        sandbox_key = f"w{new_wid_str}"
        id_map[prod_key] = sandbox_key
        seeded_ways.append(
            {
                "prod_way_id": prod_key,
                "sandbox_way_id": sandbox_key,
                "sandbox_version": new_ver,
                "osm_name": cand.osm_name,
                "lamas_key": cand.lamas_key,
            }
        )

    seed_file = (
        Path(out_path)
        if out_path is not None
        else DEFAULT_RUNS_DIR / f"seed_{_timestamp_slug()}.json"
    )
    payload = {
        "schema_version": 1,
        "environment": "sandbox",
        "created_at": _utc_now_iso(),
        "settlement": settlement,
        "tag_key": tag_key,
        "user": user_info,
        "sandbox_changeset_id": cs_id,
        "sandbox_changeset_url": target_sandbox.changeset_url(cs_id),
        "node_count": len(node_elements),
        "way_count": len(way_temp_map),
        "id_map": id_map,
        "ways": seeded_ways,
    }
    _write_json_file(seed_file, payload)
    payload["seed_path"] = str(seed_file)

    print(f"\nSeeded {len(seeded_ways)} ways ({len(node_elements)} nodes) into OSM Sandbox.")
    print(f"Seed changeset: {payload['sandbox_changeset_url']}")
    print(f"Seed id_map file: {seed_file}")
    print("\nNext commands:")
    print(
        f'  .venv/bin/python osm_uploader.py upload --sandbox --settlement "{settlement}" '
        f'--id-map "{seed_file}" --dry-run'
    )
    print(
        f'  .venv/bin/python osm_uploader.py upload --sandbox --settlement "{settlement}" '
        f'--id-map "{seed_file}"'
    )
    return payload


def run_revert(
    *,
    report_path: Path,
    is_sandbox: bool = True,
    dry_run: bool = False,
    i_have_community_approval: bool = False,
    access_token: Optional[str] = None,
    max_elements: int = DEFAULT_MAX_ELEMENTS_PER_CHANGESET,
    report_out: Optional[Path] = None,
    client: Optional[OsmApiClient] = None,
) -> dict[str, Any]:
    """Safely revert ``MODIFIED`` ways recorded in an upload JSON report."""
    _require_write_safety(is_sandbox, dry_run, i_have_community_approval)
    if max_elements <= 0:
        raise ValueError("--max-elements must be positive")

    src_report = json.loads(Path(report_path).read_text(encoding="utf-8"))
    report_env = src_report.get("environment")
    expected_env = "sandbox" if is_sandbox else "live"
    if report_env != expected_env:
        raise ValueError(
            f"Report environment {report_env!r} does not match target environment {expected_env!r}"
        )

    mod_records = [r for r in src_report.get("records", []) if r.get("action") == "MODIFIED"]
    api_client = client or OsmApiClient(
        is_sandbox=is_sandbox,
        access_token=None if dry_run else access_token,
    )

    target_ids: list[int] = []
    for rec in mod_records:
        tid = _parse_way_id(rec.get("target_way_id"), require_w_prefix=False)
        if tid is not None:
            target_ids.append(tid)

    live_ways = api_client.fetch_ways(target_ids) if target_ids else {}

    revert_records: list[UploadRecord] = []
    ready_items: list[tuple[dict[str, Any], ET.Element, Optional[int]]] = []
    orig_changesets: set[str] = set()

    for rec in mod_records:
        tid = _parse_way_id(rec.get("target_way_id"), require_w_prefix=False)
        if tid is None:
            continue
        tag_key = str(rec.get("tag_key") or src_report.get("tag_key") or DEFAULT_TAG_KEY)
        expected_current = rec.get("new_value")
        restore_value = rec.get("old_value")
        if rec.get("changeset_id"):
            orig_changesets.add(str(rec["changeset_id"]))

        live_elem = live_ways.get(tid)
        if live_elem is None or live_elem.get("visible") == "false":
            revert_records.append(
                UploadRecord(
                    prod_way_id=str(rec.get("prod_way_id", _format_way_id(tid))),
                    target_way_id=str(rec.get("target_way_id", _format_way_id(tid))),
                    settlement=str(rec.get("settlement", "")),
                    lamas_key=str(rec.get("lamas_key", "")),
                    tag_key=tag_key,
                    old_value=expected_current,
                    new_value=restore_value,
                    old_version=None,
                    new_version=None,
                    changeset_id=None,
                    action="SKIP_NOT_FOUND_OR_DELETED",
                    reason=f"Way w{tid} not found or deleted during revert",
                )
            )
            continue

        ver_raw = live_elem.get("version")
        live_ver = int(ver_raw) if ver_raw and ver_raw.isdigit() else None
        live_tags = _way_tags_dict(live_elem)
        live_val = live_tags.get(tag_key)

        if live_val != expected_current:
            revert_records.append(
                UploadRecord(
                    prod_way_id=str(rec.get("prod_way_id", _format_way_id(tid))),
                    target_way_id=str(rec.get("target_way_id", _format_way_id(tid))),
                    settlement=str(rec.get("settlement", "")),
                    lamas_key=str(rec.get("lamas_key", "")),
                    tag_key=tag_key,
                    old_value=live_val,
                    new_value=restore_value,
                    old_version=live_ver,
                    new_version=None,
                    changeset_id=None,
                    action="SKIP_MODIFIED_BY_MAPPER",
                    reason=(
                        f"Live {tag_key}={live_val!r} differs from recorded {expected_current!r}; "
                        "skipping revert to preserve subsequent edit"
                    ),
                )
            )
            continue

        reverted_xml = build_modified_way_xml(live_elem, tag_key, restore_value)
        ready_items.append((rec, reverted_xml, live_ver))

    changeset_urls: list[str] = []
    changeset_ids: list[str] = []
    user_info: Optional[dict[str, str]] = None

    if dry_run or not ready_items:
        for rec, _, live_ver in ready_items:
            tag_key = str(rec.get("tag_key") or src_report.get("tag_key") or DEFAULT_TAG_KEY)
            revert_records.append(
                UploadRecord(
                    prod_way_id=str(rec.get("prod_way_id", "")),
                    target_way_id=str(rec.get("target_way_id", "")),
                    settlement=str(rec.get("settlement", "")),
                    lamas_key=str(rec.get("lamas_key", "")),
                    tag_key=tag_key,
                    old_value=rec.get("new_value"),
                    new_value=rec.get("old_value"),
                    old_version=live_ver,
                    new_version=None,
                    changeset_id=None,
                    action="DRY_RUN_REVERT",
                    reason="Ready to restore prior tag state",
                )
            )
    else:
        user_info = api_client.get_user_details()
        caps = api_client.get_capabilities()
        effective_max = min(max_elements, int(caps.get("maximum_elements", 10000)))
        cs_list_str = ",".join(sorted(orig_changesets)) or "unknown"

        for start in range(0, len(ready_items), effective_max):
            batch = ready_items[start : start + effective_max]
            cs_tags = {
                "created_by": DEFAULT_CREATED_BY,
                "comment": _build_changeset_comment(
                    is_sandbox=is_sandbox,
                    base_message=f"Revert streets_name_id tag edit from changeset(s) {cs_list_str}",
                ),
                "bot": "yes",
            }
            batch_items: list[
                tuple[ET.Element, Callable[[Optional[int], str, str, str], UploadRecord]]
            ] = []
            for rec, way_xml, live_ver in batch:
                tag_key = str(rec.get("tag_key") or src_report.get("tag_key") or DEFAULT_TAG_KEY)

                def _make_revert_record(
                    new_ver: Optional[int],
                    cs_id: str,
                    action: str,
                    reason: str,
                    *,
                    _rec: dict[str, Any] = rec,
                    _tag_key: str = tag_key,
                    _live_ver: Optional[int] = live_ver,
                ) -> UploadRecord:
                    return UploadRecord(
                        prod_way_id=str(_rec.get("prod_way_id", "")),
                        target_way_id=str(_rec.get("target_way_id", "")),
                        settlement=str(_rec.get("settlement", "")),
                        lamas_key=str(_rec.get("lamas_key", "")),
                        tag_key=_tag_key,
                        old_value=_rec.get("new_value"),
                        new_value=_rec.get("old_value"),
                        old_version=_live_ver,
                        new_version=new_ver,
                        changeset_id=cs_id,
                        action="REVERTED" if action == "MODIFIED" else action,
                        reason=reason,
                    )

                batch_items.append((way_xml, _make_revert_record))

            cs_id, batch_records, aborted_fatal = _upload_way_modifications_batch(
                api_client,
                changeset_tags=cs_tags,
                items=batch_items,
            )
            revert_records.extend(batch_records)
            if cs_id:
                changeset_ids.append(cs_id)
                changeset_urls.append(api_client.changeset_url(cs_id))
            if aborted_fatal:
                break

    action_counts = dict(sorted(Counter(r.action for r in revert_records).items()))
    out_report_path = (
        Path(report_out)
        if report_out is not None
        else _default_report_dir(is_sandbox) / f"revert_report_{expected_env}_{_timestamp_slug()}.json"
    )
    out_payload = {
        "schema_version": 1,
        "generated_at": _utc_now_iso(),
        "environment": expected_env,
        "dry_run": dry_run,
        "source_report": str(report_path),
        "user": user_info,
        "summary": {
            "source_modified_records": len(mod_records),
            "action_counts": action_counts,
        },
        "changeset_urls": changeset_urls,
        "records": [asdict(r) for r in revert_records],
    }
    _write_json_file(out_report_path, out_payload)
    out_payload["report_path"] = str(out_report_path)

    print(f"\n=== Revert Summary ({expected_env}, dry_run={dry_run}) ===")
    for k, v in action_counts.items():
        print(f"  {k}: {v}")
    print(f"Revert report written: {out_report_path}")
    if changeset_ids:
        for cid in changeset_ids:
            print(f"  {api_client.changeset_review_line(cid)}")
    else:
        for url in changeset_urls:
            print(f"  {url}")
    return out_payload


def compute_pkce_challenge(code_verifier: str) -> str:
    """Compute RFC 7636 S256 code challenge from a code_verifier."""
    digest = hashlib.sha256(code_verifier.encode("ascii")).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


def build_authorize_url(
    *,
    web_base: str,
    client_id: str,
    redirect_uri: str,
    scopes: str,
    state: str,
    code_challenge: str,
) -> str:
    params = {
        "response_type": "code",
        "client_id": client_id,
        "redirect_uri": redirect_uri,
        "scope": scopes,
        "state": state,
        "code_challenge": code_challenge,
        "code_challenge_method": "S256",
    }
    return f"{web_base}/oauth2/authorize?{urlencode(params)}"


def _capture_localhost_oauth_code(port: int, expected_state: str, timeout: int = 180) -> str:
    captured: dict[str, Optional[str]] = {"code": None, "error": None}

    class _CallbackHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            parsed = urllib.parse.urlparse(self.path)
            qs = urllib.parse.parse_qs(parsed.query)
            state_got = (qs.get("state") or [""])[0]
            if state_got != expected_state:
                captured["error"] = "OAuth2 state mismatch"
                body = b"State mismatch. You may close this tab."
                self.send_response(400)
            elif "error" in qs:
                captured["error"] = (qs.get("error_description") or qs["error"])[0]
                body = b"Authorization failed. Check terminal output."
                self.send_response(400)
            elif "code" in qs:
                captured["code"] = qs["code"][0]
                body = b"Authorization received! You can close this tab and return to the terminal."
                self.send_response(200)
            else:
                captured["error"] = "Missing authorization code in callback"
                body = b"Missing code parameter."
                self.send_response(400)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:
            return

    server = http.server.HTTPServer(("127.0.0.1", port), _CallbackHandler)
    server.timeout = 1.0
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline and captured["code"] is None and captured["error"] is None:
            server.handle_request()
    finally:
        server.server_close()

    if captured["error"]:
        raise RuntimeError(captured["error"])
    if not captured["code"]:
        raise TimeoutError(f"Timed out after {timeout}s waiting for OAuth callback on port {port}")
    return captured["code"]


def run_auth(
    *,
    is_sandbox: bool = True,
    client_id: str,
    client_secret: Optional[str] = None,
    scopes: str = DEFAULT_SCOPES,
    redirect_mode: str = "oob",
    port: int = 8765,
    token_file: Optional[Path] = None,
    input_fn: Callable[[str], str] = input,
    session: Optional[requests.Session] = None,
) -> dict[str, Any]:
    """Run interactive OAuth 2.0 PKCE flow and persist token with 0600 mode."""
    web_base = SANDBOX_WEB_BASE if is_sandbox else LIVE_WEB_BASE
    env_label = "sandbox" if is_sandbox else "live"
    redirect_uri = (
        OOB_REDIRECT_URI if redirect_mode == "oob" else f"http://127.0.0.1:{port}/callback"
    )

    code_verifier = secrets.token_urlsafe(64)
    code_challenge = compute_pkce_challenge(code_verifier)
    state = secrets.token_urlsafe(24)

    auth_url = build_authorize_url(
        web_base=web_base,
        client_id=client_id,
        redirect_uri=redirect_uri,
        scopes=scopes,
        state=state,
        code_challenge=code_challenge,
    )

    print(f"\n=== OSM {env_label.upper()} OAuth 2.0 Authorization ===")
    print("Open this URL in your browser and authorize access:\n")
    print(f"  {auth_url}\n")

    if redirect_mode == "oob":
        auth_code = input_fn("Paste the authorization code shown by OSM: ").strip()
        if not auth_code:
            raise ValueError("Empty authorization code provided")
    else:
        try:
            webbrowser.open(auth_url)
        except Exception:
            pass
        print(f"Waiting for callback on {redirect_uri} ...")
        auth_code = _capture_localhost_oauth_code(port, state)

    http_sess = session or requests.Session()
    token_data = {
        "grant_type": "authorization_code",
        "code": auth_code,
        "redirect_uri": redirect_uri,
        "client_id": client_id,
        "code_verifier": code_verifier,
    }
    if client_secret:
        token_data["client_secret"] = client_secret

    token_url = f"{web_base}/oauth2/token"
    resp = http_sess.post(
        token_url,
        data=token_data,
        headers={"User-Agent": DEFAULT_USER_AGENT},
        timeout=30,
    )
    if not (200 <= resp.status_code < 300):
        raise OsmApiError(resp.status_code, token_url, resp.text)

    token_json = resp.json()
    access_token = str(token_json.get("access_token") or "").strip()
    if not access_token:
        raise OsmApiError(resp.status_code, token_url, "Token response missing access_token")

    verify_client = OsmApiClient(
        is_sandbox=is_sandbox,
        access_token=access_token,
        session=http_sess,
    )
    user_info = verify_client.get_user_details()

    saved_path = resolve_token_file(is_sandbox, token_file)
    record = {
        "environment": env_label,
        "access_token": access_token,
        "token_type": token_json.get("token_type", "Bearer"),
        "scope": token_json.get("scope", scopes),
        "user_id": user_info.get("id", ""),
        "user_display_name": user_info.get("display_name", ""),
        "created_at": _utc_now_iso(),
    }
    _write_json_file(saved_path, record, mode=0o600)
    print(
        f"Authenticated as {record['user_display_name']!r} (uid={record['user_id']}). "
        f"Token saved to {saved_path} (chmod 600)."
    )
    return record


def _add_env_flags(parser: argparse.ArgumentParser) -> None:
    env_group = parser.add_mutually_exclusive_group()
    env_group.add_argument(
        "--sandbox",
        action="store_true",
        help="Target OSM Sandbox (master.apis.dev.openstreetmap.org) [default]",
    )
    env_group.add_argument(
        "--live",
        action="store_true",
        help="Target live production OSM (www.openstreetmap.org)",
    )
    parser.add_argument(
        "--token",
        default=None,
        help="OAuth2 access token (otherwise reads OSM_*_TOKEN env or local token file)",
    )
    parser.add_argument(
        "--token-file",
        type=Path,
        default=None,
        help="Path to OAuth2 token JSON file",
    )


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Safe OpenStreetMap API 0.6 uploader for CBS/LAMAS street IDs"
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable debug logging")
    subparsers = parser.add_subparsers(dest="command", required=True)

    # auth
    auth_p = subparsers.add_parser("auth", help="Authorize via OAuth 2.0 PKCE and save token")
    _add_env_flags(auth_p)
    auth_p.add_argument("--client-id", required=True, help="OAuth2 Client ID from OSM settings")
    auth_p.add_argument("--client-secret", default=None, help="Optional OAuth2 Client Secret")
    auth_p.add_argument("--scopes", default=DEFAULT_SCOPES, help="Space-separated OAuth2 scopes")
    auth_p.add_argument(
        "--redirect-mode",
        choices=("oob", "localhost"),
        default="oob",
        help="OAuth redirect URI mode (default: oob -> urn:ietf:wg:oauth:2.0:oob)",
    )
    auth_p.add_argument("--port", type=int, default=8765, help="Localhost callback port")

    # seed-sandbox
    seed_p = subparsers.add_parser(
        "seed-sandbox",
        help="Copy sample production ways for one settlement into the OSM Sandbox",
    )
    seed_p.add_argument("--csv", type=Path, default=DEFAULT_CSV_PATH, help="Input CSV path")
    seed_p.add_argument(
        "--settlement",
        required=True,
        help="Settlement name or LAMAS code to sample (e.g. 'בית ינאי')",
    )
    seed_p.add_argument("--limit", type=int, default=15, help="Number of sample ways (default: 15)")
    seed_p.add_argument("--tag-key", default=DEFAULT_TAG_KEY, help="Tag key to strip before seeding")
    seed_p.add_argument(
        "--value-format",
        choices=("lamas_key", "street_id"),
        default=DEFAULT_VALUE_FORMAT,
    )
    seed_p.add_argument("--fuzzy-only", action="store_true", help="Only sample APPROVED_FUZZY rows")
    seed_p.add_argument(
        "--min-ai-confidence",
        type=float,
        default=DEFAULT_MIN_AI_CONFIDENCE,
        help=f"Minimum ai_confidence for APPROVED_AI rows (default: {DEFAULT_MIN_AI_CONFIDENCE})",
    )
    seed_p.add_argument("--token", default=None, help="Sandbox OAuth2 access token")
    seed_p.add_argument("--token-file", type=Path, default=None, help="Sandbox token JSON file")
    seed_p.add_argument("--out", type=Path, default=None, help="Output seed JSON path")

    # upload
    up_p = subparsers.add_parser("upload", help="Validate and upload street ID tags to OSM")
    _add_env_flags(up_p)
    up_p.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch live ways and write audit report without opening any changeset",
    )
    up_p.add_argument(
        "--i-have-community-approval",
        action="store_true",
        help="Required explicit confirmation for non-dry-run --live writes",
    )
    up_p.add_argument("--csv", type=Path, default=DEFAULT_CSV_PATH, help="Input CSV path")
    up_p.add_argument(
        "--settlement",
        action="append",
        default=None,
        help="Filter by settlement name/code (repeatable or comma-separated)",
    )
    up_p.add_argument(
        "--settlements-file",
        type=Path,
        default=None,
        help="Text file with settlement names/codes (one per line, # comments allowed)",
    )
    up_p.add_argument(
        "--id-map",
        type=Path,
        default=None,
        help="JSON mapping prod way IDs to sandbox way IDs (accepts seed-sandbox output)",
    )
    up_p.add_argument("--tag-key", default=DEFAULT_TAG_KEY, help="OSM tag key (default: ref:IL:cbs)")
    up_p.add_argument(
        "--value-format",
        choices=("lamas_key", "street_id"),
        default=DEFAULT_VALUE_FORMAT,
        help="Tag value format: lamas_key (city:street) or street_id",
    )
    up_p.add_argument(
        "--statuses",
        nargs="+",
        default=list(APPROVED_STATUSES),
        help="Allowed CSV match_status values",
    )
    up_p.add_argument("--fuzzy-only", action="store_true", help="Shorthand for --statuses APPROVED_FUZZY")
    up_p.add_argument("--min-score", type=float, default=None, help="Minimum CSV match_score")
    up_p.add_argument(
        "--min-ai-confidence",
        type=float,
        default=DEFAULT_MIN_AI_CONFIDENCE,
        help=f"Minimum ai_confidence for APPROVED_AI rows (default: {DEFAULT_MIN_AI_CONFIDENCE})",
    )
    up_p.add_argument("--limit", type=int, default=None, help="Maximum candidate ways to process")
    up_p.add_argument(
        "--on-conflict",
        choices=("skip", "overwrite"),
        default="skip",
        help="Behavior when target way already has a different tag_key value",
    )
    up_p.add_argument(
        "--skip-name-check",
        action="store_true",
        help="Skip live street name consistency verification",
    )
    up_p.add_argument(
        "--max-elements",
        type=int,
        default=DEFAULT_MAX_ELEMENTS_PER_CHANGESET,
        help="Max ways per changeset (default: 1000)",
    )
    up_p.add_argument("--source", default=DEFAULT_SOURCE, help="Changeset source tag")
    up_p.add_argument(
        "--discussion-url",
        default=DEFAULT_DISCUSSION_URL,
        help="Community forum discussion URL",
    )
    up_p.add_argument(
        "--wiki-url",
        default=DEFAULT_WIKI_URL,
        help="OSM Wiki documentation URL",
    )
    up_p.add_argument(
        "--pause-seconds",
        type=float,
        default=None,
        help="Seconds to pause between changesets (default: 0 sandbox, 2.0 live)",
    )
    up_p.add_argument("--report-out", type=Path, default=None, help="Output JSON report path")

    # revert
    rev_p = subparsers.add_parser("revert", help="Revert MODIFIED ways from an upload JSON report")
    _add_env_flags(rev_p)
    rev_p.add_argument("--report", type=Path, required=True, help="Upload report JSON path")
    rev_p.add_argument("--dry-run", action="store_true", help="Plan revert without writing")
    rev_p.add_argument(
        "--i-have-community-approval",
        action="store_true",
        help="Required explicit confirmation for non-dry-run --live reverts",
    )
    rev_p.add_argument("--max-elements", type=int, default=DEFAULT_MAX_ELEMENTS_PER_CHANGESET)
    rev_p.add_argument("--report-out", type=Path, default=None, help="Output revert report JSON path")

    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(levelname)s: %(message)s",
    )

    try:
        if args.command == "auth":
            is_sandbox = not args.live
            run_auth(
                is_sandbox=is_sandbox,
                client_id=args.client_id,
                client_secret=args.client_secret,
                scopes=args.scopes,
                redirect_mode=args.redirect_mode,
                port=args.port,
                token_file=args.token_file,
            )
            return 0

        if args.command == "seed-sandbox":
            token = load_access_token(
                is_sandbox=True,
                token_arg=args.token,
                token_file=args.token_file,
            )
            if not token:
                raise ValueError(
                    "Sandbox token required for seed-sandbox. Run `auth --sandbox` first."
                )
            statuses = ("APPROVED_FUZZY",) if args.fuzzy_only else APPROVED_STATUSES
            run_seed_sandbox(
                csv_path=args.csv,
                settlement=args.settlement,
                limit=args.limit,
                tag_key=args.tag_key,
                value_format=args.value_format,
                allowed_statuses=statuses,
                min_ai_confidence=args.min_ai_confidence,
                access_token=token,
                out_path=args.out,
            )
            return 0

        if args.command == "upload":
            is_sandbox = not args.live
            _require_write_safety(is_sandbox, args.dry_run, args.i_have_community_approval)
            token = None
            if not args.dry_run:
                token = load_access_token(
                    is_sandbox=is_sandbox,
                    token_arg=args.token,
                    token_file=args.token_file,
                )
                if not token:
                    env_name = "sandbox" if is_sandbox else "live"
                    raise ValueError(
                        f"Missing {env_name} OAuth2 token. Run `auth --{env_name}` or pass --token."
                    )
            id_map = load_id_map(args.id_map) if args.id_map is not None else None
            statuses = ("APPROVED_FUZZY",) if args.fuzzy_only else tuple(args.statuses)
            run_upload(
                csv_path=args.csv,
                is_sandbox=is_sandbox,
                dry_run=args.dry_run,
                i_have_community_approval=args.i_have_community_approval,
                access_token=token,
                settlement=args.settlement,
                settlements_file=args.settlements_file,
                id_map=id_map,
                tag_key=args.tag_key,
                value_format=args.value_format,
                allowed_statuses=statuses,
                min_score=args.min_score,
                min_ai_confidence=args.min_ai_confidence,
                limit=args.limit,
                on_conflict=args.on_conflict,
                skip_name_check=args.skip_name_check,
                max_elements=args.max_elements,
                source_tag=args.source,
                discussion_url=args.discussion_url,
                wiki_url=args.wiki_url,
                pause_seconds=args.pause_seconds,
                report_out=args.report_out,
            )
            return 0

        if args.command == "revert":
            is_sandbox = not args.live
            _require_write_safety(is_sandbox, args.dry_run, args.i_have_community_approval)
            token = None
            if not args.dry_run:
                token = load_access_token(
                    is_sandbox=is_sandbox,
                    token_arg=args.token,
                    token_file=args.token_file,
                )
                if not token:
                    env_name = "sandbox" if is_sandbox else "live"
                    raise ValueError(
                        f"Missing {env_name} OAuth2 token. Run `auth --{env_name}` or pass --token."
                    )
            run_revert(
                report_path=args.report,
                is_sandbox=is_sandbox,
                dry_run=args.dry_run,
                i_have_community_approval=args.i_have_community_approval,
                access_token=token,
                max_elements=args.max_elements,
                report_out=args.report_out,
            )
            return 0

    except (ValueError, OsmApiError, TimeoutError, RuntimeError, FileNotFoundError) as exc:
        logger.error("%s", exc)
        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())

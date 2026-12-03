#!/usr/bin/env python3
"""One command for the entire streets_name_id flow.

    python run_all.py                     # fetch -> match -> process -> report -> dashboard -> export
    python run_all.py --cities --workers 4 --use-ai
    python run_all.py --non-cities --match-only --refresh-matches
    python run_all.py --only-file batch_reports/settlement_match_retry.txt --force
    python run_all.py --refresh-all       # refresh every source and reprocess
    python run_all.py --fast              # no AI/HTML/dashboard/export/intermediates
    python run_all.py --match-only        # rebuild the settlement match map
    python run_all.py --dashboard-only    # rebuild index.html
    python run_all.py --export-only       # build consolidated CSV table in dist/
    python run_all.py --export-only --publish-release  # build and publish new GitHub Release

All per-stage work lives in :mod:`batch_process_settlements`; this script is
the single, strict entry point used by CI and recommended for local runs.
"""

from __future__ import annotations

import sys
import time
from typing import Any, Dict, Optional, Sequence

from batch_process_settlements import build_cli_parser, run_everything


def build_parser():
    parser = build_cli_parser(
        prog="run_all.py",
        description="Fetch, match and process every LAMAS settlement in one run",
    )
    parser.add_argument(
        "--fast",
        action="store_true",
        help="Preset: no AI, no HTML/dashboard and no intermediate pickles",
    )
    parser.add_argument(
        "--refresh-all",
        action="store_true",
        help="Preset: refresh all sources and force reprocessing of every settlement",
    )
    return parser


def _apply_presets(args) -> None:
    if getattr(args, "refresh_all", False):
        args.refresh = True
        args.refresh_matches = True
        args.force = True
    if getattr(args, "fast", False):
        args.use_ai = False
        args.skip_html = True
        args.skip_dashboard = True
        args.skip_export = True
        args.skip_release = True
        args.no_intermediates = True


def _exit_code(summary: Optional[Dict[str, Any]]) -> int:
    if not summary:
        return 1
    stats = summary.get("statistics")
    if not stats:
        return 0
    total = stats.get("total_settlements", 0)
    completed = (
        stats.get("successful", 0)
        + stats.get("no_data", 0)  # completed; nothing to map (NO_DATA/NO_LAMAS_STREETS)
        + stats.get("skipped_already_processed", 0)
    )
    if total and completed < total:
        print(
            f"\nOnly {completed}/{total} settlements completed; "
            "see batch_reports/ for details.",
            file=sys.stderr,
        )
        return 1
    return 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    _apply_presets(args)

    started = time.time()
    try:
        summary = run_everything(args)
    except (ValueError, RuntimeError, FileNotFoundError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    matching = summary.get("settlement_matching") or {}
    if matching:
        print(
            "\nSettlements: "
            f"{matching.get('matched', 0)}/{matching.get('requested', 0)} matched "
            f"({matching.get('matched_offline', 0)} offline, "
            f"{matching.get('matched_nominatim', 0)} Nominatim, "
            f"{matching.get('reused_from_store', 0)} cached, "
            f"{matching.get('unresolved', 0)} unresolved)"
        )
    if summary.get("statistics"):
        stats = summary["statistics"]
        print(
            f"Pipelines: {stats['successful']} successful, "
            f"{stats.get('no_data', 0)} no-data, "
            f"{stats['failed_pipeline']} failed, "
            f"{stats['skipped_already_processed']} skipped"
        )
    export_info = summary.get("export") or {}
    manifest = export_info.get("manifest") or {}
    if manifest.get("summary"):
        es = manifest["summary"]
        print(
            f"Export: {es.get('total_rows', es.get('all_export_rows', 0)):,} rows "
            f"({es.get('matched_segments', 0):,} matched OSM, "
            f"{es.get('unmatched_segments', 0):,} unmatched OSM, "
            f"{es.get('unmatched_lamas_streets', 0):,} unmatched LAMAS across "
            f"{es.get('settlements_total', 0):,} settlements)"
        )
    release_info = export_info.get("release") or {}
    if release_info.get("tag"):
        print(
            f"Release: {release_info.get('action', 'published')} "
            f"{release_info['tag']} ({release_info.get('url', '')})"
        )
    elif release_info.get("skipped"):
        print(f"Release: skipped ({release_info['skipped']})")
    print(f"✓ Full run finished in {time.time() - started:.1f}s")
    return _exit_code(summary)


if __name__ == "__main__":
    sys.exit(main())

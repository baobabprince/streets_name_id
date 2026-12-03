#!/usr/bin/env python3
"""Batch settlement processing and one-shot orchestration.

The whole project is run in a single pass:

1. **Acquire once** — LAMAS street table (cached) and the national OSM PBF
   caches (streets / boundaries / places).
2. **Match once** — every LAMAS settlement is resolved against the local OSM
   name index with geographic validation; only unresolved names go to
   Nominatim.  Results are persisted in one consolidated JSON store.
3. **Process** — street pipelines run per settlement (optionally in parallel),
   reusing the resolution from step 2. Already processed settlements are
   skipped, and state is written to disk once at the end.
4. **Report** — one batch summary (JSON + text), one settlement-match CSV and
   one dashboard refresh.

Run `python run_all.py` for the complete flow, or this module directly with
the same flags.
"""

import argparse
import concurrent.futures
import json
import os
import sys
import time
import traceback
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import pandas as pd

from data_loader import load_or_fetch_LAMAS, normalize_city
from settlement_index import (
    REPORT_PATH as MATCH_REPORT_PATH,
    SettlementMatchStore,
    SettlementResolver,
    write_match_report,
)
from settlement_matcher import SettlementMatcher
from settlement_names import canonical_key, settlement_identity_key
from pipeline import NO_DATA_STATUSES, PipelineStatus, run_pipeline

REPORTS_DIR = os.path.join(os.path.dirname(__file__), "batch_reports")
OFFICIAL_CITIES_FILE = os.path.join(
    os.path.dirname(__file__), "config", "israel_83_cities_lamas.json"
)
NO_DATA_REPORT_FILE = os.path.join(REPORTS_DIR, "no_data_settlements.txt")
os.makedirs(REPORTS_DIR, exist_ok=True)


def filter_to_official_cities(settlements: List[str]) -> List[str]:
    """Select the configured 83 cities and fail if the LAMAS data is incomplete."""
    with open(OFFICIAL_CITIES_FILE, "r", encoding="utf-8") as file:
        city_list = json.load(file)

    expected_count = city_list.get("count")
    target_cities = city_list.get("cities")
    if (
        expected_count != 83
        or not isinstance(target_cities, list)
        or len(target_cities) != expected_count
        or len(set(target_cities)) != expected_count
    ):
        raise ValueError(f"Invalid official city list in {OFFICIAL_CITIES_FILE}")

    normalized_targets = set(normalize_city(pd.Series(target_cities)).tolist())
    normalized_settlements = normalize_city(pd.Series(settlements)).tolist()
    available_targets = set(normalized_settlements)
    missing = sorted(normalized_targets - available_targets)
    if missing:
        raise ValueError(
            "LAMAS data is missing official city names: " + ", ".join(missing)
        )

    filtered = [
        settlement
        for settlement, normalized in zip(settlements, normalized_settlements)
        if normalized in normalized_targets
    ]
    if len(filtered) != expected_count:
        raise ValueError(
            f"Expected {expected_count} unique official cities in LAMAS data, "
            f"found {len(filtered)}"
        )
    return filtered


def worker_wrapper(
    settlement_name: str,
    place: str | Dict[str, Any],
    use_ai: bool = False,
    skip_html: bool = False,
    use_pbf: bool = True,
    save_intermediates: bool = True,
    lamas_df: Optional[pd.DataFrame] = None,
    force_refresh: bool = False,
    ai_backend: str = "auto",
    ai_model: Optional[str] = None,
) -> Dict[str, Any]:
    """Run one settlement pipeline and return a structured result record."""
    start_time = time.time()
    result = {
        "settlement": settlement_name,
        "status": "unknown",
        "message": "",
        "pipeline_success": False,
        "duration_seconds": 0.0,
        "error_type": None,
        "error_details": None,
    }

    try:
        print(f"  [Worker] Starting pipeline for {settlement_name}...")
        pipeline_result = run_pipeline(
            place=place,
            force_refresh=force_refresh,
            use_ai=use_ai,
            skip_html=skip_html,
            output_name=settlement_name,
            use_pbf=use_pbf,
            lamas_df=lamas_df,
            lamas_city=settlement_name,
            save_intermediates=save_intermediates,
            ai_backend=ai_backend,
            ai_model=ai_model,
        )

        result["pipeline_success"] = pipeline_result == PipelineStatus.SUCCESS
        if result["pipeline_success"]:
            result["status"] = "success"
            result["message"] = "Pipeline completed successfully"
        elif pipeline_result in NO_DATA_STATUSES:
            # Completed correctly, but there is nothing to map (no named OSM
            # streets / no street-level LAMAS records) — not a failure.
            result["pipeline_success"] = True
            result["status"] = "no_data"
            result["message"] = (
                f"Pipeline returned {pipeline_result.value}: nothing to map"
            )
        else:
            result["status"] = "failed_pipeline"
            pipeline_status = getattr(pipeline_result, "value", pipeline_result)
            result["message"] = f"Pipeline returned {pipeline_status}"
            result["error_type"] = "PipelineReturnedNonSuccess"
    except Exception as e:
        error_trace = traceback.format_exc()
        result.update({
            "status": "failed_pipeline",
            "message": f"Pipeline exception: {e}",
            "error_type": type(e).__name__,
            "error_details": error_trace,
            "pipeline_success": False,
        })
        print(f"  [Worker] ERROR in {settlement_name}: {type(e).__name__}: {e}")

    result["duration_seconds"] = time.time() - start_time
    return result


class BatchProcessor:
    """Process settlements using a pre-computed settlement resolution map."""

    def __init__(
        self,
        use_ai: bool = False,
        skip_html: bool = False,
        quiet: bool = False,
        workers: int = 1,
        use_pbf: bool = True,
        save_intermediates: bool = True,
        matches: Optional[Dict[str, Dict[str, Any]]] = None,
        unresolved: Optional[Dict[str, str]] = None,
        matching_stats: Optional[Dict[str, Any]] = None,
        lamas_df: Optional[pd.DataFrame] = None,
        force_refresh: bool = False,
        ai_backend: str = "auto",
        ai_model: Optional[str] = None,
    ):
        self.use_ai = use_ai
        self.skip_html = skip_html
        self.quiet = quiet
        self.workers = max(1, workers)
        self.use_pbf = use_pbf
        self.save_intermediates = save_intermediates
        self.matches = matches or {}
        self.unresolved = unresolved or {}
        self.matching_stats = matching_stats or {}
        self.lamas_df = lamas_df
        self.force_refresh = force_refresh
        self.ai_backend = ai_backend
        self.ai_model = ai_model
        self.matcher = SettlementMatcher()

        self.stats = {
            "total_settlements": 0,
            "matched": 0,
            "failed_nominatim": 0,
            "failed_validation": 0,
            "failed_pipeline": 0,
            "no_data": 0,
            "skipped_already_processed": 0,
            "successful": 0,
        }
        self.results: List[Dict[str, Any]] = []
        self.processed_settlements_file = os.path.join(
            REPORTS_DIR, "processed_settlements.json"
        )
        self.processed_settlements = self._load_processed_settlements()

    def _load_processed_settlements(self) -> set:
        if os.path.exists(self.processed_settlements_file):
            try:
                with open(self.processed_settlements_file, "r", encoding="utf-8") as f:
                    return set(json.load(f).get("settlements", []))
            except Exception as e:
                print(f"Warning: Failed to load processed settlements: {e}")
        return set()

    def _save_processed_settlement(self, settlement_name: str) -> None:
        """Update state in memory; :meth:`flush` writes the file once per run."""
        self.processed_settlements.add(settlement_name)

    def flush_processed_settlements(self) -> None:
        try:
            with open(self.processed_settlements_file, "w", encoding="utf-8") as f:
                json.dump(
                    {
                        "settlements": sorted(self.processed_settlements),
                        "last_updated": datetime.now().isoformat(),
                    },
                    f,
                    ensure_ascii=False,
                    indent=2,
                )
        except Exception as e:
            print(f"Warning: Failed to save processed settlements: {e}")

    def get_unique_settlements(self, lamas_df: pd.DataFrame) -> List[str]:
        """Extract unique settlement names from LAMAS data."""
        if "city" not in lamas_df.columns:
            print("Error: LAMAS data doesn't have 'city' column")
            return []
        settlements = sorted(lamas_df["city"].dropna().unique().tolist())
        print(f"\nFound {len(settlements)} unique settlements in LAMAS data")
        return settlements

    def resolve_settlement(self, settlement_name: str) -> Dict[str, Any]:
        """Resolve one name (kept for interactive use / backward compatibility)."""
        result = {
            "settlement": settlement_name,
            "status": "unknown",
            "message": "",
            "match": None,
            "timestamp": datetime.now().isoformat(),
        }
        place = self.matches.get(settlement_name)
        if place:
            result["status"] = "ready_for_pipeline"
            result["match"] = place
            result["message"] = f"Settlement store ({place.get('match_source', 'cached')})"
            return result
        if settlement_name in self.unresolved:
            result["status"] = "failed_nominatim"
            result["message"] = self.unresolved[settlement_name]
            return result

        # Only reached when the caller did not pre-resolve the whole list.
        match = self.matcher.search_settlement(settlement_name)
        if not match:
            result["status"] = "failed_nominatim"
            result["message"] = "No valid Nominatim match found"
            return result
        if not match.is_valid:
            result["status"] = "failed_validation"
            result["message"] = match.validation_message
            result["match"] = {
                "display_name": match.display_name,
                "lat": match.lat,
                "lon": match.lon,
            }
            return result
        print(f"  ✓ Valid match found for '{settlement_name}': {match.display_name}")
        result["status"] = "ready_for_pipeline"
        result["match"] = match.to_place_dict()
        return result

    def _resolution(self, settlement: str) -> Dict[str, Any]:
        result = self.resolve_settlement(settlement)
        source = (result.get("match") or {}).get("match_source", "unknown")
        result["match_source"] = source
        return result

    def _worker_kwargs(self) -> Dict[str, Any]:
        return dict(
            use_ai=self.use_ai,
            skip_html=self.skip_html,
            use_pbf=self.use_pbf,
            save_intermediates=self.save_intermediates,
            force_refresh=self.force_refresh,
            ai_backend=self.ai_backend,
            ai_model=self.ai_model,
        )

    def _update_no_data_file(
        self, settlements: List[str], path: Optional[str] = None
    ) -> Optional[str]:
        """Auto-document settlements with nothing to map (union with existing entries).

        ``build_no_results.py`` reads ``batch_reports/no_data_settlements.txt``
        to categorize settlements without a page as "no named streets" instead
        of "pending".  Existing (manual) entries are preserved.
        """
        if not settlements:
            return None
        if path is None:
            path = NO_DATA_REPORT_FILE
        existing = set()
        if os.path.exists(path):
            try:
                with open(path, "r", encoding="utf-8") as handle:
                    existing = {
                        line.strip()
                        for line in handle
                        if line.strip() and not line.startswith("##")
                    }
            except OSError:
                existing = set()
        merged = sorted(existing | set(settlements))
        try:
            with open(path, "w", encoding="utf-8") as handle:
                handle.write(
                    "## Auto-generated by batch_process_settlements: settlements whose\n"
                    "## pipeline ended with NO_DATA / NO_LAMAS_STREETS (nothing to map).\n"
                    f"## Updated: {datetime.now().isoformat()}\n"
                )
                for name in merged:
                    handle.write(f"{name}\n")
        except OSError as exc:
            print(f"Warning: failed to update the no-data report: {exc}")
            return None
        return path

    def generate_summary_report(self, output_file: Optional[str] = None):
        if output_file is None:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            output_file = os.path.join(REPORTS_DIR, f"batch_summary_{timestamp}.json")

        no_data_settlements = [
            result["settlement"]
            for result in self.results
            if result.get("status") == "no_data"
        ]
        no_data_file = self._update_no_data_file(no_data_settlements)

        summary = {
            "timestamp": datetime.now().isoformat(),
            "statistics": self.stats,
            "settlement_matching": self.matching_stats,
            "no_data_settlements": no_data_settlements,
            "no_data_report": no_data_file,
            "success_rate": (
                f"{(self.stats['successful'] / self.stats['total_settlements'] * 100):.1f}%"
                if self.stats["total_settlements"] > 0
                else "0%"
            ),
            "results": self.results,
        }
        with open(output_file, "w", encoding="utf-8") as f:
            json.dump(summary, f, ensure_ascii=False, indent=2)

        print(f"\n{'=' * 70}")
        print("BATCH PROCESSING SUMMARY")
        print(f"{'=' * 70}")
        print(f"Total settlements: {self.stats['total_settlements']}")
        print(
            f"Successful: {self.stats['successful']} "
            f"({self.stats['successful'] / self.stats['total_settlements'] * 100:.1f}%)"
            if self.stats["total_settlements"] > 0
            else "Successful: 0"
        )
        print(f"Matched in OSM: {self.stats['matched']}")
        print(f"Failed settlement matching: {self.stats['failed_nominatim']}")
        print(f"Failed validation: {self.stats['failed_validation']}")
        print(f"Failed pipeline: {self.stats['failed_pipeline']}")
        print(f"No data (nothing to map): {self.stats['no_data']}")
        if no_data_file:
            print(f"No-data report updated: {no_data_file}")
        print(f"Skipped (already processed): {self.stats['skipped_already_processed']}")
        if self.matching_stats:
            print(
                "Settlement sources: "
                f"{self.matching_stats.get('matched_offline', 0)} offline / "
                f"{self.matching_stats.get('matched_nominatim', 0)} Nominatim / "
                f"{self.matching_stats.get('reused_from_store', 0)} cached"
            )
        print(f"\nDetailed report saved to: {output_file}")

        text_report_file = output_file.replace(".json", ".txt")
        self._generate_text_report(text_report_file)
        print(f"Text report saved to: {text_report_file}")
        return summary

    def _generate_text_report(self, output_file: str) -> None:
        with open(output_file, "w", encoding="utf-8") as f:
            f.write("=" * 70 + "\n")
            f.write("BATCH SETTLEMENT PROCESSING REPORT\n")
            f.write("=" * 70 + "\n")
            f.write(f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n")
            f.write("STATISTICS\n" + "-" * 70 + "\n")
            for key, value in self.stats.items():
                f.write(f"{key}: {value}\n")
            if self.matching_stats:
                f.write("\nSETTLEMENT MATCHING\n" + "-" * 70 + "\n")
                for key, value in self.matching_stats.items():
                    f.write(f"{key}: {value}\n")

            by_status: Dict[str, List[Dict[str, Any]]] = {}
            for result in self.results:
                by_status.setdefault(result["status"], []).append(result)
            if "success" in by_status:
                f.write("\nSUCCESSFUL SETTLEMENTS\n" + "-" * 70 + "\n")
                for result in by_status["success"]:
                    f.write(f"✓ {result['settlement']}\n")
                    if result.get("match"):
                        f.write(f"  → {result['match']['display_name']}\n")
            if "no_data" in by_status:
                f.write(
                    "\nNO DATA SETTLEMENTS (completed; nothing to map)\n"
                    + "-" * 70
                    + "\n"
                )
                for result in by_status["no_data"]:
                    f.write(f"○ {result['settlement']}\n")
                    f.write(f"  → {result.get('message', '')}\n")
            for status in ("failed_nominatim", "failed_validation", "failed_pipeline"):
                if status in by_status:
                    f.write(f"\n{status.upper().replace('_', ' ')}\n" + "-" * 70 + "\n")
                    for result in by_status[status]:
                        f.write(f"✗ {result['settlement']}\n")
                        f.write(f"  → {result['message']}\n")
                        if result.get("match"):
                            f.write(f"  → Match: {result['match']['display_name']}\n")

    def _prefetch_openrouter_batch(
        self, tasks: List[tuple[str, Dict[str, Any]]]
    ) -> None:
        """Warm OpenRouter Decisions cache across all batch settlements together."""
        if (
            not self.use_ai
            or len(tasks) <= 1
            or self.lamas_df is None
            or self.ai_backend not in {"auto", "openrouter"}
            or not os.environ.get("OPENROUTER_API_KEY", "").strip()
        ):
            return

        from data_loader import city_key, load_or_fetch_osm
        from normalization import (
            build_lamas_aliases,
            find_fuzzy_candidates,
            normalize_street_name,
        )
        from openrouter_ai_resolver import HybridAIResolver
        from pipeline import _clean_id, _filter_lamas_by_city, _get_laya_resolver

        print(
            f"\nPre-fetching OpenRouter AI decisions across {len(tasks)} settlements "
            "(150 questions/request)..."
        )
        t0 = time.time()
        lamas_norm = self.lamas_df.copy()
        if "city" in lamas_norm.columns:
            lamas_norm["city"] = normalize_city(lamas_norm["city"])
        lamas_norm["city_key"] = city_key(lamas_norm["city"])
        lamas_norm["city_identity_key"] = lamas_norm["city"].map(settlement_identity_key)
        lamas_norm["normalized_name"] = lamas_norm["LAMAS_name"].apply(normalize_street_name)
        lamas_norm = lamas_norm.dropna(subset=["normalized_name"]).copy()

        city_tasks: List[tuple[str, List[str], Dict[str, List[str]]]] = []
        preferred_by_city: Dict[str, Dict[str, str]] = {}

        for settlement, resolve_result in tasks:
            place = resolve_result.get("match")
            if not place:
                continue
            target_key = canonical_key(settlement)
            target_id_key = settlement_identity_key(settlement)
            lamas_city_df = _filter_lamas_by_city(
                lamas_norm, target_key, target_identity_key=target_id_key
            ).copy()
            settlement_mask = lamas_city_df["LAMAS_name"].map(
                lambda name: bool(target_key)
                and pd.notna(name)
                and canonical_key(name) == target_key
            )
            settlement_ids = set(
                lamas_city_df.loc[settlement_mask, "LAMAS_id"].astype(str)
            )
            lamas_street_df = lamas_city_df[
                ~lamas_city_df["LAMAS_id"].astype(str).isin(settlement_ids)
            ]
            if lamas_street_df.empty:
                continue

            osm_gdf = load_or_fetch_osm(
                place, force_refresh=self.force_refresh, use_pbf=self.use_pbf
            )
            if osm_gdf is None or len(osm_gdf) == 0:
                continue
            osm_gdf = osm_gdf.copy()
            osm_gdf["city"] = settlement
            osm_gdf["normalized_name"] = osm_gdf["osm_name"].apply(normalize_street_name)
            if "osm_name_original" in osm_gdf.columns:
                osm_gdf["normalized_original"] = osm_gdf["osm_name_original"].apply(
                    normalize_street_name
                )
            if "name:he" in osm_gdf.columns:
                osm_gdf["normalized_name:he"] = osm_gdf["name:he"].apply(
                    normalize_street_name
                )
            osm_gdf = osm_gdf.dropna(subset=["normalized_name"]).copy()
            if osm_gdf.empty:
                continue

            candidates_df = find_fuzzy_candidates(osm_gdf, lamas_city_df)
            unmatched_rows = candidates_df[
                (candidates_df["status"] != "CONFIDENT")
                & (candidates_df["osm_id"].isin(osm_gdf["osm_id"]))
            ].merge(osm_gdf[["osm_id", "normalized_name"]], on="osm_id")
            unique_unmatched = unmatched_rows.dropna(
                subset=["normalized_name"]
            ).drop_duplicates(subset=["normalized_name"])
            if unique_unmatched.empty:
                continue

            ai_aliases = build_lamas_aliases(
                lamas_street_df, exclude_cryptic_synonyms=True
            )
            if not ai_aliases:
                continue
            unmatched_names = [
                str(r.normalized_name) for r in unique_unmatched.itertuples(index=False)
            ]
            preferred_ids = {
                str(r.normalized_name): _clean_id(getattr(r, "best_LAMAS_id", ""))
                for r in unique_unmatched.itertuples(index=False)
                if _clean_id(getattr(r, "best_LAMAS_id", ""))
            }
            city_tasks.append((settlement, unmatched_names, ai_aliases))
            preferred_by_city[settlement] = preferred_ids

        if not city_tasks:
            print("  No unmatched streets requiring AI prefetch.")
            return

        total_streets = sum(len(names) for _, names, _ in city_tasks)
        print(
            f"  Collected {total_streets} unmatched street names across "
            f"{len(city_tasks)} settlements in {time.time() - t0:.1f}s."
        )
        resolver = HybridAIResolver(
            model=self.ai_model,
            questions_per_request=150,
            local_factory=_get_laya_resolver,
        )
        resolver.resolve_multi_city(
            city_tasks, preferred_ids_by_city=preferred_by_city
        )
        print(
            f"  AI prefetch finished in {time.time() - t0:.1f}s: "
            f"api_calls={resolver.primary.stats['api_requests']}, "
            f"cache_hits={resolver.primary.stats['cache_hits']}, "
            f"fallback={resolver.stats['local_fallback_resolved']}, "
            f"errors={resolver.stats['errors']}"
        )

    def run_batch(
        self,
        settlements: List[str],
        limit: Optional[int] = None,
        force: bool = False,
        dry_run: bool = False,
    ):
        """Resolve once, then run pipelines (optionally in parallel)."""
        if limit:
            settlements = settlements[:limit]
        self.stats["total_settlements"] = len(settlements)

        if dry_run:
            print(f"\n{'=' * 70}")
            print("DRY RUN MODE - No actual processing will occur")
            print(f"{'=' * 70}")
            print(f"\nWould process {len(settlements)} settlements:")
            for i, settlement in enumerate(settlements, 1):
                if settlement in self.unresolved:
                    status = "UNMATCHED"
                elif settlement in self.processed_settlements and not force:
                    status = "SKIP"
                else:
                    status = "PROCESS"
                print(f"  {i:3d}. [{status}] {settlement}")
            return

        print(f"\n{'=' * 70}")
        print(f"Starting batch processing of {len(settlements)} settlements")
        print(f"Workers: {self.workers}")
        if self.use_ai:
            model_note = f", model={self.ai_model}" if self.ai_model else ""
            print(f"AI Resolution: ENABLED (backend={self.ai_backend}{model_note})")
        else:
            print("AI Resolution: DISABLED")
        print(f"{'=' * 70}")

        tasks: List[tuple[str, Dict[str, Any]]] = []
        for i, settlement in enumerate(settlements, 1):
            print(f"\n[{i}/{len(settlements)}] Processing: {settlement}")
            if not force and settlement in self.processed_settlements:
                print("  ⏭ Skipping - already processed")
                self.stats["skipped_already_processed"] += 1
                self.results.append({
                    "settlement": settlement,
                    "status": "skipped",
                    "message": "Already processed",
                })
                continue

            resolve_result = self._resolution(settlement)
            if resolve_result["status"] != "ready_for_pipeline":
                self.results.append(resolve_result)
                if resolve_result["status"] == "failed_nominatim":
                    self.stats["failed_nominatim"] += 1
                elif resolve_result["status"] == "failed_validation":
                    self.stats["failed_validation"] += 1
                continue

            self.stats["matched"] += 1
            tasks.append((settlement, resolve_result))

        try:
            self._prefetch_openrouter_batch(tasks)
        except Exception as exc:
            print(
                f"  Warning: cross-settlement OpenRouter prefetch failed ({exc}); "
                "continuing with per-settlement resolution and automatic fallback."
            )

        def execute(settlement: str, resolve_result: Dict[str, Any]) -> Dict[str, Any]:
            kwargs = self._worker_kwargs()
            if self.workers == 1:
                # Reuse the already-fetched LAMAS table in this process.
                kwargs["lamas_df"] = self.lamas_df
                return worker_wrapper(
                    settlement, resolve_result["match"], **kwargs
                )
            return worker_wrapper(settlement, resolve_result["match"], **kwargs)

        results_by_settlement: Dict[str, Dict[str, Any]] = {}
        try:
            if self.workers == 1:
                for settlement, resolve_result in tasks:
                    results_by_settlement[settlement] = execute(
                        settlement, resolve_result
                    )
            else:
                with concurrent.futures.ProcessPoolExecutor(
                    max_workers=self.workers
                ) as executor:
                    future_map = {
                        executor.submit(
                            worker_wrapper,
                            settlement,
                            resolve_result["match"],
                            **self._worker_kwargs(),
                        ): settlement
                        for settlement, resolve_result in tasks
                    }
                    print(f"\n{'=' * 70}\nWaiting for pending pipeline tasks...\n{'=' * 70}")
                    for future in concurrent.futures.as_completed(future_map):
                        settlement = future_map[future]
                        try:
                            results_by_settlement[settlement] = future.result()
                        except Exception as e:
                            results_by_settlement[settlement] = {
                                "settlement": settlement,
                                "status": "failed_pipeline",
                                "message": f"Worker exception: {e}",
                                "pipeline_success": False,
                                "duration_seconds": 0.0,
                                "error_type": type(e).__name__,
                                "error_details": traceback.format_exc(),
                            }

            for settlement, resolve_result in tasks:
                worker_result = results_by_settlement.get(settlement)
                if worker_result is None:
                    continue
                final_result = resolve_result.copy()
                final_result.update(worker_result)
                if worker_result["status"] == "success":
                    print(f"  ✓ Task completed: {settlement} (Success)")
                    self.stats["successful"] += 1
                    self._save_processed_settlement(settlement)
                elif worker_result["status"] == "no_data":
                    print(
                        f"  ✓ Task completed: {settlement} "
                        f"(No data: {worker_result['message']})"
                    )
                    self.stats["no_data"] += 1
                    # Completed correctly — documented in the no-data report,
                    # so later runs skip it (use --force to re-check).
                    self._save_processed_settlement(settlement)
                else:
                    print(
                        f"  ✗ Task completed: {settlement} "
                        f"(Failed: {worker_result['message']})"
                    )
                    self.stats["failed_pipeline"] += 1
                self.results.append(final_result)
        finally:
            # One write instead of one write per settlement.
            self.flush_processed_settlements()

        return self.generate_summary_report()


def build_cli_parser(**kwargs) -> argparse.ArgumentParser:
    kwargs.setdefault(
        "description", "Fetch, match and process every LAMAS settlement in one run"
    )
    parser = argparse.ArgumentParser(
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python run_all.py                         # everything, one command
  python run_all.py --cities --workers 4    # the 83 official cities
  python run_all.py --non-cities --match-only  # audit all other settlements
  python run_all.py --only-file batch_reports/settlement_match_retry.txt --force
  python run_all.py --dry-run --limit 10    # preview without processing
""",
        **kwargs,
    )
    parser.add_argument("--use-ai", action="store_true",
                        help="Enable AI resolution for streets below 90%% fuzzy match")
    parser.add_argument("--ai-backend", choices=["auto", "openrouter", "local"], default="auto",
                        help="AI resolver backend when --use-ai is enabled (default: auto = OpenRouter with local Laya fallback)")
    parser.add_argument("--ai-model", default=None,
                        help="Override OpenRouter Decisions model ID (default: perplexity/pplx-decider-v1.3:free)")
    parser.add_argument("--limit", type=int, metavar="N",
                        help="Limit processing to first N settlements (for testing)")
    parser.add_argument("--force", action="store_true",
                        help="Reprocess settlements even if already processed")
    parser.add_argument("--dry-run", action="store_true",
                        help="Show what would be processed without running pipelines")
    parser.add_argument("--skip-html", action="store_true",
                        help="Skip per-settlement HTML generation")
    parser.add_argument("--skip-dashboard", action="store_true",
                        help="Do not rebuild index.html at the end")
    parser.add_argument("--dashboard-only", action="store_true",
                        help="Only rebuild index.html")
    parser.add_argument("--match-only", action="store_true",
                        help="Only rebuild the consolidated settlement match map")
    parser.add_argument("--quiet", action="store_true",
                        help="Reduce console output")
    parser.add_argument("--workers", type=int, default=1,
                        help="Number of parallel workers (default: 1)")
    parser.add_argument("--cities", action="store_true",
                        help="Process only the 83 cities in config/israel_83_cities_lamas.json")
    parser.add_argument("--non-cities", action="store_true",
                        help="Process every LAMAS settlement except the 83 official cities")
    parser.add_argument("--only", metavar="NAMES",
                        help="Comma-separated settlement names to process")
    parser.add_argument("--only-file", metavar="PATH",
                        help="File with settlement names (one per line or comma-separated)")
    parser.add_argument("--no-pbf", action="store_true",
                        help="Disable local OSM PBF extraction and use live Overpass API")
    parser.add_argument("--refresh", action="store_true",
                        help="Refresh LAMAS, national OSM caches and settlement matches")
    parser.add_argument("--refresh-matches", action="store_true",
                        help="Ignore the settlement match store and re-resolve all names")
    parser.add_argument("--no-nominatim", action="store_true",
                        help="Never call Nominatim; rely on the local OSM index only")
    parser.add_argument("--no-intermediates", action="store_true",
                        help="Skip bulky intermediate pickles (CSV reports are kept)")
    parser.add_argument("--skip-export", action="store_true",
                        help="Skip consolidated CSV export in dist/")
    parser.add_argument("--export-only", action="store_true",
                        help="Only build the consolidated CSV export (and optionally publish a GitHub Release)")
    parser.add_argument("--publish-release", action="store_true",
                        help="Create a new GitHub Release with the exported CSV (enabled automatically on full pipeline runs)")
    parser.add_argument("--skip-release", action="store_true",
                        help="Do not publish a GitHub Release after a full pipeline run")
    parser.add_argument("--release-tag", default=None, metavar="TAG",
                        help="GitHub Release tag (default: <prefix>-YYYY-MM-DD-HHMMSS)")
    parser.add_argument("--release-draft", action="store_true",
                        help="Publish GitHub Release as a draft")
    parser.add_argument("--release-prerelease", action="store_true",
                        help="Mark GitHub Release as a prerelease")
    return parser


def _official_city_keys() -> set[str]:
    """Identity keys of the 83 official cities, used by --non-cities."""
    with open(OFFICIAL_CITIES_FILE, "r", encoding="utf-8") as file:
        payload = json.load(file)
    cities = payload.get("cities", [])
    return {settlement_identity_key(city) for city in cities if city}


def _requested_name_keys(args) -> set[str]:
    """Union of --only and --only-file names, using settlement identity keys."""
    parts: List[str] = []
    only = getattr(args, "only", None)
    if only:
        parts.extend(only.split(","))
    path = getattr(args, "only_file", None)
    if path:
        with open(path, "r", encoding="utf-8-sig") as handle:
            for line in handle:
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                parts.extend(line.split(","))
    return {
        settlement_identity_key(part) for part in parts if part and part.strip()
    }


def _select_settlements(lamas_df: pd.DataFrame, args) -> List[str]:
    settlements = sorted(lamas_df["city"].dropna().unique().tolist())
    cities = bool(getattr(args, "cities", False))
    non_cities = bool(getattr(args, "non_cities", False))
    if cities and non_cities:
        raise ValueError("--cities and --non-cities are mutually exclusive")
    if cities:
        settlements = filter_to_official_cities(settlements)
        print(f"Filtered to {len(settlements)} configured cities of Israel.")
    elif non_cities:
        before = len(settlements)
        official = _official_city_keys()
        settlements = [
            name for name in settlements if settlement_identity_key(name) not in official
        ]
        print(
            f"Excluded {before - len(settlements)} official cities; "
            f"{len(settlements)} other LAMAS settlements remain."
        )
    requested = _requested_name_keys(args)
    if requested:
        settlements = [
            name for name in settlements if settlement_identity_key(name) in requested
        ]
        print(f"Filtered to {len(settlements)} requested settlements.")
    limit = getattr(args, "limit", None)
    if limit:
        settlements = settlements[:limit]
    return settlements


def _prepare_osm_caches(args) -> None:
    if getattr(args, "no_pbf", False):
        return
    try:
        from osm_pbf_loader import prepare_national_caches

        caches = prepare_national_caches(force=getattr(args, "refresh", False))
        print(f"OSM national caches ready: {', '.join(sorted(caches))}")
    except Exception as exc:
        print(
            "Warning: could not build national OSM caches "
            f"({exc}); settlement matching will use existing caches/Nominatim."
        )


def _refresh_dashboard() -> None:
    try:
        # Single-street info pages first, so their pages exist (and are therefore
        # excluded from no_results.json) before the no-results report is built.
        try:
            from generate_single_street_pages import main as gen_single_main

            print("Generating single-street info pages…")
            gen_single_main()
        except Exception as exc:  # info pages are best-effort, never fatal
            print(f"Warning: single-street pages generation failed: {exc}")

        from build_no_results import main as build_no_results_main
        from generate_index import generate_index_html

        print("Refreshing no_results.json…")
        build_no_results_main()
        print("Refreshing the national dashboard (index.html)…")
        generate_index_html()
    except Exception as exc:  # dashboard refresh must never fail the batch
        print(f"Warning: dashboard refresh failed: {exc}")


def _is_subset_run(args) -> bool:
    return any(
        bool(getattr(args, attr, None))
        for attr in ("cities", "non_cities", "only", "only_file", "limit")
    )


def _should_publish_release(args) -> bool:
    if getattr(args, "skip_release", False):
        return False
    if getattr(args, "publish_release", False):
        return True
    if getattr(args, "export_only", False):
        return False
    return not _is_subset_run(args)


def _export_and_maybe_publish(
    args, summary: Optional[Dict[str, Any]] = None
) -> Optional[Dict[str, Any]]:
    """Build the consolidated CSV export in dist/ and optionally publish a new GitHub Release."""
    from export_results import export_all, publish_github_release

    should_publish = _should_publish_release(args)
    is_subset = _is_subset_run(args)
    explicit_request = bool(
        getattr(args, "export_only", False)
        or getattr(args, "publish_release", False)
        or should_publish
    )
    try:
        manifest = export_all(include_no_results=not is_subset)
    except Exception as exc:
        if explicit_request:
            raise
        print(f"Warning: CSV export failed: {exc}")
        return None

    result: Dict[str, Any] = {"manifest": manifest}
    if should_publish:
        failed_count = (summary or {}).get("statistics", {}).get("failed_pipeline", 0)
        if failed_count:
            print(
                f"Warning: skipping GitHub Release publish because {failed_count} "
                "pipeline(s) failed."
            )
            result["release"] = {"skipped": "failed_pipeline"}
            return result

        tag = getattr(args, "release_tag", None)
        if getattr(args, "cities", False):
            tag_prefix = "cities"
        elif is_subset:
            tag_prefix = "subset"
        else:
            tag_prefix = "data"

        draft = bool(getattr(args, "release_draft", False))
        prerelease = bool(getattr(args, "release_prerelease", False)) or (
            not draft
            and is_subset
            and not getattr(args, "export_only", False)
        )
        result["release"] = publish_github_release(
            manifest,
            tag=tag,
            tag_prefix=tag_prefix,
            draft=draft,
            prerelease=prerelease,
        )
    return result


def run_everything(args) -> Dict[str, Any]:
    """Single-pass orchestration: acquire -> match -> process -> report."""
    if getattr(args, "dashboard_only", False):
        _refresh_dashboard()
        return {"dashboard_only": True}

    if getattr(args, "export_only", False):
        export_result = _export_and_maybe_publish(args)
        return {"export_only": True, "export": export_result}

    # Keep workers=1 when AI is enabled so OpenRouter rate-limiting / fallback model share one process.
    if getattr(args, "use_ai", False) and getattr(args, "workers", 1) > 1:
        print("WARNING: Forcing workers=1 because AI resolution is enabled.")
        args.workers = 1

    print("Fetching LAMAS data (cached after the first run)...")
    lamas_df = load_or_fetch_LAMAS(force_refresh=getattr(args, "refresh", False))
    if lamas_df.empty:
        raise ValueError("Failed to fetch LAMAS data")
    settlements = _select_settlements(lamas_df, args)
    if not settlements:
        raise ValueError("No settlements found in LAMAS data")

    _prepare_osm_caches(args)

    print(f"Resolving {len(settlements)} settlements against OSM (offline first)...")
    store = SettlementMatchStore()
    resolver = SettlementResolver(
        store=store,
        use_pbf=not getattr(args, "no_pbf", False),
        allow_nominatim=not getattr(args, "no_nominatim", False),
    )
    resolution = resolver.resolve(
        settlements,
        refresh=getattr(args, "refresh", False) or getattr(args, "refresh_matches", False),
    )
    report_path = write_match_report(
        settlements, resolution.matches, resolution.unresolved, path=MATCH_REPORT_PATH
    )
    stats = resolution.stats
    print(
        f"Settlement matching: {stats.get('matched', 0)}/{len(settlements)} matched "
        f"({stats.get('matched_offline', 0)} offline, "
        f"{stats.get('matched_nominatim', 0)} Nominatim, "
        f"{stats.get('reused_from_store', 0)} cached, "
        f"{stats.get('unresolved', 0)} unresolved, "
        f"{stats.get('rejected_non_settlement', 0)} rejected as "
        f"suburb/neighbourhood). Report: {report_path}"
    )

    if getattr(args, "match_only", False):
        return {"settlement_matching": resolution.stats, "match_report": report_path}

    processor = BatchProcessor(
        use_ai=getattr(args, "use_ai", False),
        skip_html=getattr(args, "skip_html", False),
        quiet=getattr(args, "quiet", False),
        workers=getattr(args, "workers", 1),
        use_pbf=not getattr(args, "no_pbf", False),
        save_intermediates=not getattr(args, "no_intermediates", False),
        matches=resolution.matches,
        unresolved=resolution.unresolved,
        matching_stats=resolution.stats,
        lamas_df=lamas_df,
        force_refresh=getattr(args, "refresh", False),
        ai_backend=getattr(args, "ai_backend", "auto"),
        ai_model=getattr(args, "ai_model", None),
    )
    summary = processor.run_batch(
        settlements=settlements,
        force=getattr(args, "force", False),
        dry_run=getattr(args, "dry_run", False),
    )

    if not summary:
        summary = {
            "dry_run": True,
            "settlement_matching": resolution.stats,
        }
    if (
        not getattr(args, "dry_run", False)
        and not getattr(args, "skip_html", False)
        and not getattr(args, "skip_dashboard", False)
    ):
        _refresh_dashboard()
    if not getattr(args, "dry_run", False) and not getattr(args, "skip_export", False):
        export_result = _export_and_maybe_publish(args, summary=summary)
        if export_result:
            summary["export"] = export_result
    return summary


def main(argv=None) -> int:
    args = build_cli_parser().parse_args(argv)
    try:
        summary = run_everything(args)
    except (ValueError, RuntimeError, FileNotFoundError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    print("\n✓ Run complete!")
    return 0 if summary is not None else 1


if __name__ == "__main__":
    sys.exit(main())

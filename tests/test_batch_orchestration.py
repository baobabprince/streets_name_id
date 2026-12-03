import os
import tempfile
import unittest
from unittest.mock import patch

import pandas as pd

import batch_process_settlements as batch
import run_all
from pipeline import PipelineStatus
from settlement_index import ResolveResult


class TestBatchOrchestration(unittest.TestCase):
    def test_worker_passes_lamas_city_and_intermediate_flag(self):
        with patch.object(batch, "run_pipeline", return_value=PipelineStatus.SUCCESS) as run:
            batch.worker_wrapper(
                "תל אביב - יפו", "תל אביב - יפו, Israel",
                use_ai=False, save_intermediates=False,
            )
        self.assertEqual(run.call_args.kwargs["lamas_city"], "תל אביב - יפו")
        self.assertFalse(run.call_args.kwargs["save_intermediates"])

    def test_single_run_acquires_matches_processes_and_refreshes_dashboard(self):
        args = batch.build_cli_parser().parse_args(["--cities", "--force", "--no-pbf"])
        lamas_df = pd.DataFrame({
            "city": ["חיפה", "אילת"],
            "LAMAS_id": ["1", "2"],
            "LAMAS_name": ["רחוב", "רחוב"],
        })
        resolution = ResolveResult(
            matches={"חיפה": {"osm_id": "1", "display_name": "חיפה"}},
            unresolved={"אילת": "not found locally"},
            stats={"requested": 2, "matched": 1, "unresolved": 1,
                   "matched_offline": 1, "matched_nominatim": 0,
                   "reused_from_store": 0},
        )
        with (
            patch.object(batch, "load_or_fetch_LAMAS", return_value=lamas_df) as load,
            patch.object(batch, "_prepare_osm_caches") as prepare,
            patch.object(batch, "SettlementMatchStore") as store_cls,
            patch.object(batch, "SettlementResolver") as resolver_cls,
            patch.object(batch, "write_match_report", return_value="report.csv") as report,
            patch.object(batch, "BatchProcessor") as processor_cls,
            patch.object(batch, "_refresh_dashboard") as dashboard,
            patch.object(batch, "_export_and_maybe_publish", return_value={"manifest": {}}) as export_fn,
            patch.object(batch, "filter_to_official_cities",
                         side_effect=lambda names: names),
        ):
            resolver_cls.return_value.resolve.return_value = resolution
            processor_cls.return_value.run_batch.return_value = {
                "statistics": {"total_settlements": 2, "successful": 1,
                               "failed_pipeline": 0,
                               "skipped_already_processed": 0},
            }
            summary = batch.run_everything(args)

        load.assert_called_once()
        prepare.assert_called_once()
        store_cls.assert_called_once()
        resolver_cls.return_value.resolve.assert_called_once_with(
            ["אילת", "חיפה"], refresh=False
        )
        report.assert_called_once()
        processor_cls.return_value.run_batch.assert_called_once()
        self.assertTrue(
            processor_cls.return_value.run_batch.call_args.kwargs["force"]
        )
        dashboard.assert_called_once()
        export_fn.assert_called_once()
        self.assertEqual(summary["statistics"]["successful"], 1)

    def test_match_only_skips_pipelines_and_dashboard(self):
        args = batch.build_cli_parser().parse_args(["--match-only", "--no-pbf"])
        lamas_df = pd.DataFrame({"city": ["חיפה"]})
        resolution = ResolveResult(matches={}, unresolved={"חיפה": "x"}, stats={})
        with (
            patch.object(batch, "load_or_fetch_LAMAS", return_value=lamas_df),
            patch.object(batch, "_prepare_osm_caches"),
            patch.object(batch, "SettlementMatchStore"),
            patch.object(batch, "SettlementResolver") as resolver_cls,
            patch.object(batch, "write_match_report", return_value="report.csv"),
            patch.object(batch, "BatchProcessor") as processor_cls,
            patch.object(batch, "_refresh_dashboard") as dashboard,
            patch.object(batch, "_export_and_maybe_publish") as export_fn,
        ):
            resolver_cls.return_value.resolve.return_value = resolution
            summary = batch.run_everything(args)
        processor_cls.assert_not_called()
        dashboard.assert_not_called()
        export_fn.assert_not_called()
        self.assertIn("match_report", summary)

    def test_dashboard_only_does_not_fetch_sources(self):
        args = batch.build_cli_parser().parse_args(["--dashboard-only"])
        with (
            patch.object(batch, "load_or_fetch_LAMAS") as load,
            patch.object(batch, "_refresh_dashboard") as dashboard,
        ):
            summary = batch.run_everything(args)
        load.assert_not_called()
        dashboard.assert_called_once()
        self.assertEqual(summary, {"dashboard_only": True})

    def test_non_cities_excludes_the_83_official_cities(self):
        args = batch.build_cli_parser().parse_args(["--non-cities"])
        lamas_df = pd.DataFrame({"city": [
            "חיפה", "תל אביב - יפו", "טמרה", "טמרה )יזרעאל(",
            "טייבה", "טייבה )בעמק(", "אבו עמאר )שבט(", "אבו קרינאת )יישוב(",
        ]})
        selected = batch._select_settlements(lamas_df, args)
        self.assertEqual(selected, [
            "אבו עמאר )שבט(", "אבו קרינאת )יישוב(", "טייבה )בעמק(", "טמרה )יזרעאל(",
        ])
        self.assertNotIn("חיפה", selected)
        self.assertNotIn("טמרה", selected)
        self.assertNotIn("טייבה", selected)

    def test_only_keeps_kibbutz_gat_and_jatt_distinct(self):
        lamas_df = pd.DataFrame({"city": ["ג'ת", "גת )קיבוץ("]})
        args = batch.build_cli_parser().parse_args(["--only", "גת )קיבוץ("])
        self.assertEqual(batch._select_settlements(lamas_df, args), ["גת )קיבוץ("])

    def test_only_file_and_only_combine_by_canonical_name(self):
        lamas_df = pd.DataFrame({"city": [
            "חיפה", "אבו עמאר )שבט(", "אבו קרינאת )יישוב(", "יישוב אחר",
        ]})
        with tempfile.TemporaryDirectory() as temp_dir:
            path = os.path.join(temp_dir, "retry.txt")
            with open(path, "w", encoding="utf-8") as handle:
                handle.write(
                    "# generated retry list\n"
                    "אבו עמאר )שבט(\n"
                    "אבו קרינאת )יישוב(,חיפה\n"
                )
            args = batch.build_cli_parser().parse_args([
                "--only-file", path, "--only", "יישוב אחר",
            ])
            selected = batch._select_settlements(lamas_df, args)
        self.assertEqual(set(selected), {
            "אבו עמאר )שבט(", "אבו קרינאת )יישוב(", "חיפה", "יישוב אחר",
        })

    def test_cities_and_non_cities_are_mutually_exclusive(self):
        args = batch.build_cli_parser().parse_args(["--cities", "--non-cities"])
        with self.assertRaises(ValueError):
            batch._select_settlements(pd.DataFrame({"city": ["חיפה"]}), args)

    def test_run_all_presets_and_strict_exit_code(self):
        captured = {}

        def fake_run(args):
            captured["args"] = args
            return {
                "statistics": {"total_settlements": 2, "successful": 1,
                               "failed_pipeline": 1,
                               "skipped_already_processed": 0},
                "settlement_matching": {},
            }

        with patch.object(run_all, "run_everything", side_effect=fake_run):
            code = run_all.main(["--fast", "--refresh-all"])
        args = captured["args"]
        self.assertTrue(args.refresh)
        self.assertTrue(args.refresh_matches)
        self.assertTrue(args.force)
        self.assertTrue(args.skip_html)
        self.assertTrue(args.no_intermediates)
        self.assertFalse(args.use_ai)
        self.assertEqual(code, 1)  # one pipeline failed -> strict failure

        self.assertEqual(run_all._exit_code({"statistics": {
            "total_settlements": 2, "successful": 1,
            "failed_pipeline": 0, "skipped_already_processed": 1,
        }}), 0)

    def test_use_ai_flag_and_fast_preset(self):
        default_args = batch.build_cli_parser().parse_args([])
        self.assertFalse(default_args.use_ai)

        ai_args = batch.build_cli_parser().parse_args(["--use-ai"])
        self.assertTrue(ai_args.use_ai)

        captured = {}

        def fake_run(args):
            captured["args"] = args
            return {"statistics": {"total_settlements": 0, "successful": 0,
                                   "failed_pipeline": 0, "skipped_already_processed": 0}}

        with patch.object(run_all, "run_everything", side_effect=fake_run):
            run_all.main(["--use-ai", "--fast"])
        self.assertFalse(captured["args"].use_ai)
        self.assertTrue(captured["args"].skip_export)
        self.assertTrue(captured["args"].skip_release)

    def test_skip_export_flag_skips_export(self):
        args = batch.build_cli_parser().parse_args(["--cities", "--no-pbf", "--skip-export"])
        lamas_df = pd.DataFrame({"city": ["חיפה"]})
        resolution = ResolveResult(matches={}, unresolved={"חיפה": "x"}, stats={})
        with (
            patch.object(batch, "load_or_fetch_LAMAS", return_value=lamas_df),
            patch.object(batch, "_prepare_osm_caches"),
            patch.object(batch, "SettlementMatchStore"),
            patch.object(batch, "SettlementResolver") as resolver_cls,
            patch.object(batch, "write_match_report", return_value="report.csv"),
            patch.object(batch, "BatchProcessor") as processor_cls,
            patch.object(batch, "_refresh_dashboard"),
            patch.object(batch, "_export_and_maybe_publish") as export_fn,
            patch.object(batch, "filter_to_official_cities", side_effect=lambda names: names),
        ):
            resolver_cls.return_value.resolve.return_value = resolution
            processor_cls.return_value.run_batch.return_value = {
                "statistics": {"total_settlements": 1, "successful": 1, "failed_pipeline": 0}
            }
            batch.run_everything(args)
        export_fn.assert_not_called()

    def test_export_only_does_not_fetch_sources(self):
        args = batch.build_cli_parser().parse_args(["--export-only", "--publish-release"])
        with (
            patch.object(batch, "load_or_fetch_LAMAS") as load,
            patch.object(batch, "_export_and_maybe_publish", return_value={"manifest": {}}) as export_fn,
        ):
            summary = batch.run_everything(args)
        load.assert_not_called()
        export_fn.assert_called_once_with(args)
        self.assertEqual(summary, {"export_only": True, "export": {"manifest": {}}})

    def test_export_and_maybe_publish_guards_failures_and_marks_cities_prerelease(self):
        args = batch.build_cli_parser().parse_args(["--cities", "--publish-release"])
        fake_manifest = {"summary": {}, "files": []}

        with (
            patch("export_results.export_all", return_value=fake_manifest) as exp_mock,
            patch("export_results.publish_github_release") as pub_mock,
        ):
            res_failed = batch._export_and_maybe_publish(
                args, summary={"statistics": {"failed_pipeline": 1}}
            )
            exp_mock.assert_called_with(include_no_results=False)
            pub_mock.assert_not_called()
            self.assertEqual(res_failed["release"], {"skipped": "failed_pipeline"})

            pub_mock.return_value = {"tag": "cities-2026-12-03-075500", "action": "created", "url": "u"}
            res_ok = batch._export_and_maybe_publish(
                args, summary={"statistics": {"failed_pipeline": 0}}
            )
            pub_mock.assert_called_once()
            self.assertIsNone(pub_mock.call_args.kwargs["tag"])
            self.assertEqual(pub_mock.call_args.kwargs["tag_prefix"], "cities")
            self.assertTrue(pub_mock.call_args.kwargs["prerelease"])
            self.assertFalse(pub_mock.call_args.kwargs["draft"])
            self.assertEqual(res_ok["release"]["action"], "created")

    def test_full_run_auto_publishes_new_release_unless_skip_release(self):
        fake_manifest = {"summary": {}, "files": []}
        full_args = batch.build_cli_parser().parse_args([])
        with (
            patch("export_results.export_all", return_value=fake_manifest) as exp_mock,
            patch("export_results.publish_github_release") as pub_mock,
        ):
            pub_mock.return_value = {"tag": "data-2026-12-03-075500", "action": "created", "url": "u"}
            res = batch._export_and_maybe_publish(
                full_args, summary={"statistics": {"failed_pipeline": 0}}
            )
        exp_mock.assert_called_once_with(include_no_results=True)
        pub_mock.assert_called_once()
        self.assertIsNone(pub_mock.call_args.kwargs["tag"])
        self.assertEqual(pub_mock.call_args.kwargs["tag_prefix"], "data")
        self.assertFalse(pub_mock.call_args.kwargs["prerelease"])
        self.assertFalse(pub_mock.call_args.kwargs["draft"])
        self.assertEqual(res["release"]["action"], "created")

        skip_args = batch.build_cli_parser().parse_args(["--skip-release"])
        with (
            patch("export_results.export_all", return_value=fake_manifest) as exp_mock,
            patch("export_results.publish_github_release") as pub_mock,
        ):
            res_skip = batch._export_and_maybe_publish(
                skip_args, summary={"statistics": {"failed_pipeline": 0}}
            )
        exp_mock.assert_called_once_with(include_no_results=True)
        pub_mock.assert_not_called()
        self.assertNotIn("release", res_skip)

    def test_subset_and_export_only_release_defaults(self):
        fake_manifest = {"summary": {}, "files": []}

        subset_args = batch.build_cli_parser().parse_args(["--only", "חיפה"])
        with (
            patch("export_results.export_all", return_value=fake_manifest) as exp_mock,
            patch("export_results.publish_github_release") as pub_mock,
        ):
            res_sub = batch._export_and_maybe_publish(
                subset_args, summary={"statistics": {"failed_pipeline": 0}}
            )
        exp_mock.assert_called_once_with(include_no_results=False)
        pub_mock.assert_not_called()
        self.assertNotIn("release", res_sub)

        export_only_args = batch.build_cli_parser().parse_args(["--export-only"])
        with (
            patch("export_results.export_all", return_value=fake_manifest) as exp_mock,
            patch("export_results.publish_github_release") as pub_mock,
        ):
            res_exp = batch._export_and_maybe_publish(export_only_args)
        exp_mock.assert_called_once_with(include_no_results=True)
        pub_mock.assert_not_called()
        self.assertNotIn("release", res_exp)

        export_pub_args = batch.build_cli_parser().parse_args(["--export-only", "--publish-release"])
        with (
            patch("export_results.export_all", return_value=fake_manifest) as exp_mock,
            patch("export_results.publish_github_release") as pub_mock,
        ):
            pub_mock.return_value = {"tag": "data-2026-12-03-075500", "action": "created", "url": "u"}
            res_pub = batch._export_and_maybe_publish(export_pub_args)
        exp_mock.assert_called_once_with(include_no_results=True)
        pub_mock.assert_called_once()
        self.assertEqual(pub_mock.call_args.kwargs["tag_prefix"], "data")
        self.assertFalse(pub_mock.call_args.kwargs["prerelease"])
        self.assertEqual(res_pub["release"]["action"], "created")


if __name__ == "__main__":
    unittest.main()

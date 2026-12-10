from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
import io
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

import collect_provider_snapshots as runners
import provider_snapshot_cache as snapshots
import qld_power_outage_pipeline as pipeline

NOW = datetime.now(timezone.utc).replace(microsecond=0)


def batch(customers=5, age=1, provider="Ergon"):
    events = [{"event_id": "CURRENT", "affected_customers": customers,
               "allocations": [{"lga_name": "Gympie Regional", "affected_customers": customers}],
               "details": {}}] if customers else []
    metadata = {"status": "provider", "source_updated_utc": snapshots.iso(NOW - timedelta(minutes=age)),
                "published_customers": customers, "event_count": len(events),
                "source_url": snapshots.ERGON_TEXT if provider == "Ergon" else snapshots.ENERGEX_API,
                "collection_runner": "test"}
    cache = {}
    snapshots.remember(cache, provider, events, metadata, NOW)
    return cache


class RunnerSnapshotTests(unittest.TestCase):
    def save(self, directory, name, cache):
        path = Path(directory) / name / "provider-candidates.json"
        snapshots.write_cache(path, cache)
        return path

    def test_one_refused_runner_does_not_discard_the_other_complete_provider_batch(self):
        with tempfile.TemporaryDirectory() as directory:
            self.save(directory, "blocked", {})
            self.save(directory, "working", batch())
            events, meta = runners.select_snapshot(directory, "Ergon", NOW)
        self.assertEqual(len(events), 1)
        self.assertEqual(meta["published_customers"], 5)
        self.assertEqual(meta["fetched_utc"], snapshots.iso(NOW))

    def test_publisher_time_wins_over_a_recent_fetch_of_an_older_cdn_page(self):
        with tempfile.TemporaryDirectory() as directory:
            self.save(directory, "fresh", batch(12))
            older = batch(5, age=10)
            older["Ergon"]["fetched_utc"] = snapshots.iso(NOW + timedelta(seconds=1))
            self.save(directory, "old-cdn", older)
            events, meta = runners.select_snapshot(directory, "Ergon", NOW)
        self.assertEqual(events[0]["affected_customers"], 12)
        self.assertEqual(meta["source_updated_utc"], snapshots.iso(NOW - timedelta(minutes=1)))

    def test_incompatible_totals_for_the_same_publisher_update_are_not_arbitrarily_chosen(self):
        with tempfile.TemporaryDirectory() as directory:
            self.save(directory, "first", batch(5))
            self.save(directory, "second", batch(12))
            with self.assertRaisesRegex(ValueError, "Conflicting"):
                runners.select_snapshot(directory, "Ergon", NOW)

    def test_bad_or_partial_candidates_cannot_become_a_verified_zero(self):
        for kind in ("source", "allocations", "event_count", "collected", "publisher"):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as directory:
                cache = batch()
                if kind == "source":
                    cache["Ergon"]["metadata"]["source_url"] = snapshots.ENERGEX_API
                if kind == "allocations":
                    cache["Ergon"]["events"][0]["allocations"][0]["affected_customers"] = 2
                if kind == "event_count":
                    cache["Ergon"]["metadata"]["event_count"] = 2
                if kind == "collected":
                    cache["Ergon"]["fetched_utc"] = snapshots.iso(NOW - timedelta(minutes=31))
                if kind == "publisher":
                    cache["Ergon"]["metadata"]["source_updated_utc"] = snapshots.iso(NOW - timedelta(minutes=46))
                self.save(directory, "invalid", cache)
                with self.assertRaisesRegex(ValueError, "No valid"):
                    runners.select_snapshot(directory, "Ergon", NOW)

    def test_transfer_and_pipeline_do_not_reset_original_collection_time(self):
        with tempfile.TemporaryDirectory() as directory:
            self.save(directory, "original", batch())
            events, metadata = runners.select_snapshot(directory, "Ergon", NOW + timedelta(minutes=5))
            cache = {}
            _events, accepted = snapshots.collect_verified_snapshot(cache, "Ergon", lambda: (events, metadata),
                                                                    lambda: NOW + timedelta(minutes=5))
            self.assertEqual(accepted["fetched_utc"], snapshots.iso(NOW))
            with self.assertRaisesRegex(ValueError, "older than 30"):
                snapshots.restore(cache, "Ergon", NOW + timedelta(minutes=31), "Unavailable")

    def test_each_provider_can_come_from_a_different_runner_without_merging_event_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            self.save(directory, "windows", batch(provider="Energex"))
            self.save(directory, "macos", batch(12))
            for name, expected in (("Energex", 5), ("Ergon", 12)):
                events, metadata = runners.select_snapshot(directory, name, NOW)
                self.assertEqual(sum(row["affected_customers"] for row in events), expected)
                self.assertEqual(metadata["published_customers"], expected)

    def test_newer_empty_map_cannot_have_cleared_outages_reintroduced_from_a_cache(self):
        cached = batch()["Ergon"]
        records, meta = pipeline.attach_current_councils([], "au.qld.ergon", cached["events"], cached["metadata"])
        self.assertEqual(records, [])
        self.assertEqual(meta["status"], "provider")
        self.assertEqual(meta["verified_customer_coverage_pct"], 100.0)
        self.assertEqual(meta["obsolete_council_event_ids"], ["CURRENT"])

    def test_newer_map_keeps_new_outages_and_customer_changes(self):
        cached = batch()["Ergon"]
        records = pipeline.apply_council_events([], "au.qld.ergon", "Ergon Energy", cached["events"], snapshots.ERGON_TEXT)
        records[0].affected_customers = 12
        current, meta = pipeline.attach_current_councils(records, "au.qld.ergon", cached["events"], cached["metadata"])
        self.assertEqual(current[0].affected_customers, 12)
        self.assertIsNone(current[0].lga_allocations)
        self.assertEqual(meta["status"], "partial")
        records[0].outage_id = "NEW"
        records[0].raw = {"EVENT_ID": "NEW"}
        current, meta = pipeline.attach_current_councils(records, "au.qld.ergon", cached["events"], cached["metadata"])
        self.assertEqual([row.outage_id for row in current], ["NEW"])
        self.assertEqual(current[0].affected_customers, 12)

    def test_pipeline_uses_runner_data_without_repeating_blocked_website_calls(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ("Energex", "Ergon"):
                self.save(root / "candidates", name, batch(provider=name))
            args = pipeline.build_arg_parser().parse_args(["--output-dir", str(root / "data"),
                "--skip-essential", "--provider-snapshot-dir", str(root / "candidates")])
            with patch.object(pipeline, "fetch_energex", return_value=[]), \
                 patch.object(pipeline, "fetch_ergon", return_value=[]), \
                 patch.object(pipeline, "fetch_energex_councils", side_effect=AssertionError("must use runner")), \
                 patch.object(pipeline, "fetch_ergon_councils", side_effect=AssertionError("must use runner")), \
                 patch.object(pipeline, "assign_lgas"), redirect_stdout(io.StringIO()):
                pipeline.run_pipeline(args)
            manifest = json.loads((root / "data/run_manifest.json").read_text())
            self.assertEqual(manifest["provider_fetch_errors"], {})
            self.assertEqual(manifest["provider_council_counts"]["ergon"]["total_customers"], 5)
            self.assertEqual(manifest["council_allocation_status"]["Ergon"]["collection_runner"], "test")


class CollectionRecoveryTests(unittest.TestCase):
    def result(self, provider):
        saved = batch(provider=provider)[provider]
        return saved["events"], saved["metadata"]

    def test_recovery_retries_only_the_missing_provider_without_nested_retries(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "provider-candidates.json"
            with patch.object(runners, "fetch_energex_councils", side_effect=[RuntimeError("HTTP 403"), self.result("Energex")]) as energex, \
                 patch.object(runners, "fetch_ergon_councils", return_value=self.result("Ergon")) as ergon, \
                 patch.object(runners.time, "sleep") as sleep, redirect_stdout(io.StringIO()):
                data = runners.collect(rounds=3, output=output, retry_failed_only=True)
            self.assertEqual(energex.call_count, 2)
            self.assertEqual(ergon.call_count, 1)
            self.assertEqual(energex.call_args.kwargs, {"attempts": 1})
            self.assertEqual(ergon.call_args.kwargs, {"attempts": 1})
            sleep.assert_called_once_with(15)
            self.assertEqual(data["collection_attempts"], {"Energex": 2, "Ergon": 1})
            self.assertEqual(data["collection_errors"], {})
            self.assertEqual(json.loads(output.read_text()), data)
            self.assertTrue(data["collection_complete"])

    def test_success_is_on_disk_while_the_other_provider_is_still_waiting(self):
        saved_success = threading.Event()
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "provider-candidates.json"
            write = runners.write_checkpoint

            def checkpoint(path, data):
                write(path, data)
                if "Ergon" in data["providers"]:
                    saved_success.set()

            def slow_provider(*_args, **_kwargs):
                if not saved_success.wait(timeout=2):
                    raise RuntimeError("Successful provider was held behind the slow request")
                document = json.loads(output.read_text())
                self.assertFalse(document["collection_complete"])
                self.assertIn("Energex", document["collection_pending"])
                self.assertIn("Ergon", snapshots.read_cache(output))
                raise TimeoutError("simulated slow request")

            with patch.object(runners, "fetch_energex_councils", side_effect=slow_provider), \
                 patch.object(runners, "fetch_ergon_councils", return_value=self.result("Ergon")), \
                 patch.object(runners, "write_checkpoint", side_effect=checkpoint), redirect_stdout(io.StringIO()):
                data = runners.collect(output=output)
                events, meta = runners.select_snapshot(directory, "Ergon", NOW)
            self.assertTrue(saved_success.is_set())
            self.assertIn("simulated slow request", data["collection_errors"]["Energex"])
            self.assertEqual(meta["published_customers"], 5)
            self.assertEqual(len(events), 1)

    def test_exhausted_retries_preserve_refusal_reason_and_never_publish_a_zero(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "provider-candidates.json"
            with patch.object(runners, "fetch_energex_councils", side_effect=RuntimeError("HTTP 403")), \
                 patch.object(runners, "fetch_ergon_councils", return_value=self.result("Ergon")), \
                 patch.object(runners.time, "sleep") as sleep, redirect_stdout(io.StringIO()):
                data = runners.collect(rounds=3, output=output, retry_failed_only=True)
            self.assertEqual([call.args[0] for call in sleep.call_args_list], [15, 30])
            self.assertEqual(data["collection_attempts"]["Energex"], 3)
            self.assertNotIn("Energex", data["providers"])
            with self.assertRaisesRegex(ValueError, "HTTP 403"):
                runners.select_snapshot(directory, "Energex", NOW)

    def test_incomplete_checkpoint_retains_verified_provider_and_reports_interruption(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "provider-candidates.json"
            runners.write_checkpoint(output, {"schema_version": 1, "providers": batch(),
                "collection_pending": ["Energex"], "collection_complete": False})
            with redirect_stdout(io.StringIO()):
                events, _meta = runners.select_snapshot(directory, "Ergon", NOW)
            self.assertEqual(len(events), 1)
            with self.assertRaisesRegex(ValueError, "interrupted"):
                runners.select_snapshot(directory, "Energex", NOW)
            with redirect_stdout(io.StringIO()) as report:
                runners.report_collection(output)
            self.assertIn("Collection interrupted", report.getvalue())
            self.assertIn("Verified: 5 customers", report.getvalue())

    def test_consistency_probes_keep_an_earlier_verified_batch_after_later_failures(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "provider-candidates.json"
            with patch.object(runners, "fetch_energex_councils", side_effect=[self.result("Energex"), RuntimeError("HTTP 403"), RuntimeError("HTTP 403")]) as energex, \
                 patch.object(runners, "fetch_ergon_councils", return_value=self.result("Ergon")), \
                 patch.object(runners.time, "sleep"), redirect_stdout(io.StringIO()):
                data = runners.collect(rounds=3, output=output)
                _events, metadata = runners.select_snapshot(directory, "Energex", NOW)
            self.assertEqual(energex.call_count, 3)
            self.assertEqual(metadata["collection_attempts"], 1)
            self.assertEqual(data["providers"]["Energex"]["metadata"]["source_updated_utc"],
                             self.result("Energex")[1]["source_updated_utc"])
            self.assertIn("HTTP 403", data["collection_errors"]["Energex"])


if __name__ == "__main__":
    unittest.main()

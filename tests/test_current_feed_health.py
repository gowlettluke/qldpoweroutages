from contextlib import chdir, redirect_stdout
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import io
import json
import runpy
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import qld_power_outage_pipeline as pipeline
import write_provider_council_counts as writer
import write_provider_health as health
from provider_current_health import current_errors
from provider_map_feeds import MAP_URLS
from provider_snapshot_cache import iso
from write_provider_council_counts import ENERGEX_API, ERGON_TEXT

NOW = datetime.now(timezone.utc).replace(microsecond=0)


def council(provider, entries, age=5):
    events = [{"event_id": event, "affected_customers": number,
               "allocations": [{"lga_name": "Gold Coast City", "affected_customers": number}],
               "details": {"cause": "Older council description"}} for event, number in entries]
    return events, {"status": "provider", "source_url": ENERGEX_API if provider == "Energex" else ERGON_TEXT,
        "source_updated_utc": iso(NOW - timedelta(minutes=age)), "published_customers": sum(n for _, n in entries),
        "event_count": len(entries)}


def mapped(provider, entries):
    events, meta = council(provider, entries)
    records = pipeline.apply_council_events([], "au.qld." + provider.lower(), provider, events, MAP_URLS[provider])
    return [pipeline.replace(row, source_url=MAP_URLS[provider],
        geometry={"type": "Point", "coordinates": [153.2, -27.9]}, centroid_lon=153.2, centroid_lat=-27.9,
        raw={"EVENT_ID": row.outage_id, "CUSTOMERS_AFFECTED": str(row.affected_customers)},
        reason="Current map description", provider_data_as_of_utc=iso(NOW),
        lga_allocations=None, lga_assignment_source="geometry") for row in records]


class CurrentOutageAvailabilityTests(unittest.TestCase):
    def run_poll(self, directory, entries, council_result=None, map_error=False):
        rows = mapped("Energex", entries)

        def fetch(provider, records):
            def read(*args, map_metadata=None, **kwargs):
                if map_error and provider == "Energex":
                    raise RuntimeError("Both official map sources refused access")
                map_metadata.update(status="ok", source_url=MAP_URLS[provider], source_updated_utc=iso(NOW),
                                    fetched_utc=iso(NOW), feature_count=len(records))
                return deepcopy(records)
            return read

        args = pipeline.build_arg_parser().parse_args(["--output-dir", directory, "--skip-essential"])
        result = council_result if council_result is not None else RuntimeError("HTTP 403")
        with patch.object(pipeline, "utc_now", return_value=NOW), \
             patch.object(pipeline, "fetch_energex", side_effect=fetch("Energex", rows)), \
             patch.object(pipeline, "fetch_ergon", side_effect=fetch("Ergon", [])), \
             patch.object(pipeline, "fetch_energex_councils", side_effect=result if isinstance(result, Exception) else None,
                          return_value=result if not isinstance(result, Exception) else None), \
             patch.object(pipeline, "fetch_ergon_councils", return_value=council("Ergon", [])), \
             patch.object(pipeline, "assign_lgas"), redirect_stdout(io.StringIO()):
            pipeline.run_pipeline(args)
        root = Path(directory)
        manifest = json.loads((root / "run_manifest.json").read_text())
        features = json.loads((root / "current_outages.geojson").read_text())["features"]
        return manifest, features

    def test_captured_dec4_moving_council_page_keeps_new_outage_and_unchanged_allocations(self):
        # The reported failure: text view still has the cleared 5-customer event;
        # the current map has a new 9-customer event and the unchanged 32 event.
        current = [("INCD-1004269-g", 32), ("INCD-1004295-g", 9)]
        older = council("Energex", [("INCD-1004237-g", 5), ("INCD-1004269-g", 32)])
        with tempfile.TemporaryDirectory() as directory:
            manifest, features = self.run_poll(directory, current, older)
        self.assertEqual({row["properties"]["outage_id"] for row in features}, {event for event, _ in current})
        self.assertEqual(manifest["provider_current_status"]["Energex"]["total_customers"], 41)
        self.assertEqual(manifest["provider_fetch_errors"], {})
        self.assertIn("Energex", manifest["provider_fetch_warnings"])
        counts = manifest["provider_council_counts"]["energex"]
        self.assertEqual(counts["status"], "partial")
        self.assertEqual(counts["scope"], "matched_current_events")
        self.assertEqual(counts["total_customers"], 32)
        self.assertEqual(counts["unallocated_customers"], 9)
        self.assertTrue(all(row["properties"]["reason"] == "Current map description" for row in features))
        self.assertTrue(all(row["properties"]["provider_data_as_of_utc"] == iso(NOW) for row in features))
        matched = next(row["properties"] for row in features if row["properties"]["outage_id"] == "INCD-1004269-g")
        self.assertEqual(matched["council_data_as_of_utc"], older[1]["source_updated_utc"])
        self.assertEqual(current_errors(manifest, NOW, features), {})

    def test_all_council_requests_blocked_still_publish_verified_current_outages_with_warning(self):
        with tempfile.TemporaryDirectory() as directory:
            manifest, features = self.run_poll(directory, [("CURRENT", 41)])
        self.assertEqual(manifest["provider_current_status"]["Energex"]["total_customers"], 41)
        self.assertEqual(manifest["provider_council_counts"]["energex"]["status"], "error")
        self.assertEqual(features[0]["properties"]["lga_assignment_source"], "geometry_fallback")
        self.assertEqual(current_errors(manifest, NOW, features), {})

    def test_full_workflow_stages_accept_partial_councils_and_preserve_the_warning(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            data = root / "data"
            older = council("Energex", [("UNCHANGED", 32), ("CLEARED", 5)])
            manifest, features = self.run_poll(str(data), [("UNCHANGED", 32)], older)
            self.assertEqual(manifest["provider_council_counts"]["energex"]["status"], "partial")
            self.assertEqual(manifest["provider_council_counts"]["energex"]["unallocated_customers"], 0)
            with patch("sys.argv", ["write_provider_council_counts.py", "--manifest", str(data / "run_manifest.json")]), \
                 patch.object(writer, "collect_counts", side_effect=AssertionError("must keep the pipeline snapshot")), \
                 redirect_stdout(io.StringIO()):
                writer.main()
            with patch.object(health, "DATA_DIR", data), patch.object(health, "MANIFEST_PATH", data / "run_manifest.json"), \
                 patch.object(health, "HEALTH_PATH", data / "provider_health_48h.csv"), redirect_stdout(io.StringIO()):
                health.main()
            rows = pipeline.read_csv_rows(data / "provider_health_48h.csv")
            self.assertEqual(next(row["status"] for row in rows if row["provider_name"] == "Energex"), "WARNING")
            self.assertEqual(json.loads((data / "run_manifest.json").read_text()), manifest)
            with chdir(root), redirect_stdout(io.StringIO()):
                runpy.run_path(str(Path(pipeline.__file__).with_name("fail_if_provider_failed.py")))

    def test_blocked_primary_and_fallback_cannot_be_reported_as_zero_or_success(self):
        with tempfile.TemporaryDirectory() as directory:
            manifest, features = self.run_poll(directory, [], map_error=True)
        self.assertEqual(manifest["provider_current_status"]["Energex"]["status"], "error")
        self.assertIn("Energex", current_errors(manifest, NOW, features))

    def test_validated_text_feed_can_supply_counts_when_the_map_is_unavailable(self):
        with tempfile.TemporaryDirectory() as directory:
            manifest, features = self.run_poll(directory, [], council("Energex", [("TEXT", 12)]), map_error=True)
        self.assertEqual(manifest["provider_current_status"]["Energex"]["basis"], "council")
        self.assertEqual(manifest["provider_current_status"]["Energex"]["total_customers"], 12)
        self.assertEqual(manifest["provider_fetch_errors"], {})
        self.assertIn("map locations unavailable", manifest["provider_fetch_warnings"]["Energex"])
        self.assertIsNone(features[0]["geometry"])
        self.assertEqual(current_errors(manifest, NOW, features), {})

    def test_real_zero_from_a_fresh_complete_extract_is_valid(self):
        with tempfile.TemporaryDirectory() as directory:
            manifest, features = self.run_poll(directory, [], council("Energex", []))
        self.assertEqual(manifest["provider_current_status"]["Energex"]["event_count"], 0)
        self.assertEqual(current_errors(manifest, NOW, features), {})

    def test_health_guard_rejects_old_sources_partial_files_and_invented_success_metadata(self):
        with tempfile.TemporaryDirectory() as directory:
            manifest, features = self.run_poll(directory, [("CURRENT", 41)])
        for field, value in [("source_updated_utc", iso(NOW - timedelta(minutes=46))),
                             ("fetched_utc", iso(NOW - timedelta(minutes=31))),
                             ("source_url", "https://example.com/unverified"),
                             ("event_count", 0), ("total_customers", 0)]:
            with self.subTest(field=field):
                changed = deepcopy(manifest)
                changed["provider_current_status"]["Energex"][field] = value
                self.assertIn("Energex", current_errors(changed, NOW, features))
        self.assertIn("Energex", current_errors(manifest, NOW, []))
        self.assertIn("Energex", current_errors(manifest, NOW, features + features))


if __name__ == "__main__":
    unittest.main()

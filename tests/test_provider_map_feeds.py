from copy import deepcopy
from datetime import datetime, timezone
import json
import unittest
from unittest.mock import patch

import qld_power_outage_pipeline as pipeline
from provider_map_feeds import MAP_URLS, ARCGIS_URLS, load_map_feed, arcgis_extract
from urllib.parse import parse_qs, urlsplit

NOW = datetime(2026, 12, 3, 1, 15, tzinfo=timezone.utc)
STAMP = "2026-12-03T01:15:00Z"


def extract(provider="Energex", empty=False):
    return {"type": "FeatureCollection", "company": provider, "state": "Current",
            "extracted": str(NOW.timestamp()), "features": [] if empty else [{
                "type": "Feature", "properties": {
                    "EVENT_ID": "EVENT-1", "TYPE": "UNPLANNED", "CUSTOMERS_AFFECTED": "7",
                    "START": "11:00AM 03 Dec 2026", "EST_FIX_TIME": "6:00PM 04 Dec 2026",
                    "SUBURBS": "EXAMPLE", "STREETS": "EXAMPLE RD", "STATUS": "Awaiting",
                }, "geometry": {"type": "GeometryCollection", "geometries": [
                    {"type": "Point", "coordinates": [152.5, -27.5]},
                    {"type": "Polygon", "coordinates": [[[152, -27], [153, -27], [153, -28], [152, -27]]]},
                ]},
            }]}


class CurrentMapTests(unittest.TestCase):
    def load(self, payload, provider="Energex"):
        def fetch(url):
            if url != MAP_URLS[provider]:
                raise RuntimeError("ArcGIS unavailable in static extract fixture")
            return json.dumps(payload)
        return load_map_feed(provider, fetch=fetch, now=NOW)

    def test_both_official_sources_have_current_valid_empty_and_nonempty_extracts(self):
        for provider in MAP_URLS:
            for empty in (True, False):
                payload = extract(provider, empty)
                feed, updated = self.load(payload, provider)
                self.assertEqual({k: v for k, v in feed.items() if not k.startswith("_")}, payload)
                self.assertEqual(feed["_source_url"], MAP_URLS[provider])
                self.assertIn("ArcGIS unavailable", feed["_fallback_error"])
                self.assertEqual(updated, STAMP)

    def test_empty_extract_still_requires_fresh_publisher_time(self):
        for value in (str(NOW.timestamp() - 2701), str(NOW.timestamp() + 301), None, True, "unknown"):
            payload = extract(empty=True)
            payload["extracted"] = value
            with self.subTest(value=value), self.assertRaises((ValueError, TypeError)):
                self.load(payload)

    def test_blocked_wrong_provider_planned_and_malformed_feeds_cannot_be_zero(self):
        for field, value in (("company", "Ergon"), ("state", "Planned"),
                             ("type", "Unavailable"), ("features", None)):
            payload = extract()
            payload[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.load(payload)
        with self.assertRaises(ValueError):
            load_map_feed("Energex", fetch=lambda _: "<html>Access denied</html>", now=NOW)

    def test_partial_or_duplicate_features_fail_instead_of_dropping_outages(self):
        for key, value in (("EVENT_ID", ""), ("TYPE", "PLANNED"),
                           ("CUSTOMERS_AFFECTED", "Unknown"), ("CUSTOMERS_AFFECTED", -1)):
            payload = extract()
            payload["features"][0]["properties"][key] = value
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                self.load(payload)
        payload = extract()
        payload["features"].append(deepcopy(payload["features"][0]))
        with self.assertRaisesRegex(ValueError, "duplicate"):
            self.load(payload)

    def test_invalid_geometry_is_not_published_as_a_success(self):
        for geometry in (None, {"type": "Point", "coordinates": []},
                         {"type": "Point", "coordinates": [152, 300]},
                         {"type": "Polygon", "coordinates": [[[152, -27], [153, -28]]]},
                         {"type": "GeometryCollection", "geometries": []}):
            payload = extract()
            payload["features"][0]["geometry"] = geometry
            with self.subTest(geometry=geometry), self.assertRaises(ValueError):
                self.load(payload)

    def test_adapters_preserve_polygon_counts_stable_ids_and_brisbane_start_times(self):
        for provider in MAP_URLS:
            metadata = {}
            with patch.object(pipeline, "load_map_feed", return_value=(extract(provider), STAMP)):
                rows = pipeline.fetch_current_map(provider, False, metadata)
            row = rows[0]
            self.assertEqual(row.outage_key, f"au.qld.{provider.lower()}|unplanned|EVENT-1")
            self.assertEqual(row.geometry["type"], "Polygon")
            self.assertEqual(row.affected_customers, 7)
            self.assertEqual(row.start_utc, "2026-12-03T01:00:00Z")
            self.assertEqual(row.etr_utc, "2026-12-04T08:00:00Z")
            self.assertEqual(row.source_url, MAP_URLS[provider])
            self.assertEqual(metadata["source_updated_utc"], STAMP)
            self.assertEqual(metadata["feature_count"], 1)

    def test_invalid_current_extract_does_not_silently_use_unverified_arcgis_data(self):
        with patch.object(pipeline, "load_map_feed", side_effect=ValueError("stale")), \
                patch.object(pipeline, "fetch_energex_arcgis") as legacy:
            with self.assertRaisesRegex(ValueError, "stale"):
                pipeline.fetch_energex(20, False, "test")
        legacy.assert_not_called()

    def arcgis_fetch(self, empty=False, stale=False, missing=False, moving=False, provider="Energex"):
        metadata_reads = 0
        def fetch(url):
            nonlocal metadata_reads
            if url.startswith(MAP_URLS[provider]):
                self.fail("Static map must not be requested when ArcGIS is healthy")
            query = parse_qs(urlsplit(url).query)
            if not urlsplit(url).path.endswith('/query'):
                metadata_reads += 1
                epoch = NOW.timestamp() - (2701 if stale else 0) + (metadata_reads - 1 if moving else 0)
                return json.dumps({"editingInfo": {"dataLastEditDate": epoch * 1000}})
            if 'returnIdsOnly' in query:
                return json.dumps({"objectIds": [] if empty else [1], "objectIdFieldName": "OBJECTID"})
            features = [] if empty or missing else deepcopy(extract(provider)["features"])
            for feature in features:
                feature["properties"]["OBJECTID"] = 1
            return json.dumps({"type": "FeatureCollection", "features": features})
        return fetch

    def test_healthy_arcgis_is_primary_and_never_requests_static_map(self):
        for provider in MAP_URLS:
            for empty in (False, True):
                with self.subTest(provider=provider, empty=empty):
                    calls = []
                    official = self.arcgis_fetch(empty=empty, provider=provider)
                    def fetch(url):
                        calls.append(url)
                        return official(url)
                    payload, updated = load_map_feed(provider, fetch, NOW)
                    self.assertEqual(updated, STAMP)
                    self.assertEqual(payload["_source_url"], ARCGIS_URLS[provider])
                    self.assertNotIn("_fallback_error", payload)
                    self.assertEqual(len(payload["features"]), 0 if empty else 1)
                    self.assertTrue(all(url.startswith(ARCGIS_URLS[provider]) for url in calls))

    def test_invalid_arcgis_uses_verified_static_fallback(self):
        for provider in MAP_URLS:
            for options in ({"stale": True}, {"missing": True}, {"moving": True}):
                with self.subTest(provider=provider, options=options):
                    official = self.arcgis_fetch(provider=provider, **options)
                    calls = []
                    def fetch(url):
                        calls.append(url)
                        return json.dumps(extract(provider)) if url == MAP_URLS[provider] else official(url)
                    payload, updated = load_map_feed(provider, fetch, NOW)
                    self.assertEqual(updated, STAMP)
                    self.assertEqual(payload["_source_url"], MAP_URLS[provider])
                    self.assertIn("_fallback_error", payload)
                    self.assertTrue(calls[0].startswith(ARCGIS_URLS[provider]))
                    self.assertEqual(calls[-1], MAP_URLS[provider])

    def test_both_sources_unavailable_preserves_both_errors(self):
        def fetch(url):
            raise RuntimeError("Static HTTP 403" if url == MAP_URLS["Energex"] else "ArcGIS timeout")
        with self.assertRaisesRegex(ValueError, "ArcGIS timeout.*Static HTTP 403"):
            load_map_feed("Energex", fetch, NOW)

    def test_official_layer_validates_empty_feeds_and_rejects_stale_partial_or_moving_data(self):
        payload, updated = arcgis_extract("Energex", self.arcgis_fetch(empty=True), NOW)
        self.assertEqual(payload["features"], [])
        self.assertEqual(updated, STAMP)
        for options in ({"stale": True}, {"missing": True}, {"moving": True}):
            with self.subTest(options=options), self.assertRaises(ValueError):
                arcgis_extract("Energex", self.arcgis_fetch(**options), NOW)


if __name__ == "__main__":
    unittest.main()

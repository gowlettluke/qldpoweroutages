from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
from zipfile import ZipFile

import provider_snapshot_cache as snapshots
import wait_provider_snapshots as delivery
from collect_provider_snapshots import select_snapshot

NOW = datetime.now(timezone.utc).replace(microsecond=0)
WINDOWS = {"id": 1, "name": "provider-snapshot-windows-latest", "expired": False}
MACOS = {"id": 2, "name": "provider-snapshot-macos-latest", "expired": False}


def document(providers=("Energex", "Ergon"), age=1):
    cache = {}
    for name in providers:
        events = [{"event_id": "TEST", "affected_customers": 5,
                   "allocations": [{"lga_name": "Gympie Regional", "affected_customers": 5}], "details": {}}]
        metadata = {"status": "provider", "source_updated_utc": snapshots.iso(NOW - timedelta(minutes=age)),
                    "published_customers": 5, "event_count": 1,
                    "source_url": snapshots.ENERGEX_API if name == "Energex" else snapshots.ERGON_TEXT}
        snapshots.remember(cache, name, events, metadata, NOW)
    return {"schema_version": 1, "providers": cache}


def archive(data, filename="provider-candidates.json"):
    buffer = io.BytesIO()
    with ZipFile(buffer, "w") as zipped:
        zipped.writestr(filename, json.dumps(data))
    return buffer.getvalue()


class Clock:
    elapsed = 0

    def now(self):
        return self.elapsed

    def sleep(self, seconds):
        self.elapsed += seconds


class ArtifactWaitTests(unittest.TestCase):
    def wait(self, client, directory, clock):
        with redirect_stdout(io.StringIO()):
            delivery.wait_for_snapshots(client, directory, clock=clock.now, sleep=clock.sleep, now=lambda: NOW)

    def test_one_successful_runner_releases_publisher_without_waiting_for_queued_runner(self):
        client, clock = Mock(), Clock()
        client.list.return_value = [WINDOWS]
        client.download.return_value = archive(document())
        with tempfile.TemporaryDirectory() as directory:
            self.wait(client, directory, clock)
            for name in ("Energex", "Ergon"):
                with redirect_stdout(io.StringIO()):
                    events, metadata = select_snapshot(directory, name, NOW)
                self.assertEqual(events[0]["affected_customers"], 5)
                self.assertEqual(metadata["fetched_utc"], snapshots.iso(NOW))
        self.assertEqual(clock.elapsed, 10)
        client.download.assert_called_once()

    def test_a_second_runner_can_supply_the_other_provider_within_the_wait(self):
        client, clock = Mock(), Clock()
        client.list.side_effect = lambda **_kwargs: [WINDOWS, MACOS] if clock.elapsed >= 15 else [WINDOWS]
        client.download.side_effect = lambda item, **_kwargs: archive(document(("Energex",) if item == WINDOWS else ("Ergon",)))
        with tempfile.TemporaryDirectory() as directory:
            self.wait(client, directory, clock)
            with redirect_stdout(io.StringIO()):
                self.assertEqual(select_snapshot(directory, "Ergon", NOW)[1]["published_customers"], 5)
        self.assertEqual(clock.elapsed, 15)

    def test_listing_failure_and_absent_artifacts_end_at_deadline_without_inventing_data(self):
        for failure in (False, True):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as directory:
                client, clock = Mock(), Clock()
                if failure:
                    client.list.side_effect = RuntimeError("HTTP 503")
                else:
                    client.list.return_value = []
                self.wait(client, directory, clock)
                self.assertEqual(clock.elapsed, 90)
                self.assertEqual(list(Path(directory).rglob("*.json")), [])

    def test_broken_first_archive_does_not_block_the_other_runner(self):
        client, clock = Mock(), Clock()
        client.list.return_value = [WINDOWS, MACOS]
        client.download.side_effect = lambda item, **_kwargs: b"broken zip" if item == WINDOWS else archive(document())
        with tempfile.TemporaryDirectory() as directory:
            self.wait(client, directory, clock)
            with redirect_stdout(io.StringIO()):
                self.assertEqual(select_snapshot(directory, "Ergon", NOW)[1]["published_customers"], 5)
        self.assertEqual(clock.elapsed, 10)

    def test_expired_provider_timestamps_are_not_refreshed_by_artifact_delivery(self):
        data = document()
        data["providers"]["Energex"]["fetched_utc"] = snapshots.iso(NOW - timedelta(minutes=31))
        client, clock = Mock(), Clock()
        client.list.return_value = [WINDOWS, MACOS]
        client.download.return_value = archive(data)
        with tempfile.TemporaryDirectory() as directory:
            self.wait(client, directory, clock)
            with self.assertRaisesRegex(ValueError, "older than 30"):
                select_snapshot(directory, "Energex", NOW)

    def test_unrelated_or_expired_artifacts_are_not_downloaded(self):
        client, clock = Mock(), Clock()
        client.list.return_value = [{**WINDOWS, "expired": True}, {"id": 3, "name": "outage-snapshot"}]
        with tempfile.TemporaryDirectory() as directory:
            self.wait(client, directory, clock)
        client.download.assert_not_called()

    def test_archive_paths_cannot_write_outside_the_candidate_directory(self):
        with self.assertRaisesRegex(ValueError, "single bounded"):
            delivery.read_snapshot(archive(document(), filename="../provider-candidates.json"))

    def test_github_token_is_not_forwarded_to_signed_artifact_storage(self):
        with patch.object(delivery.requests, "Session") as session, patch.object(delivery.requests, "get") as storage:
            session.return_value.get.return_value = Mock(status_code=302, headers={"Location": "https://storage.example/signed-artifact"})
            storage.return_value = Mock(status_code=200, content=b"zip bytes")
            client = delivery.GitHubArtifacts("owner/repo", 123, "test-token")
            self.assertEqual(client.download(WINDOWS, 5), b"zip bytes")
            self.assertFalse(session.return_value.get.call_args.kwargs["allow_redirects"])
            self.assertEqual(storage.call_args.kwargs, {"timeout": 5})


if __name__ == "__main__":
    unittest.main()

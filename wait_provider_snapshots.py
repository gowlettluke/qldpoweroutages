"""Use available same-run council artifacts without waiting for queued runners.

Council enrichment gets a bounded wait. Publishing then uses the normal direct
fetch/recent verified backup paths if an independent collector is still absent.
"""
import argparse
from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import re
import time
from urllib.parse import urlsplit
from zipfile import ZipFile

import requests

from collect_provider_snapshots import select_snapshot, write_checkpoint

ARTIFACT_NAMES = {"provider-snapshot-windows-latest", "provider-snapshot-macos-latest"}
MAX_SNAPSHOT_BYTES = 50 * 1024 * 1024


class GitHubArtifacts:
    def __init__(self, repository, run_id, token):
        if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repository) or not str(run_id).isdigit():
            raise ValueError("Invalid GitHub repository or workflow run")
        self.base = f"https://api.github.com/repos/{repository}/actions"
        self.run_id = str(run_id)
        self.session = requests.Session()
        self.session.headers.update({"Accept": "application/vnd.github+json",
                                     "Authorization": f"Bearer {token}",
                                     "X-GitHub-Api-Version": "2022-11-28"})

    def list(self, timeout):
        response = self.session.get(f"{self.base}/runs/{self.run_id}/artifacts?per_page=100",
                                    timeout=timeout, allow_redirects=False)
        if response.status_code != 200:
            raise ValueError(f"GitHub artifact listing returned HTTP {response.status_code}")
        data = response.json()
        if not isinstance(data, dict) or not isinstance(data.get("artifacts"), list):
            raise ValueError("Invalid GitHub artifact listing")
        return data["artifacts"]

    def download(self, artifact, timeout):
        artifact_id = artifact["id"]
        if isinstance(artifact_id, bool) or not isinstance(artifact_id, int) or artifact_id <= 0:
            raise ValueError("Invalid GitHub artifact ID")
        response = self.session.get(f"{self.base}/artifacts/{artifact_id}/zip",
                                    timeout=timeout, allow_redirects=False)
        if response.status_code == 302:
            location = response.headers.get("Location", "")
            if urlsplit(location).scheme != "https":
                raise ValueError("GitHub artifact download requires HTTPS")
            # Signed storage URLs must never receive the repository token.
            response = requests.get(location, timeout=timeout)
        if response.status_code != 200:
            raise ValueError(f"GitHub artifact download returned HTTP {response.status_code}")
        return response.content


def read_snapshot(archive):
    with ZipFile(io.BytesIO(archive)) as zipped:
        files = [entry for entry in zipped.infolist() if entry.filename == "provider-candidates.json"]
        if len(files) != 1 or files[0].file_size > MAX_SNAPSHOT_BYTES:
            raise ValueError("Artifact has no single bounded provider snapshot")
        data = json.loads(zipped.read(files[0]))
    if not isinstance(data, dict) or data.get("schema_version") != 1 or not isinstance(data.get("providers"), dict):
        raise ValueError("Artifact is not a provider snapshot")
    return data


def wait_for_snapshots(client, directory, wait_seconds=90, interval=5,
                       clock=time.monotonic, sleep=time.sleep, now=lambda: datetime.now(timezone.utc)):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    deadline, downloaded, received_names, ready_at = clock() + wait_seconds, set(), set(), None
    while clock() < deadline:
        try:
            artifacts = client.list(timeout=min(10, max(.1, deadline - clock())))
        except Exception as error:
            artifacts = []
            print(f"Council artifact listing delayed: {type(error).__name__}: {error}", flush=True)
        for artifact in artifacts:
            name = artifact.get("name")
            if name not in ARTIFACT_NAMES or artifact.get("expired") or artifact.get("id") in downloaded:
                continue
            if clock() >= deadline:
                break
            try:
                data = read_snapshot(client.download(artifact, timeout=min(10, max(.1, deadline - clock()))))
                write_checkpoint(directory / f"{name}-{artifact['id']}" / "provider-candidates.json", data)
                downloaded.add(artifact["id"])
                received_names.add(name)
                print(f"Received council snapshot from {name}", flush=True)
            except Exception as error:
                # A bad archive must not hold up the other runner's success.
                print(f"Council artifact delivery delayed: {type(error).__name__}: {error}", flush=True)
        available = []
        for provider in ("Energex", "Ergon"):
            try:
                select_snapshot(directory, provider, now())
                available.append(provider)
            except ValueError:
                pass
        if received_names == ARTIFACT_NAMES:
            break
        if len(available) == 2:
            ready_at = clock() if ready_at is None else ready_at
            # Briefly allow another available runner to supply a newer update,
            # without holding the publisher behind an indefinitely queued job.
            if clock() - ready_at >= 10:
                break
        else:
            ready_at = None
        sleep(min(interval, max(0, deadline - clock())))
    print(f"Council artifact wait finished with {len(downloaded)} runner artifact(s); "
          "normal source validation and recent-backup rules still apply.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, default=Path("provider-candidates"))
    parser.add_argument("--wait-seconds", type=int, default=90)
    args = parser.parse_args()
    if not 0 <= args.wait_seconds <= 90:
        raise ValueError("Council artifact waits must be at most 90 seconds")
    client = GitHubArtifacts(os.environ["GITHUB_REPOSITORY"], os.environ["GITHUB_RUN_ID"], os.environ["GH_TOKEN"])
    wait_for_snapshots(client, args.directory, args.wait_seconds)


if __name__ == "__main__":
    main()

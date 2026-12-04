"""Collect and select complete, verified provider snapshots on GitHub runners.

Each artifact contains independent provider batches, never stitched event rows.
Selection revalidates source, totals and original times before choosing the
newest publisher snapshot. All artifacts are scoped to the current workflow run.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time

from provider_councils import fetch_energex_councils, fetch_ergon_councils
from provider_snapshot_cache import read_cache, remember, restore, timestamp
from write_provider_council_counts import fetch_text


def select_snapshot(directory, provider, now):
    candidates, rejected = [], []
    for path in sorted(Path(directory).rglob("*.json")):
        try:
            cache = read_cache(path)
            events, _ = restore(cache, provider, now, "Candidate validation")
            saved = cache[provider]
            metadata = {**deepcopy(saved["metadata"]), "fetched_utc": saved["fetched_utc"]}
            candidates.append((timestamp(metadata["source_updated_utc"]),
                               timestamp(metadata["fetched_utc"]), events, metadata))
        except (ValueError, TypeError, KeyError, OverflowError) as error:
            rejected.append(f"{path.name}: {error}")
    if not candidates:
        raise ValueError(f"No valid {provider} runner snapshot: " + "; ".join(rejected))
    candidates.sort(key=lambda candidate: candidate[:2], reverse=True)
    newest = [candidate for candidate in candidates if candidate[0] == candidates[0][0]]

    def counts_signature(events):
        return sorted((event["event_id"], event["affected_customers"],
                       sorted((row["lga_name"], row["affected_customers"])
                              for row in event["allocations"])) for event in events)

    if any(counts_signature(candidate[2]) != counts_signature(newest[0][2]) for candidate in newest[1:]):
        raise ValueError(f"Conflicting {provider} snapshots for the same publisher update")
    _updated, _fetched, events, metadata = candidates[0]
    print(f"Selected {provider}: {metadata.get('collection_runner', 'runner')}; "
          f"publisher {metadata['source_updated_utc']}; {metadata['published_customers']} customers", flush=True)
    return events, metadata


def collect(rounds=1, pause_seconds=15):
    cache, errors = {}, {}
    runner = os.environ.get("RUNNER_OS", "local")

    def read(item):
        name, loader = item
        try:
            events, metadata = loader()
            metadata["collection_runner"] = runner
            return name, (events, metadata, datetime.now(timezone.utc)), None
        except Exception as error:
            return name, None, f"{type(error).__name__}: {error}"

    for number in range(rounds):
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = pool.map(read, [
                ("Energex", lambda: fetch_energex_councils(lambda url: json.loads(fetch_text(url)))),
                ("Ergon", lambda: fetch_ergon_councils(fetch_text)),
            ])
            for name, result, error in results:
                if result:
                    events, metadata, fetched = result
                    try:
                        remember(cache, name, events, metadata, fetched)
                        print(f"Round {number + 1}: {name} verified; {len(events)} events; "
                              f"{metadata['published_customers']} customers; publisher {metadata['source_updated_utc']}", flush=True)
                        errors.pop(name, None)
                        continue
                    except Exception as failure:
                        error = f"{type(failure).__name__}: {failure}"
                errors[name] = error
                print(f"Round {number + 1}: {name} unavailable: {error}", flush=True)
        if number + 1 < rounds:
            time.sleep(pause_seconds)
    return {"schema_version": 1, "providers": cache, "collection_errors": errors}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("provider-candidates.json"))
    parser.add_argument("--verify-directory", type=Path)
    parser.add_argument("--current-feeds", action="store_true", help="Verify production outage availability; report council failures separately")
    parser.add_argument("--rounds", type=int, default=1)
    args = parser.parse_args()
    if not 1 <= args.rounds <= 3:
        raise ValueError("Use one to three collection rounds")
    if args.verify_directory:
        for name in ("Energex", "Ergon"):
            available = False
            if args.current_feeds:
                from provider_map_feeds import load_map_feed
                try:
                    payload, updated = load_map_feed(name)
                    print(f"Verified current {name} feed: {len(payload['features'])} events; publisher {updated}", flush=True)
                    available = True
                except Exception as error:
                    print(f"Current {name} map unavailable: {error}", flush=True)
            try:
                select_snapshot(args.verify_directory, name, datetime.now(timezone.utc))
                available = True
            except ValueError as error:
                if not available:
                    raise
                print(f"::warning::{name} current outages available; council details unavailable: {error}", flush=True)
            if not available:
                raise ValueError(f"No verified current {name} outage source")
        return
    data = collect(args.rounds)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"Saved {len(data['providers'])} verified provider batches from {os.environ.get('RUNNER_OS', 'local')}", flush=True)


if __name__ == "__main__":
    main()

"""Collect and select complete, verified provider snapshots on GitHub runners.

Each artifact contains independent provider batches, never stitched event rows.
Selection revalidates source, totals and original times before choosing the
newest publisher snapshot. All artifacts are scoped to the current workflow run.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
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
            document = json.loads(path.read_text(encoding="utf-8"))
            cache = read_cache(path)
            if provider not in cache and isinstance(document, dict):
                failures = document.get("collection_errors")
                detail = failures.get(provider) if isinstance(failures, dict) else None
                pending = document.get("collection_pending") or []
                if detail or provider in pending:
                    raise ValueError(detail or "Collection interrupted before this provider completed")
            events, _ = restore(cache, provider, now, "Candidate validation")
            saved = cache[provider]
            metadata = {**deepcopy(saved["metadata"]), "fetched_utc": saved["fetched_utc"]}
            candidates.append((timestamp(metadata["source_updated_utc"]),
                               timestamp(metadata["fetched_utc"]), events, metadata))
        except (OSError, ValueError, TypeError, KeyError, OverflowError) as error:
            rejected.append(f"{path.parent.name}/{path.name}: {error}")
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


def write_checkpoint(path, data):
    """Replace one complete JSON document; a killed fetch cannot erase a success."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)


def collect(rounds=1, pause_seconds=15, output=None, retry_failed_only=False):
    cache, errors, attempts = {}, {}, {}
    runner = os.environ.get("RUNNER_OS", "local")
    data = {"schema_version": 1, "providers": cache, "collection_errors": errors,
            "collection_attempts": attempts, "collection_pending": [], "collection_complete": False}

    def checkpoint():
        if output is not None:
            write_checkpoint(output, data)

    loaders = {
        "Energex": lambda: fetch_energex_councils(lambda url: json.loads(fetch_text(url)), attempts=1),
        "Ergon": lambda: fetch_ergon_councils(fetch_text, attempts=1),
    }

    def read(item):
        name, loader = item
        try:
            events, metadata = loader()
            metadata["collection_runner"] = runner
            return name, (events, metadata, datetime.now(timezone.utc)), None
        except Exception as error:
            return name, None, f"{type(error).__name__}: {error}"

    for number in range(rounds):
        selected = {name: loader for name, loader in loaders.items()
                    if not retry_failed_only or name not in cache}
        if not selected:
            break
        data["collection_pending"] = list(selected)
        for name in selected:
            attempts[name] = attempts.get(name, 0) + 1
        checkpoint()
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(read, item) for item in selected.items()]
            for future in as_completed(futures):
                name, result, error = future.result()
                data["collection_pending"].remove(name)
                if result:
                    events, metadata, fetched = result
                    try:
                        metadata["collection_attempts"] = attempts[name]
                        remember(cache, name, events, metadata, fetched)
                        print(f"Round {number + 1}: {name} verified; {len(events)} events; "
                              f"{metadata['published_customers']} customers; publisher {metadata['source_updated_utc']}", flush=True)
                        errors.pop(name, None)
                        checkpoint()
                        continue
                    except Exception as failure:
                        error = f"{type(failure).__name__}: {failure}"
                errors[name] = error
                checkpoint()
                print(f"Round {number + 1}: {name} unavailable: {error}", flush=True)
        if number + 1 < rounds and (not retry_failed_only or len(cache) < len(loaders)):
            time.sleep(pause_seconds * (number + 1))
    data["collection_complete"] = True
    checkpoint()
    return data


def report_collection(path):
    """Explain saved successes and interrupted/failed requests, even after a timeout."""
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("Invalid collector report")
    except (OSError, ValueError) as error:
        data = {"collection_errors": {name: f"No collector checkpoint: {error}"
                                      for name in ("Energex", "Ergon")}}
    cache = read_cache(path)
    lines = ["### Council source collection", "",
             "| Provider | Result | Attempts | Publisher time (UTC) |", "| --- | --- | --- | --- |"]
    for name in ("Energex", "Ergon"):
        attempts = (data.get("collection_attempts") or {}).get(name, 0)
        failures = data.get("collection_errors") or {}
        try:
            _events, metadata = restore(cache, name, datetime.now(timezone.utc), "Report validation")
            detail = f"Verified: {metadata['published_customers']} customers"
            if failures.get(name):
                detail += f"; later attempt failed: {failures[name]}"
            elif name in data.get("collection_pending", []):
                detail += "; later attempt interrupted"
            updated = metadata["source_updated_utc"]
        except (ValueError, TypeError, KeyError, OverflowError) as error:
            detail = failures.get(name) or ("Collection interrupted" if name in data.get("collection_pending", []) else str(error))
            print(f"::warning::{name} council collection: {detail}", flush=True)
            updated = "Unavailable"
        # Provider responses belong in a table cell, not executable Markdown.
        detail = " ".join(str(detail).split()).replace("|", "/").replace("<", "&lt;").replace(">", "&gt;")
        lines.append(f"| {name} | {detail} | {attempts} | {updated} |")
    report = "\n".join(lines) + "\n"
    print(report, flush=True)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a", encoding="utf-8") as stream:
            stream.write(report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("provider-candidates.json"))
    parser.add_argument("--verify-directory", type=Path)
    parser.add_argument("--current-feeds", action="store_true", help="Verify production outage availability; report council failures separately")
    parser.add_argument("--rounds", type=int, default=1)
    parser.add_argument("--retry-failed-only", action="store_true",
                        help="Retry missing providers, leaving verified batches and original times intact")
    parser.add_argument("--report", action="store_true", help="Report the saved checkpoint without making provider requests")
    args = parser.parse_args()
    if args.report:
        report_collection(args.output)
        return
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
    data = collect(args.rounds, output=args.output, retry_failed_only=args.retry_failed_only)
    print(f"Saved {len(data['providers'])} verified provider batches from {os.environ.get('RUNNER_OS', 'local')}", flush=True)


if __name__ == "__main__":
    main()

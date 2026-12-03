# Queensland outage data

The poll workflow fetches current outage geometries, provider council allocations,
and publishes the GeoJSON, historical CSVs and `provider_council_counts` in the
manifest for the Mapping report. `write_provider_council_counts.py` reuses the
pipeline's verified snapshot; it also supports older manifests independently.

Polling runs on GitHub's built-in 15-minute schedule, at minutes 7, 22, 37 and 52
of each UTC hour. No external cron service is required. Manual dispatch and
collector-code pushes also run the poll. Runs have a ten-minute limit and share
one concurrency group. GitHub can delay scheduled starts; freshness limits stay
enforced.

## Collection reliability

Each poll first collects the two providers independently on Windows and macOS
GitHub runners. These use the same public URLs and validation as direct
collection, without an external relay. The publishing job downloads candidates
from that workflow run only, rejects invalid/expired batches, and chooses the
newest publisher snapshot for each provider. Event rows from separate batches
are never combined. Conflicting counts for the same publisher update are
rejected rather than picked arbitrarily. Original publisher and collection
times survive transfer and backup storage; download time never refreshes them.
The selected runner is recorded in `council_allocation_status`.

If no valid runner batch exists for a provider, the publishing job attempts its
ordinary direct collection and existing short-lived verified backup. It still
reports an explicit failure if neither is valid. Ergon now retries both HTTP
failures and stale/inconsistent successful responses, without relaxing the
45-minute publisher limit. A newer current map cannot have cleared outages
reintroduced, new outages removed or customer counts overwritten by an older
council snapshot: disagreements retain current map counts with a council-source
error. Council location estimates remain explicitly identified.

The dashboard also rejects a CSV containing only part of the current manifest's
expected outage set, so a partially published response cannot appear complete.

## Current map geometry

Current unplanned Energex and Ergon geometry comes directly from the providers'
published extracts:

- https://www.energex.com.au/static/PRD/ex_map_current_unplanned.geojson
- https://www.ergon.com.au/static/PRD/ee_map_current_unplanned.geojson

Each extract must identify the correct provider and `Current` state, have a fresh
`extracted` publisher timestamp, unique event IDs, valid geometry and known
nonnegative customer counts. This validation applies to empty collections too.
Stale or malformed extracts fail explicitly. If access to a static extract fails,
the collector can use the provider's official public ArcGIS layer only after
checking a fresh layer heartbeat, every expected event ID, complete query pages,
and an unchanged publisher revision and event list throughout collection.
Blocked, stale or partial fallback data never becomes a successful empty result.
The manifest records that fallback and its primary error, along with each
map source's publisher/retrieval times and feature count in `provider_map_status`.
The adapters keep polygons from GeometryCollections and interpret start/restore
times in Brisbane time. The legacy ArcGIS adapters remain available for explicitly
requested planned outages and custom Ergon queries.

## Provider council counts

- Energex: the official emergency text view's `v1.0.ex/council` and `summary`
  endpoints. Council counts must sum to the provider total, and the update time
  must stay consistent during collection.
- Ergon: current text-view council/event rows, including `UNPLN` and `FORCD`,
  excluding `PLN`. Its `hiddenDate` supplies the publisher update time. Events
  split across councils retain the provider's individual council counts.

Requests use the canonical public URLs with their actual council filters, without
random cache-busting values or the obsolete Squiz session override. Those URL
variants received repeated access refusals from hosted polling. The event
allocation pipeline, static maps and standalone collector share ordinary public
HTTP transport, with the installed browser HTTP client retrying the identical
canonical URL if its ordinary HTTP client receives a 403. Continued refusals
stay explicit failures; no challenge solver or external proxy is used.
A site's CDN cache is accepted only while the embedded publisher
timestamp is fresh; a new fetch does not make old data current.

Both sources require a publisher timestamp within 45 minutes (at most five
minutes ahead). Energex retries the whole collection up to five times, with
2/4/8/16-second backoffs for temporary refusals or inconsistent snapshots.
Counts are never rescaled.

The pipeline saves each fully verified event/council snapshot in
`data/provider_council_cache.json`. If a later collection fails, it may retain
that exact snapshot for at most 30 minutes after its original collection, while
also enforcing the 45-minute publisher age limit. Repeated failures never
extend either limit, and an older publisher response cannot replace a newer
snapshot. A retained snapshot keeps its original timestamps, sets `retained:
true` in the Mapping manifest and `provider_cache` in allocation metadata, and
publishes a `provider_fetch_warnings` message. The dashboard shows the provider
update as delayed and labels the original publisher time. Health history records
`WARNING` instead of `OK`. `--strict-provider-failures` disables this recovery.

Without a valid recent backup, an invalid or incomplete response produces an
explicit provider error, never an empty successful result. The workflow commits
failure metadata before reporting the run as failed. The final check also
revalidates retained snapshot age and council totals. Collection, backups and
publishing run entirely in this repository and GitHub Actions; the site remains
on GitHub Pages.

The data publisher creates one commit for the complete snapshot. A temporary
GitHub server/network error retries that same commit after 5, 15 and 30 seconds;
it never force-pushes or recollects different data during a retry. Permanent
rejections still fail explicitly. If publishing fails, the workflow uploads the
generated CSVs, GeoJSON and JSON as a run artifact retained for three days, so
the collected snapshot is available even when GitHub cannot accept the push.

`provider_council_counts` has `schema_version: 1`, a `snapshot_utc` matching the
manifest, and `energex` / `ergon` entries. Successful entries contain `status:
"ok"`, `scope: "all_councils"`, `outage_type: "unplanned"`, `fetched_utc`,
`source_updated_utc`, `source_url`, `total_customers` and `rows` of
`{lga_name, affected_customers}`. Failed entries have `status: "error"` and an
`error` description, without customer rows.

The dashboard pipeline also reads the providers' event/council allocations using
`provider_councils.py`. Energex suburb entries are summed within the council the
provider supplies, then checked against its council and network totals. Ergon's
per-event council rows are retained. Both use the publisher freshness checks.

Each outage remains one event in `current_outages.geojson` and the snapshot CSV.
Its `affected_customers` is the sum of its council allocations. The GeoJSON's
`lga_allocations` array is stored as `lga_allocations_json` in the CSV. Each entry
contains `lga_name`, `lga_code` when available, and `affected_customers`.
`lga_name`/`lga_code` on the event identify its primary (largest) council for
compatibility; use the allocations array or LGA totals CSV for council totals.
The dashboard uses all allocations for council counts, map shading and shares,
while statewide/provider totals and active-outage counts count the event once.
Website-only events are counted even if a map polygon has not arrived yet.
The Mapping manifest, event counts and CSV totals share this same collection;
they are not fetched again after the snapshot is written.

`lga_assignment_source` is `provider` for fresh published allocations,
`provider_cache` for retained verified allocations, and
`geometry_fallback` when a provider council source fails validation. Fallbacks
retain available map data and publish a provider error instead of silently
claiming verified counts. Essential Energy continues to use geographical lookup.

Ergon event identity uses `EVENT_ID`, not ArcGIS `OBJECTID`. Every poll repairs
retained 48-hour snapshot keys from their original `raw_json`, joining records
whose database row IDs changed. Historical customer counts and timestamps are
preserved. Old council snapshots have `lga_assignment_source: geometry_legacy`;
their original estimates cannot be reconstructed from today's allocations. The
dashboard labels that historical limitation until those rows leave the window.

Install `requirements.txt`, then run offline checks with
`python -m unittest discover -s tests -v` and `node tests/dashboard.test.cjs`.
CI also runs three live council collection rounds on each independent GitHub
runner, then requires a complete verified candidate for each provider through
the same selection used by production. A blocked runner cannot mask failure
of both sources. Run it locally with
`python check_provider_collection.py --rounds 3`.

The manual `probe-outage-runners.yml` diagnostic checks the same public sources
on Ubuntu, Windows and macOS GitHub runners, spacing rounds by 15 seconds.


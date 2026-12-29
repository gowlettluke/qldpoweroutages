# Queensland outage data

The poll workflow fetches current outage geometries, provider council allocations,
and publishes the GeoJSON, historical CSVs and `provider_council_counts` in the
manifest for the Mapping report. `write_provider_council_counts.py` reuses the
pipeline's verified snapshot; it also supports older manifests independently.

Production polling is triggered every 15 minutes by cron-job.net, using GitHub's
`workflow_dispatch` entry point for `poll-outages.yml` on `main`. GitHub's native
scheduler has been unreliable for this account, so live polling relies on the
external trigger. The existing native schedule (minutes 7, 22, 37 and 52), manual
runs and collector-code pushes are additional triggers. The repairs preserve the
same workflow filename, branch and dispatch entry point; cron-job.net does not
need a different request. The publishing job has a ten-minute limit, and only
publishing jobs share a concurrency group. Freshness limits apply to every trigger.

## Current outages and council detail availability

Current Energex and Ergon event IDs, customer counts and timestamps come from
the verified official public ArcGIS layers as primary sources, with complete,
fresh official static GeoJSON extracts as fallback if the layer is unavailable,
stale, incomplete or changes during collection. If both map sources fail, a validated text snapshot can supply customer
counts, with missing map locations explicitly reported. If no source is valid,
the provider remains a failure; access errors never become successful zeroes.

Council allocations are a separate enrichment. Windows and macOS GitHub runners
collect complete provider text snapshots. The publisher revalidates candidates
from its own workflow run and chooses the newest provider update. Original
publisher and collection times survive transfer and backup storage. The 45-minute
publisher limit and 30-minute backup limit remain enforced.

The map and text feeds publish independently. A council allocation attaches only
to a current event with the identical event ID and customer total. It cannot
remove a newer outage, resurrect a cleared event, change customer totals, or
replace newer map details. Matching allocations survive even when another event
is out of sync. Other council figures retain the existing location-estimate
label. Partial provider council results have `status: partial` and
`scope: matched_current_events`; their rows include only matched allocations,
with explicit current totals and unallocated customer counts. They do not claim
to be a complete published council breakdown. Consumers requiring exact whole
provider council totals must continue to accept only `status: ok`.

`provider_current_status` records each provider's current source, publisher and
retrieval times, event count and customer total. The production guard validates
those source identities, freshness, complete map counts, and the published
GeoJSON's unique events and customer totals. Missing council detail is a visible
warning when the current outage feed is valid. Failed/expired current sources
and inconsistent published counts still fail the workflow.

The dashboard's age indicator describes the current outage source. Council and
location warnings remain visible, and coverage shows how many customers have
provider-supplied council allocations. Exact council breakdowns can remain
unavailable when the providers refuse GitHub requests; the app reports that
limitation without discarding verified current outages.
CSV and GeoJSON records retain the council publisher time separately in
`council_data_as_of_utc`; `provider_data_as_of_utc` describes their current source.

Branch validation preserves artifacts without changing production history.
Polling checks out only the latest branch snapshot, and branch-specific
concurrency keeps development checks from holding up production polling.
Only the publishing job is serialised. Optional Windows/macOS collectors run in
parallel with it; a queued collector cannot hold the next publication or poll.
The publisher waits up to 90 seconds for this workflow run's available artifacts,
then proceeds with direct collection and recent verified backups as needed.
After independent-runner recovery, the publisher makes at most one direct
council collection attempt per missing provider before using a valid backup or
reporting estimated/unavailable council detail. Standalone direct collection
retains its normal bounded adapter retries.
When one runner has both valid provider batches, it allows ten seconds for a
newer second-runner update before proceeding. If both artifacts arrive earlier,
it proceeds immediately. Artifacts never bypass normal source/freshness checks,
and missing artifacts never mean zero outages. A two-minute step cap also bounds
GitHub artifact transport delays. GitHub can still delay the publisher's own
runner or an entire scheduled workflow; this removes the extra dependency on
every optional runner being available.

## Current map geometry

Current unplanned Energex and Ergon events, customer counts and geometry come directly from the providers'
official public ArcGIS layers (primary):

- https://services.arcgis.com/bfVzktoY0OhzQCDj/ArcGIS/rest/services/VwEnergexOutages/FeatureServer/0
- https://services.arcgis.com/33eHbTVqo7gtiCE8/arcgis/rest/services/VwErgonOutages/FeatureServer/0

Secondary static extracts (queried only if ArcGIS fails validation or access):

- https://www.energex.com.au/static/PRD/ex_map_current_unplanned.geojson
- https://www.ergon.com.au/static/PRD/ee_map_current_unplanned.geojson

Each extract must identify the correct provider and `Current` state, have a fresh
`extracted` publisher timestamp, unique event IDs, valid geometry and known
nonnegative customer counts. This validation applies to empty collections too.
Stale or malformed extracts fail explicitly. The primary ArcGIS layer is accepted
only after checking a fresh layer heartbeat, every expected event ID, complete
query pages, and an unchanged publisher revision and event list throughout
collection. If any check fails, the static GeoJSON is independently validated.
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

Production's Windows and macOS collectors each make up to three collection
rounds, retrying only the provider that has not produced a verified batch.
Recovery waits 15 then 30 seconds between rounds. Each round makes one complete
provider attempt, rather than multiplying the adapter's own retries. Providers
run independently: a complete batch is saved atomically as soon as it finishes,
even while the other provider is still waiting. Successful batches keep their
original publisher and collection times and are not fetched again during recovery.
The collection step has a three-minute limit within a six-minute job; an
always-run artifact upload preserves its checkpoint after a step failure or
timeout. A job summary shows each provider's attempts, verified publisher time
or failure. Runner loss or cancellation can still prevent artifact delivery;
the other runner and the existing recent verified backup remain available.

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

For the Mapping app, Energex and Ergon events also carry `lga_spatial` in the current GeoJSON when the complete outage polygon is covered by local LGA boundaries. The metadata is supplied even for events with official allocations, which can expire before the current map. Positive-area intersections identify one or more LGAs; boundary touches alone do not count. Customer totals are never divided by area. Invalid, missing or incompletely covered polygons omit this metadata. The existing historical CSV aggregation is unchanged.

Without a valid recent backup, an invalid or incomplete response produces an
explicit provider error, never an empty successful result. The workflow publishes current-data failures and council-detail warnings explicitly.
It reports failure when no verified current source is available. The final check also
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
A verified text snapshot supplies counts when the map is unavailable. With a
valid map snapshot, council detail never changes its current event population.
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
runner, then verifies current source availability and reports council-detail coverage
through the same selection used by production. If every current source fails,
verification fails; missing enrichment remains an explicit warning. Run it locally with
`python check_provider_collection.py --rounds 3`.
CI deliberately repeats successful reads too, to check consistency; production
stops retrying a provider once its batch has passed validation.

The manual `probe-outage-runners.yml` diagnostic checks the same public sources
on Ubuntu, Windows and macOS GitHub runners, spacing rounds by 15 seconds.


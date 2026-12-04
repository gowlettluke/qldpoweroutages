const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const html = fs.readFileSync("index.html", "utf8");
const script = html.match(/<script>\s*([\s\S]*?)<\/script>/)[1];
// Evaluate the real dashboard functions, excluding the DOM startup handlers.
const source = script.slice(0, script.lastIndexOf('    document.querySelectorAll(".tab-btn")'));
const context = vm.createContext({ Intl, console, URLSearchParams });
vm.runInContext(source, context);

function row(overrides = {}) {
  return context.normaliseSnapshotRow({
    snapshot_utc: "2026-11-03T09:31:09Z", provider_code: "au.qld.ergon", provider_name: "Ergon Energy",
    outage_type: "unplanned", outage_id: "26WB10530", affected_customers: "5539", affected_customers_known: "true",
    lga_name: "South Burnett Regional", lga_assignment_source: "provider",
    lga_allocations_json: JSON.stringify([
      { lga_name: "South Burnett Regional", affected_customers: 4150 },
      { lga_name: "Gympie Regional", affected_customers: 1007 },
      { lga_name: "Cherbourg Aboriginal Shire", affected_customers: 380 },
      { lga_name: "Somerset Regional", affected_customers: 2 }
    ]), ...overrides
  });
}

const current = [row()];
const data = context.prepareDashboardData({ generated_utc: "2026-11-03T09:31:09Z", current_outage_records: 1 }, current, []);
assert.equal(data.currentSummary.latestCustomerSum, 5539);
assert.equal(data.currentSummary.incidents, 1);
assert.equal(data.currentSummary.lgaCount, 4);
assert.equal(data.topLgas.reduce((sum, r) => sum + r.currentCustomers, 0), 5539);
assert.equal(data.topLgas.find((r) => r.name === "Gympie Regional").currentCustomers, 1007);
assert.equal(data.topProviders.length, 1);
assert.equal(data.topProviders[0].currentIncidents, 1);
assert.equal(data.lgaMapPoints.reduce((sum, r) => sum + r.customers, 0), 5539);

const legacy = [row({
  outage_id: "915719", raw_json: '{"EVENT_ID":"26FN10815"}', affected_customers: "131",
  lga_allocations_json: "", snapshot_utc: "2026-11-03T09:01:25Z"
}), row({
  outage_id: "915729", raw_json: '{"EVENT_ID":"26FN10815"}', affected_customers: "2",
  lga_allocations_json: "", snapshot_utc: "2026-11-03T09:15:58Z"
})];
const history = context.collapseWindowIncidents(legacy);
assert.equal(history.length, 1);
assert.equal(history[0].peakCustomers, 131);
assert.equal(history[0].latestCustomers, 2);

const cleared = context.prepareDashboardData({ generated_utc: "2026-11-03T09:46:00Z", current_outage_records: 0 }, current, []);
assert.equal(cleared.currentSummary.latestCustomerSum, 0);
assert.equal(cleared.currentSummary.incidents, 0);
assert.equal(cleared.trendSince.at(-1).customers, 0);
const empty = context.prepareDashboardData({ generated_utc: "2026-11-03T09:46:00Z", current_outage_records: 0 }, [], []);
assert.equal(empty.currentSummary.incidents, 0);
assert.throws(() => context.prepareDashboardData({ generated_utc: "2026-11-03T09:46:00Z", current_outage_records: 1 }, current, []), /still updating/);
assert.throws(() => context.prepareDashboardData({ generated_utc: "2026-11-03T09:31:09Z", current_outage_records: 2 }, current, []), /still updating/);
assert.throws(() => row({ affected_customers: "999" }), /do not match/);
const delayed = { council_allocation_status: { Ergon: { status: "provider_cache", source_updated_utc: "2026-11-03T09:15:00Z" } } };
assert.match(context.providerDelayMessages(delayed)[0], /Ergon council update delayed; verified data from.*19:15/);
assert.equal(context.providerDelayMessages({}).length, 0);
const retained = row({ lga_assignment_source: "provider_cache", provider_data_as_of_utc: "2026-11-03T09:15:00Z" });
assert.equal(retained.providerDataAsOfUtc, "2026-11-03T09:15:00Z");
const elements = {};
context.document = { getElementById: (id) => elements[id] ||= {} };
context.testManifest = delayed;
vm.runInContext('state.data = { latestMs: Date.now(), manifest: testManifest }; renderStatusStrip();', context);
assert.match(elements.statusStrip.innerHTML, /detail update delayed/);
assert.doesNotMatch(elements.statusStrip.innerHTML, /All providers OK/);
vm.runInContext('state.data.providerHealthLatest = new Map();', context);
assert.equal(context.getWallHealthIssue().count, 1);
assert.match(context.getWallHealthIssue().delayedMessages[0], /Ergon council update delayed/);
context.testManifest = {
  provider_current_status: { Energex: { status: "ok", source_updated_utc: new Date(Date.now() - 60000).toISOString() } },
  provider_council_counts: { energex: { status: "error", source_updated_utc: new Date(Date.now() - 40 * 60000).toISOString() } },
  council_allocation_status: { Energex: { status: "geometry_fallback" } }, provider_fetch_error_count: 0
};
vm.runInContext('state.data = { latestMs: Date.now(), manifest: testManifest }; renderStatusStrip();', context);
assert.match(elements.statusStrip.innerHTML, /Data age <strong>1 min/);
assert.match(elements.statusStrip.innerHTML, /Current outages available; 1 detail update delayed/);
assert.match(context.providerDelayMessages(context.testManifest)[0], /council breakdown unavailable.*location estimates/);
context.testManifest.provider_fetch_error_count = 1;
vm.runInContext('renderStatusStrip();', context);
assert.match(elements.statusStrip.innerHTML, /1 outage feed issue/);
context.confidenceData = data;
vm.runInContext('state.data = confidenceData;', context);
assert.match(context.renderConfidencePanel(), /5,539 of 5,539/);
data.providerHealthLatest = new Map([
  ["Energex", { status: "WARNING", recordCount: 2, generatedUtcMs: Date.now(), errorMessage: "Council details unavailable" }],
  ["Ergon Energy", { status: "OK", recordCount: 9, generatedUtcMs: Date.now() }],
  ["Essential Energy", { status: "OK", recordCount: 0, generatedUtcMs: Date.now() }]
]);
vm.runInContext('renderHealthView();', context);
assert.match(elements.healthMetrics.innerHTML, /Available outage feeds[\s\S]*?3/);
assert.match(elements.healthMetrics.innerHTML, /Outage feed failures[\s\S]*?0/);
assert.match(elements.healthMetrics.innerHTML, /Council or location warnings[\s\S]*?1/);
console.log("Dashboard checks passed: council allocations, unique events, history migration, cleared/empty feeds, inconsistent snapshots.");

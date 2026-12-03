// Read-only relay for the public outage sources. It accepts neither arbitrary
// upstream URLs nor caller credentials. All data validation remains in Python.
const ROUTES = Object.freeze({
  '/v1/energex/map': 'https://www.energex.com.au/static/PRD/ex_map_current_unplanned.geojson',
  '/v1/ergon/map': 'https://www.ergon.com.au/static/PRD/ee_map_current_unplanned.geojson',
  '/v1/energex/summary': 'https://www.energex.com.au/api/outages-text/v1.0.ex/summary',
  '/v1/energex/councils': 'https://www.energex.com.au/api/outages-text/v1.0.ex/council?council=',
  '/v1/energex/search': 'https://www.energex.com.au/api/outages-text/v1.0.ex/search',
  '/v1/ergon/councils': 'https://www.ergon.com.au/network/outages/outage-finder/outage-finder-text-view',
});

const problem = (message, status) => Response.json({error: message}, {
  status, headers: {'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff'},
});

export async function handle(request, fetchSource = fetch) {
  if (request.method !== 'GET') return problem('GET required', 405);
  const url = new URL(request.url), source = ROUTES[url.pathname];
  if (!source) return problem('Unknown outage source', 404);
  const upstream = new URL(source);
  if (url.pathname === '/v1/energex/search') {
    const council = url.searchParams.get('council');
    if ([...url.searchParams.keys()].length !== 1 || !council || council.length > 120
        || !/^[A-Za-z .'-]+$/.test(council)) return problem('One council filter required', 400);
    upstream.searchParams.set('council', council);
  } else if (url.search) return problem('Query parameters are not supported', 400);
  try {
    const response = await fetchSource(upstream.href, {
      method: 'GET', redirect: 'manual', signal: AbortSignal.timeout(15000),
      headers: {
        'User-Agent': 'Mozilla/5.0', 'Origin': upstream.origin,
        'Accept': 'application/geo+json,application/json,text/html;q=0.9,*/*;q=0.8',
        'Accept-Language': 'en-AU,en;q=0.9',
      },
    });
    console.log(JSON.stringify({source: url.pathname, status: response.status}));
    if (!response.ok) {
      await response.body?.cancel();
      return problem('Public outage source unavailable', response.status >= 400 ? response.status : 502);
    }
    // Stream the upstream body. Cookies and credentials never cross the relay.
    return new Response(response.body, {headers: {
      'Content-Type': response.headers.get('Content-Type') || 'application/octet-stream',
      'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff',
      'X-Outage-Source': upstream.href,
    }});
  } catch (error) {
    console.error(JSON.stringify({source: url.pathname, error: error.name || 'FetchError'}));
    return problem('Public outage source request failed', 502);
  }
}

export default {fetch: request => handle(request)};

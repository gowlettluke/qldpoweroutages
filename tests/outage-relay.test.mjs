import test from 'node:test';
import assert from 'node:assert/strict';
import {handle} from '../outage_relay/worker.mjs';

test('only fixed public outage sources are allowed', async () => {
  let calls = 0;
  const fetcher = async () => { calls++; return new Response('{}'); };
  for (const path of ['/unknown', '/v1/energex/map?url=https://example.com',
                       '/v1/energex/search?council=A&url=https://example.com',
                       '/v1/energex/search?council=https://example.com', '/v1/energex/search']) {
    const result = await handle(new Request('https://relay.example' + path), fetcher);
    assert.ok([400,404].includes(result.status));
  }
  assert.equal((await handle(new Request('https://relay.example/v1/energex/map', {method:'POST'}), fetcher)).status, 405);
  assert.equal(calls, 0);
});

test('streams unchanged public data and forwards no caller credentials', async () => {
  const request = new Request('https://relay.example/v1/energex/search?council=Scenic+Rim+Regional', {
    headers: {Authorization:'Bearer caller-secret', Cookie:'session=caller-secret'},
  });
  const result = await handle(request, async (url, options) => {
    assert.equal(url, 'https://www.energex.com.au/api/outages-text/v1.0.ex/search?council=Scenic+Rim+Regional');
    assert.equal(options.redirect, 'manual');
    assert.equal(options.headers.Authorization, undefined);
    assert.equal(options.headers.Cookie, undefined);
    return new Response('{"data":[]}', {headers: {'Content-Type':'application/json', 'Set-Cookie':'provider=secret'}});
  });
  assert.equal(await result.text(), '{"data":[]}');
  assert.equal(result.headers.get('Set-Cookie'), null);
  assert.equal(result.headers.get('Cache-Control'), 'no-store');
});

test('access errors and redirects never become successful empty data', async () => {
  for (const status of [301,403,429,503]) {
    const result = await handle(new Request('https://relay.example/v1/ergon/map'),
      async () => new Response('unavailable', {status, headers:{Location:'https://example.com'}}));
    assert.equal(result.status, status >= 400 ? status : 502);
  }
  const result = await handle(new Request('https://relay.example/v1/ergon/map'), async () => {throw new Error('timeout');});
  assert.equal(result.status, 502);
});

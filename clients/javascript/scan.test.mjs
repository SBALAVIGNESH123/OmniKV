import assert from 'node:assert/strict';
import test from 'node:test';
import OmniClient from './omni_client.js';

test('scan preserves zero limits and rejects failed or incomplete pages', async (t) => {
  const client = new OmniClient('http://localhost');
  const fetch = t.mock.method(globalThis, 'fetch', async () =>
    Response.json({ success: true, data: [], error: null }));
  assert.deepEqual(await client.scan('a&b', 'z+#', 0), []);
  assert.equal(fetch.mock.calls[0].arguments[0], 'http://localhost/scan?start=a%26b&end=z%2B%23&limit=0');

  fetch.mock.mockImplementation(async () => Response.json(
    { success: false, data: null, error: 'scan response too large' }, { status: 422 }));
  await assert.rejects(client.scan('a', 'z'), /422: scan response too large/);
  fetch.mock.mockImplementation(async () => Response.json(
    { success: true, data: [] }, { status: 500 }));
  await assert.rejects(client.scan('a', 'z'), /500/);
  fetch.mock.mockImplementation(async () => new Response(null, { status: 503 }));
  await assert.rejects(client.scan('a', 'z'), /OmniKV 503/);
  fetch.mock.mockImplementation(async () => new Response('Bad gateway', { status: 502 }));
  await assert.rejects(client.scan('a', 'z'), /OmniKV 502/);
  fetch.mock.mockImplementation(async () => Response.json({ success: true, data: null }));
  await assert.rejects(client.scan('a', 'z'), /Invalid scan response/);
});

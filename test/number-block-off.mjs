import assert from 'node:assert/strict';
process.env.SMPP_ACCOUNTS ||= JSON.stringify([{ system_id: 'x', password: 'p', api_key: 'k' }]);
process.env.GATEWAY_WEBHOOK_TOKEN ||= 't';
process.env.FUNCTION_REGION = 'off';
const on = process.argv[2] === 'on';
if (on) process.env.BLOCK_CACHE_SYSTEMS = 'otxt24'; else delete process.env.BLOCK_CACHE_SYSTEMS;
const { config } = await import('../src/config.js');
assert.deepEqual(config.blockCacheSystems, on ? ['otxt24'] : []);
const sent = [];
globalThis.fetch = async (u, o) => {
  if (String(u).includes('/smpp-number-block')) return new Response(JSON.stringify({ numbers: [{ id: '11111111-1111-1111-1111-111111111111', phone: '+1A', room: 5 }] }), { status: 200 });
  sent.push(o.headers['x-otxt-prepick-numbers']);
  return new Response(JSON.stringify({ id: 'x', from: sent.length === 2 ? '+1B' : '+1A' }), { status: 202 });
};
const { sendSms, blockCache } = await import('../src/opentxt-client.js');
const go = () => sendSms({ apiKey: 'otxt_t', to: '+15550100', message: 'hi', systemId: 'OTXT24', noBatch: true });
await go(); await new Promise((r) => setTimeout(r, 5)); await go(); await go();
if (!on) { assert.deepEqual(sent, [undefined, undefined, undefined]); console.log('number-block OFF: no hint ever sent'); }
else {
  assert.equal(sent[0], undefined);                       // no block yet -> normal pick
  assert.equal(sent[1], '11111111-1111-1111-1111-111111111111');
  assert.equal(sent[2], '11111111-1111-1111-1111-111111111111'); // block still offered; outside-block answer spends nothing
  assert.equal(blockCache.stats.outside, 1);
  assert.equal(blockCache.stats.used, 1);
  console.log('number-block ON: whole block sent, room spent only on the number used');
}

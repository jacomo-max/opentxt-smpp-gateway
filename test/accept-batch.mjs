import assert from 'node:assert';
process.env.SMPP_ACCOUNTS ||= JSON.stringify([{system_id:'sinkx',password:'p',api_key:'k'}]);
import http from 'node:http';
process.env.GATEWAY_WEBHOOK_TOKEN ||= 't';
process.env.ACCEPT_BATCH_SYSTEMS = 'sinkx';
process.env.ACCEPT_BATCH_WINDOW_MS = '20';
process.env.FUNCTION_REGION = 'off';
const calls = [];
let failNext = false;
const srv = http.createServer((req, res) => {
  let b = ''; req.on('data', (c) => (b += c)); req.on('end', () => {
    const batch = req.headers['x-otxt-accept-batch'] === '1';
    calls.push({ batch, body: JSON.parse(b), idem: req.headers['idempotency-key'] });
    if (batch && failNext) { failNext = false; res.writeHead(502); return res.end('x'); }
    if (batch) {
      const items = JSON.parse(b).items;
      res.writeHead(200, { 'content-type': 'application/json' });
      return res.end(JSON.stringify({ results: items.map((it) => {
        const m = JSON.parse(it.body).message;
        return m === 'refuse' ? { status: 402, body: JSON.stringify({ error: { code: 'insufficient_credits' } }) } : { status: 200, body: JSON.stringify({ id: 'id-' + m, idem: it.headers['Idempotency-Key'] }) };
      }) }));
    }
    res.writeHead(200, { 'content-type': 'application/json' }); res.end(JSON.stringify({ id: 'single-' + JSON.parse(b).message }));
  });
});
await new Promise((r) => srv.listen(0, r));
process.env.OPENTXT_API_BASE_URL = `http://127.0.0.1:${srv.address().port}`;
const { sendSms, batchStats } = await import('../src/opentxt-client.js');
const base = { apiKey: 'k', to: '+15555550100' };
// 1. texts arriving together become one group, each with its own answer in order
const r = await Promise.all(['a', 'b', 'refuse', 'c'].map((m) => sendSms({ ...base, message: m, idempotencyKey: 'i-' + m, systemId: 'SINKX' })));
assert.deepStrictEqual(r.map((x) => x.ok), [true, true, false, true]);
assert.deepStrictEqual(r.map((x) => x.id), ['id-a', 'id-b', undefined, 'id-c']);
assert.strictEqual(r[2].error.code, 'insufficient_credits');
assert.strictEqual(calls.filter((c) => c.batch).length, 1);
assert.deepStrictEqual(calls[0].body.items.map((i) => i.headers['Idempotency-Key']), ['i-a', 'i-b', 'i-refuse', 'i-c']);
// 2. a login not listed keeps the single path
calls.length = 0;
const s = await sendSms({ ...base, message: 'z', idempotencyKey: 'i-z', systemId: 'other' });
assert.strictEqual(s.id, 'single-z'); assert.strictEqual(calls[0].batch, false);
// 3. whole group failing retries each text once singly with the same idempotency key
calls.length = 0; failNext = true;
const f = await Promise.all(['p', 'q'].map((m) => sendSms({ ...base, message: m, idempotencyKey: 'i-' + m, systemId: 'sinkx' })));
assert.deepStrictEqual(f.map((x) => x.id), ['single-p', 'single-q']);
assert.deepStrictEqual(calls.filter((c) => !c.batch).map((c) => c.idem).sort(), ['i-p', 'i-q']);
// 4. deadline texts are never retried after a group failure
calls.length = 0; failNext = true;
const d = await sendSms({ ...base, message: 'd', idempotencyKey: 'i-d', systemId: 'sinkx', deadlineAt: Date.now() + 5000 });
assert.strictEqual(d.ok, false); assert.strictEqual(calls.filter((c) => !c.batch).length, 0);
// 5. max group size 25
calls.length = 0;
await Promise.all(Array.from({ length: 30 }, (_, i) => sendSms({ ...base, message: 'm' + i, idempotencyKey: 'x' + i, systemId: 'sinkx' })));
assert.deepStrictEqual(calls.filter((c) => c.batch).map((c) => c.body.items.length), [25, 5]);
console.log('accept-batch gateway tests passed', batchStats);
srv.close();

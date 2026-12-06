// Inbound replies and STOPs must reach the owning account's bind, be confirmed
// by the customer's deliver_sm_resp, and be retried by the backend otherwise.
// Run: node test/inbound-replies.mjs
import http from 'node:http';
import { spawn } from 'node:child_process';
import assert from 'node:assert/strict';
import smpp from 'smpp';

const API_PORT = 18282, SMPP_PORT = 12975, HTTP_PORT = 18283;
const json = (res, code, body) => { res.writeHead(code, { 'Content-Type': 'application/json' }); res.end(JSON.stringify(body)); };
const api = http.createServer(async (req, res) => {
  for await (const _ of req) { /* drain */ }
  const url = new URL(req.url, 'http://x');
  if (url.pathname === '/smpp-message-map') return json(res, req.method === 'GET' ? 404 : 200, req.method === 'GET' ? { found: false } : { ok: true });
  json(res, 404, {});
});
await new Promise((r) => api.listen(API_PORT, '127.0.0.1', r));

const env = {
  ...process.env,
  SMPP_ACCOUNTS: JSON.stringify([
    { system_id: 'OTXT08', password: 'testonly', api_key: 'otxt_k08' },
    { system_id: 'OTXT09', password: 'testonly', api_key: 'otxt_k09' },
  ]),
  GATEWAY_WEBHOOK_TOKEN: 'tok', OPENTXT_API_BASE_URL: `http://127.0.0.1:${API_PORT}`, SMPP_PORT: String(SMPP_PORT), PORT: String(HTTP_PORT),
  FUNCTION_REGION: 'off', QUEUED_SYSTEMS: '', MO_ACK_MS: '800',
};
let logs = '';
const child = spawn(process.execPath, ['src/index.js'], { cwd: new URL('..', import.meta.url), env, stdio: ['ignore', 'pipe', 'pipe'] });
child.stdout.on('data', (x) => (logs += x)); child.stderr.on('data', (x) => (logs += x));
const waitFor = async (fn, ms, what) => { const end = Date.now() + ms; while (Date.now() < end) { if (await fn()) return; await new Promise((r) => setTimeout(r, 25)); } throw new Error(`timeout: ${what}\n${logs.slice(-3000)}`); };
await waitFor(() => logs.includes(`listening on :${SMPP_PORT}`), 5000, 'gateway start');

async function bind(systemId, mode = 'ack') {
  const s = smpp.connect(`smpp://127.0.0.1:${SMPP_PORT}`);
  s.on('error', () => {});
  await new Promise((resolve, reject) => s.bind_transceiver({ system_id: systemId, password: 'testonly' }, (p) => (p.command_status ? reject(Error('bind')) : resolve())));
  s.mode = mode; s.got = [];
  s.on('deliver_sm', (p) => {
    s.got.push(p);
    if (s.mode === 'ack') s.send(p.response());
    else if (s.mode === 'refuse') s.send(p.response({ command_status: 0x58 }));
    // 'silent': never answer
  });
  return s;
}
const post = async (payload) => {
  const r = await fetch(`http://127.0.0.1:${HTTP_PORT}/webhook/tok`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload) });
  return { status: r.status, body: await r.json().catch(() => null) };
};
// Reassemble what the customer's platform would show for one reply.
const textOf = (pdus) => pdus.map((p) => (p.message_payload ? String(p.message_payload.message ?? p.message_payload) : String(p.short_message?.message ?? p.short_message))).join('');
const uuid = (n) => `00000000-0000-4000-8000-${String(n).padStart(12, '0')}`;
const ev = (n, extra = {}) => ({ event_type: 'inbound_reply', id: uuid(n), from: '+15551230001', to: '+15559990001', message: 'Yes please', body: 'Yes please', direction: 'inbound', smpp_system_id_hint: 'OTXT08', ...extra });

let failed = 0;
const check = async (name, fn) => { try { await fn(); console.log(`ok   ${name}`); } catch (e) { failed++; console.log(`FAIL ${name}: ${e.message.replace(/\n+/g, " | ").slice(0, 200)}`); } };

const a = await bind('OTXT08');
const b = await bind('OTXT09');

await check('reply reaches the owning bind only, confirmed', async () => {
  const r = await post(ev(1));
  assert.equal(r.status, 200);
  assert.equal(a.got.length, 1);
  assert.equal(b.got.length, 0);
  const p = a.got[0];
  assert.equal(p.source_addr, '15551230001');
  assert.equal(p.destination_addr, '15559990001');
  assert.equal(textOf([p]), 'Yes please');
  assert.equal(p.esm_class & 0x3c, 0); // a normal message, not a receipt
});
await check('STOP reaches the owning bind', async () => {
  a.got = [];
  const r = await post(ev(2, { event_type: 'opt_out', message: 'STOP', body: 'STOP' }));
  assert.equal(r.status, 200);
  assert.equal(textOf(a.got), 'STOP');
});
await check('accented and emoji replies arrive intact', async () => {
  a.got = [];
  const msg = 'Sí, gracias 👍 ¿cuándo?';
  const r = await post(ev(3, { message: msg, body: msg }));
  assert.equal(r.status, 200);
  assert.equal(textOf(a.got), msg);
});
await check('long plain reply arrives intact', async () => {
  a.got = [];
  const msg = 'Long reply. '.repeat(40).trim(); // 479 chars
  const r = await post(ev(4, { message: msg, body: msg }));
  assert.equal(r.status, 200);
  assert.equal(textOf(a.got), msg);
});
await check('long reply is sent as standard joined parts, each confirmed', async () => {
  assert.equal(a.got.length, 4); // 479 characters at 153 per part
  const udhs = a.got.map((p) => p.short_message.udh?.[0]);
  for (const [i, p] of a.got.entries()) {
    assert.equal(p.esm_class & 0x40, 0x40);
    assert.deepEqual([...udhs[i]].slice(0, 2), [0x00, 0x03]);
    assert.equal(udhs[i][3], 4);
    assert.equal(udhs[i][4], i + 1);
    assert.equal(udhs[i][2], udhs[0][2]);
    assert.ok(String(p.short_message.message).length <= 153);
  }
});
await check('exactly 160 plain characters stays one message; 161 becomes two', async () => {
  a.got = [];
  let msg = 'x'.repeat(160);
  assert.equal((await post(ev(40, { message: msg, body: msg }))).status, 200);
  assert.equal(a.got.length, 1); assert.equal(textOf(a.got), msg);
  a.got = []; msg = 'x'.repeat(161);
  assert.equal((await post(ev(41, { message: msg, body: msg }))).status, 200);
  assert.equal(a.got.length, 2); assert.equal(textOf(a.got), msg);
});
await check('70 emoji-type characters stays one message; 71 becomes two', async () => {
  a.got = [];
  let msg = 'п'.repeat(70);
  assert.equal((await post(ev(42, { message: msg, body: msg }))).status, 200);
  assert.equal(a.got.length, 1); assert.equal(textOf(a.got), msg); assert.equal(a.got[0].data_coding, 8);
  a.got = []; msg = 'п'.repeat(71);
  assert.equal((await post(ev(43, { message: msg, body: msg }))).status, 200);
  assert.equal(a.got.length, 2); assert.equal(textOf(a.got), msg);
});
await check('several connections for one account still get ONE copy', async () => {
  const a2 = await bind('OTXT08'); const a3 = await bind('OTXT08');
  a.got = [];
  assert.equal((await post(ev(44))).status, 200);
  assert.equal(a.got.length + a2.got.length + a3.got.length, 1);
  a2.close(); a3.close(); await new Promise((r) => setTimeout(r, 300));
});
await check('empty reply is still delivered', async () => {
  a.got = [];
  assert.equal((await post(ev(45, { message: '', body: '' }))).status, 200);
  assert.equal(a.got.length, 1);
});
await check('long emoji reply arrives intact', async () => {
  a.got = [];
  const msg = 'Okay 👍 thanks so much! '.repeat(20).trim();
  const r = await post(ev(5, { message: msg, body: msg }));
  assert.equal(r.status, 200);
  assert.equal(textOf(a.got), msg);
});
await check('customer does not confirm -> retryable 503', async () => {
  a.got = []; a.mode = 'silent';
  const r = await post(ev(6));
  assert.equal(r.status, 503);
  assert.equal(r.body.retryable, true);
  assert.equal(a.got.length, 1);
  a.mode = 'ack';
});
await check('customer refuses -> retryable 503', async () => {
  a.got = []; a.mode = 'refuse';
  const r = await post(ev(7));
  assert.equal(r.status, 503);
  a.mode = 'ack';
});
await check('retry of the same reply after a miss is delivered', async () => {
  a.got = [];
  const r = await post(ev(6));
  assert.equal(r.status, 200);
  assert.equal(a.got.length, 1);
});
await check('no connection for that account -> retryable 503, nobody else gets it', async () => {
  b.got = [];
  a.close(); await new Promise((r) => setTimeout(r, 300));
  const r = await post(ev(8));
  assert.equal(r.status, 503);
  assert.equal(r.body.retryable, true);
  assert.equal(b.got.length, 0);
});
await check('no account hint and no mapping -> not reported as delivered', async () => {
  b.got = [];
  const r = await post(ev(9, { smpp_system_id_hint: undefined }));
  assert.equal(r.status, 503);
  assert.equal(b.got.length, 0);
});
await check('unknown account hint is never routed to another bind', async () => {
  b.got = [];
  const r = await post(ev(10, { smpp_system_id_hint: 'NOPE' }));
  assert.equal(r.status, 503);
  assert.equal(b.got.length, 0);
});

b.close(); child.kill('SIGKILL'); api.close();
console.log(failed ? `\n${failed} FAILED` : '\nall passed');
process.exit(failed ? 1 : 0);

// Real SMPP bind: a 2-part MMD transit text is held and replayed under a new
// backend ID (as on Nov 25, 5:29 AM ET), so its receipt is resolved from the
// saved map, not memory. Both part IDs must get the receipt.
import http from 'node:http';
import { spawn } from 'node:child_process';
import assert from 'node:assert/strict';
import smpp from 'smpp';
const requests = []; const maps = [];
const api = http.createServer(async (req, res) => {
  let body = ''; for await (const c of req) body += c;
  if (req.url === '/api-send-sms') {
    requests.push({ headers: req.headers, body: JSON.parse(body) });
    res.writeHead(202, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({ data: { id: 'queue-row-1' } }));
  }
  if (req.url.startsWith('/smpp-message-map') && req.method === 'POST') { maps.push(JSON.parse(body)); return res.end('{"stored":1}'); }
  res.writeHead(404).end('{}');
});
await new Promise((r) => api.listen(18092, '127.0.0.1', r));
const env = { ...process.env, SMPP_ACCOUNTS: JSON.stringify([{ system_id: 'OTXT28', password: 'testonly', api_key: 'otxt_test' }]), GATEWAY_WEBHOOK_TOKEN: 'test-only', OPENTXT_API_BASE_URL: 'http://127.0.0.1:18092', SMPP_PORT: '12785', PORT: '18093', SUBMIT_ACK_MS: '100', QUEUED_SYSTEMS: 'none' };
const child = spawn(process.execPath, ['src/index.js'], { cwd: new URL('..', import.meta.url), env, stdio: ['ignore', 'pipe', 'pipe'] });
let logs = ''; child.stdout.on('data', (x) => (logs += x)); child.stderr.on('data', (x) => (logs += x));
const stop = (code) => { child.kill('SIGKILL'); api.close(); process.exit(code); };
setTimeout(() => { console.log('timeout', logs.slice(-2000)); stop(1); }, 30000).unref();
await new Promise((resolve, reject) => { let n = 0; const t = setInterval(() => { if (logs.includes('listening on :12785')) { clearInterval(t); resolve(); } else if (++n > 100) { clearInterval(t); reject(Error('gateway start failed')); } }, 50); });
try {
  const session = smpp.connect('smpp://127.0.0.1:12785');
  await new Promise((ok, no) => session.bind_transceiver({ system_id: 'OTXT28', password: 'testonly' }, (p) => (p.command_status ? no(Error('bind')) : ok())));
  const receipts = [];
  session.on('deliver_sm', (p) => { receipts.push(String(p.receipted_message_id || '')); session.send(p.response()); });
  const part = (seq, text) => new Promise((r) => session.submit_sm({ destination_addr: '16625903987', source_addr: 'zelda', registered_delivery: 1, short_message: text, sar_msg_ref_num: 31, sar_total_segments: 2, sar_segment_seqnum: seq }, r));
  const [a, b] = await Promise.all([part(1, 'Hi Kaelin, Laura here '), part(2, 'from Skyrich')]);
  assert.equal(a.command_status, 0); assert.equal(b.command_status, 0);
  assert.notEqual(a.message_id, b.message_id);
  const ids = [a.message_id, b.message_id];
  await new Promise((r) => setTimeout(r, 600));
  const main = requests[0].headers['idempotency-key'].split('_').pop();
  const other = ids.find((x) => x !== main);
  assert.equal(requests[0].headers['x-otxt-smpp-extra-ids'], other, 'backend gets the other part ID at submit');
  const mapRow = maps.flatMap((m) => m.entries).find((e) => e.smpp_message_id === main);
  assert.deepEqual(mapRow?.extra_smpp_message_ids, [other], 'durable map row carries the other part ID');
  // Receipt for the replayed text: a backend ID the gateway never saw, map supplied by the backend.
  const res = await fetch('http://127.0.0.1:18093/webhook/test-only', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ id: 'replayed-log-id', event_type: 'failed', charged: true, smpp_system_id_hint: 'OTXT28', smpp_map: { ...mapRow, system_id: 'OTXT28' } }) });
  assert.equal(res.status, 200);
  await new Promise((r) => setTimeout(r, 300));
  assert.deepEqual([...receipts].sort(), [...ids].sort(), 'both part IDs got the final receipt');
  console.log('PASS: held/replayed 2-part text sends its receipt to both part IDs over a real bind');
  stop(0);
} catch (e) { console.error(e); stop(1); }

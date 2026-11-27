import { config } from './config.js';
import { extraIdsHeader } from './part-ids.js';
import { createBlockCache } from './number-block.js';

export const blockCache = createBlockCache({
  ttlMs: config.blockCacheTtlMs,
  fetchBlock: async (apiKey) => {
    const res = await fetch(`${config.apiBaseUrl}/smpp-number-block?n=2`, { headers: { Authorization: `Bearer ${apiKey}`, ...regionHeaders() }, signal: AbortSignal.timeout(2000) });
    if (!res.ok) throw new Error(`block HTTP ${res.status}`);
    return res.json();
  },
});

// Supabase edge-region pinning + visibility (exposed on /health; no secrets).
const regionHeaders = () => (config.functionRegion && config.functionRegion !== 'off' ? { 'x-region': config.functionRegion } : {});
const edgeRegionsSeen = {};
function noteEdgeRegion(res) {
  const r = res?.headers?.get?.('x-sb-edge-region');
  if (r) edgeRegionsSeen[r] = (edgeRegionsSeen[r] || 0) + 1;
}
export const edgeRegionStats = () => ({ pinned: config.functionRegion || null, seen: { ...edgeRegionsSeen } });

// Sends one message through the OpenTxt HTTP API.
// Returns { ok, id, error }.
export async function sendSms({ apiKey, to, message, idempotencyKey, strictSubmit = false, receivedAt, sourceAddr, registeredDelivery, sessionId, deadlineAt, extraSmppIds, systemId, noBatch = false }) {
  const url = `${config.apiBaseUrl}/api-send-sms`;
  const headers = {
    Authorization: `Bearer ${apiKey}`,
    'Content-Type': 'application/json',
    'x-otxt-via': 'smpp',
    ...regionHeaders(),
    ...(strictSubmit ? { 'x-otxt-no-queue': '1' } : {}),
    // The backend never admits a text after its deadline counted from here, and
    // records this message ID itself so the receipt survives a timed-out call.
    ...(receivedAt ? { 'x-otxt-submit-received-at': String(receivedAt) } : {}),
    ...(sourceAddr ? { 'x-otxt-smpp-source': String(sourceAddr) } : {}),
    ...(registeredDelivery !== undefined ? { 'x-otxt-smpp-registered': String(Number(registeredDelivery) || 0) } : {}),
    ...(sessionId ? { 'x-otxt-smpp-session': String(sessionId) } : {}),
    // Other part IDs of a joined long text, saved with the backend's own map row.
    ...(extraIdsHeader(extraSmppIds) ? { 'x-otxt-smpp-extra-ids': extraIdsHeader(extraSmppIds) } : {}),
  };
  if (idempotencyKey) headers['Idempotency-Key'] = idempotencyKey;

  // 44a number-block cache: OFF unless this login is listed in BLOCK_CACHE_SYSTEMS.
  const useBlock = !!systemId && config.blockCacheSystems.includes(String(systemId).toLowerCase());
  // 52a: send the whole ready block; the backend picks inside it on its chosen registration.
  const prepickBlock = useBlock ? blockCache.takeBlock(apiKey) : null;
  if (prepickBlock) {
    headers['x-otxt-prepick-numbers'] = prepickBlock.join(',');
    headers['x-otxt-prepick-number'] = prepickBlock[0]; // older backend: single hint
  }

  // Round 38b batched accept: OFF unless this login is listed in ACCEPT_BATCH_SYSTEMS
  // (and the account's own backend switch is ON). Same headers per text.
  if (!noBatch && systemId && config.acceptBatchSystems.includes(String(systemId).toLowerCase())) {
    if (deadlineAt && Date.now() >= deadlineAt) return { ok: false, error: { code: 'submit_deadline', message: 'Submission deadline expired' } };
    const r = await enqueueBatched(apiKey, headers, JSON.stringify({ to, message }), deadlineAt);
    if (r) return r;
    // The whole group failed to reach the backend: same one retry as the single
    // path, under the same idempotency key, so nothing is sent or charged twice.
    if (deadlineAt) return { ok: false, error: { code: 'network_error', message: 'batch transport failed' } };
    return sendSms({ apiKey, to, message, idempotencyKey, strictSubmit, receivedAt, sourceAddr, registeredDelivery, sessionId, deadlineAt, extraSmppIds, systemId, noBatch: true });
  }

  // Bounded wait so a stuck backend call can never hold a message forever.
  // A timed-out call is retried once with the same idempotency key, so it can
  // never be sent or charged twice.
  const attempts = deadlineAt ? 1 : 2;
  if (deadlineAt && Date.now() >= deadlineAt) return { ok: false, error: { code: 'submit_deadline', message: 'Submission deadline expired' } };
  let res;
  for (let attempt = 0; attempt < attempts; attempt++) {
    try {
      res = await fetch(url, {
        method: 'POST',
        headers,
        body: JSON.stringify({ to, message }),
        signal: AbortSignal.timeout(deadlineAt ? Math.max(1, Math.min(config.sendTimeoutMs, deadlineAt - Date.now())) : config.sendTimeoutMs),
      });
      noteEdgeRegion(res);
      break;
    } catch (e) {
      if (attempt === attempts - 1) return { ok: false, error: { code: 'network_error', message: e.message } };
    }
  }

  let body = {};
  try {
    body = await res.json();
  } catch {
    /* non-JSON error page */
  }

  if (!res.ok) {
    return {
      ok: false,
      status: res.status,
      error: body?.error || { code: 'http_error', message: `HTTP ${res.status}` },
    };
  }
  const usedFrom = body?.from || body?.data?.from;
  if (prepickBlock && usedFrom) blockCache.used(apiKey, usedFrom);
  return { ok: true, id: body?.id || body?.data?.id, raw: body };
}

// ---------------------------------------------------------------------------
// Durable message-id correlation map
// ---------------------------------------------------------------------------
// The in-memory messageIndex is wiped on every restart/redeploy, which orphans
// any message still awaiting a delivery receipt. These helpers mirror the map
// into OpenTxt so a restart no longer destroys correlation.

/** Fire-and-forget persist of one or more mappings. Never throws. */
export async function storeMessageMap({ apiKey, systemId, entries }) {
  if (!Array.isArray(entries) || entries.length === 0) return { ok: false };
  try {
    const res = await fetch(`${config.apiBaseUrl}/smpp-message-map`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${apiKey}`,
        'Content-Type': 'application/json',
        ...regionHeaders(),
      },
      body: JSON.stringify({ system_id: systemId, entries }),
    });
    if (!res.ok) {
      const text = await res.text().catch(() => '');
      return { ok: false, status: res.status, error: text.slice(0, 200) };
    }
    return { ok: true };
  } catch (e) {
    return { ok: false, error: e?.message };
  }
}

/**
 * Look a mapping back up after a restart.
 * Accepts one of { requestId, smppMessageId, supplierMessageId }.
 * Returns the stored row or null.
 */
export async function lookupMessageMap({ apiKey, requestId, smppMessageId, supplierMessageId }) {
  const params = new URLSearchParams();
  if (requestId) params.set('request_id', requestId);
  else if (smppMessageId) params.set('smpp_message_id', smppMessageId);
  else if (supplierMessageId) params.set('supplier_message_id', supplierMessageId);
  else return null;

  try {
    const res = await fetch(`${config.apiBaseUrl}/smpp-message-map?${params}`, {
      headers: { Authorization: `Bearer ${apiKey}`, ...regionHeaders() },
    });
    if (!res.ok) return null;
    const body = await res.json().catch(() => null);
    if (!body?.found) return null;
    return body;
  } catch {
    return null;
  }
}

// ---------------------------------------------------------------------------
// Batched accept transport (Round 38b)
// ---------------------------------------------------------------------------
const batchQueues = new Map();
export const batchStats = { groups: 0, texts: 0, failures: 0 };

function parseResult(status, body) {
  let parsed = {};
  try { parsed = JSON.parse(body); } catch { /* non-JSON */ }
  if (status < 200 || status >= 300) return { ok: false, status, error: parsed?.error || { code: 'http_error', message: `HTTP ${status}` } };
  return { ok: true, id: parsed?.id || parsed?.data?.id, raw: parsed };
}

function enqueueBatched(apiKey, headers, body, deadlineAt) {
  return new Promise((resolve) => {
    let q = batchQueues.get(apiKey);
    if (!q) { q = { items: [], timer: null }; batchQueues.set(apiKey, q); }
    const h = { ...headers };
    delete h.Authorization; delete h['Content-Type'];
    q.items.push({ headers: h, body, deadlineAt, resolve });
    if (q.items.length >= config.acceptBatchMax) flushBatch(apiKey);
    else if (!q.timer) q.timer = setTimeout(() => flushBatch(apiKey), config.acceptBatchWindowMs);
  });
}

async function flushBatch(apiKey) {
  const q = batchQueues.get(apiKey);
  if (!q || !q.items.length) return;
  if (q.timer) { clearTimeout(q.timer); q.timer = null; }
  const group = q.items.splice(0, config.acceptBatchMax);
  if (q.items.length) q.timer = setTimeout(() => flushBatch(apiKey), 0);
  batchStats.groups++; batchStats.texts += group.length;
  const deadlines = group.map((g) => g.deadlineAt).filter(Boolean);
  const timeout = deadlines.length ? Math.max(1, Math.min(config.sendTimeoutMs, Math.min(...deadlines) - Date.now())) : config.sendTimeoutMs;
  try {
    const res = await fetch(`${config.apiBaseUrl}/api-send-sms`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${apiKey}`, 'Content-Type': 'application/json', 'x-otxt-accept-batch': '1', 'x-otxt-via': 'smpp', ...regionHeaders() },
      body: JSON.stringify({ items: group.map((g) => ({ headers: g.headers, body: g.body })) }),
      signal: AbortSignal.timeout(timeout),
    });
    noteEdgeRegion(res);
    const out = await res.json().catch(() => null);
    if (!res.ok || !Array.isArray(out?.results) || out.results.length !== group.length) throw new Error(`batch HTTP ${res.status}`);
    group.forEach((g, i) => g.resolve(parseResult(out.results[i].status, out.results[i].body)));
  } catch {
    batchStats.failures++;
    group.forEach((g) => g.resolve(null));
  }
}

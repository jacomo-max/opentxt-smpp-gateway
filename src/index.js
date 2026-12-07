import { blockCache } from './opentxt-client.js';
import { receiptFieldsFor } from './receipt-categories.js';
import { refusalStatusFor, rejectCodeFor, rejectStatFor, errField, networkErrorTlv, reasonCodeFor, reasonErrField } from './receipt-codes.js';
import http from 'node:http';
import crypto from 'node:crypto';
import smpp from 'smpp';
import { config } from './config.js';
import fs from 'node:fs';
import { strictSubmitFor, submitFailureStatus, queuedSubmitFor, transitDeadlineFor } from './submit-policy.js';
import { RateLimiter } from './rate-limiter.js';
import { sendSms, storeMessageMap, lookupMessageMap, edgeRegionStats, batchStats } from './opentxt-client.js';
import { RecipientGuard, REFUSAL } from './recipient-guard.js';
import { SubmitQueue } from './submit-queue.js';
import { entryFromMap, receiptIdsFor, normalizeExtraIds } from './part-ids.js';
import { accountControl } from './account-control.js';
import * as stageTimings from './stage-timings.js';

const log = (...a) => console.log(new Date().toISOString(), ...a);

// ---------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------
// systemId -> { account, limiter, inFlight, sessions: Set<session> }
// One ESME may hold several sessions at once (e.g. a transmitter for submits
// plus a separate receiver worker for delivery receipts), so we keep every
// live session per system_id instead of a single slot.
const binds = new Map();
// opentxt message id -> { systemId, smppMessageId, to, from }
const messageIndex = new Map();
const MESSAGE_TTL_MS = 1000 * 60 * 60 * 24; // keep 24h so late DLRs still map

function rememberMessage(openTxtId, entry) {
  messageIndex.set(openTxtId, { ...entry, at: Date.now() });
  queueDurableMap(openTxtId, entry);
}

// ---------------------------------------------------------------------------
// Durable correlation map (survives restarts)
// ---------------------------------------------------------------------------
// messageIndex above lives in RAM, so a redeploy orphans every message still
// awaiting a receipt. We mirror each mapping into OpenTxt, batched so a 250/s
// submit rate doesn't turn into 250 extra HTTP calls per second.
const MAP_FLUSH_MS = 250;
const MAP_FLUSH_MAX = 200;
const mapQueues = new Map(); // systemId -> { apiKey, rows: [], timer }

function queueDurableMap(openTxtId, entry) {
  if (!entry?.systemId || !entry?.apiKey) return;
  let q = mapQueues.get(entry.systemId);
  if (!q) {
    q = { apiKey: entry.apiKey, rows: [], timer: null, flushing: false };
    mapQueues.set(entry.systemId, q);
  }
  q.apiKey = entry.apiKey;
  q.rows.push({
    smpp_message_id: entry.smppMessageId,
    supplier_message_id: entry.supplierMessageId || null,
    request_id: entry.requestId || openTxtId,
    to_phone: entry.to,
    source_addr: entry.sourceAddr || null,
    submit_session_id: entry.submitSessionId || null,
    registered_delivery: entry.registeredDelivery ?? 0,
    // Long texts: every other part's ID, so its receipt survives restarts and replays.
    ...(normalizeExtraIds(entry.extraSmppIds, entry.smppMessageId).length
      ? { extra_smpp_message_ids: normalizeExtraIds(entry.extraSmppIds, entry.smppMessageId) } : {}),
  });
  if (q.rows.length >= MAP_FLUSH_MAX) return flushDurableMap(entry.systemId);
  if (!q.timer) {
    q.timer = setTimeout(() => flushDurableMap(entry.systemId), MAP_FLUSH_MS);
    q.timer.unref?.();
  }
}

async function flushDurableMap(systemId) {
  const q = mapQueues.get(systemId);
  if (!q || q.flushing) return;
  if (q.timer) {
    clearTimeout(q.timer);
    q.timer = null;
  }
  const entries = q.rows.splice(0, MAP_FLUSH_MAX);
  if (entries.length === 0) return;
  q.flushing = true;
  const res = await storeMessageMap({ apiKey: q.apiKey, systemId, entries });
  q.flushing = false;
  if (!res.ok) {
    // Never discard correlation rows: without them a restart permanently loses
    // the DLR. Put this batch back ahead of newer rows and retry shortly.
    q.rows.unshift(...entries);
    log(`[map] persist failed for ${systemId}: ${res.status || ''} ${res.error || ''}; retrying`);
    q.timer = setTimeout(() => flushDurableMap(systemId), 1000);
    q.timer.unref?.();
    return;
  }
  if (q.rows.length > 0) flushDurableMap(systemId);
}

/**
 * Resolve a webhook event to a bind entry. Falls back to the durable map when
 * the in-memory index has been wiped by a restart.
 */
// Receipts for messages submitted before the durable map existed (or older than
// its retention) will never resolve. Remember those misses briefly so a backlog
// of unresolvable receipts can't turn into a lookup call per bind per receipt.
const MISS_TTL_MS = 10 * 60 * 1000;
const missCache = new Map(); // openTxtId -> timestamp
setInterval(() => {
  const cutoff = Date.now() - MISS_TTL_MS;
  for (const [k, t] of missCache) if (t < cutoff) missCache.delete(k);
}, 60_000).unref();

async function resolveEntry(openTxtId, systemIdHint = null, providedMap = null) {
  if (!openTxtId) return null;
  const known = messageIndex.get(openTxtId);
  if (known) return known;
  // The backend batch-reads the durable map and sends the mapping along with
  // the receipt, so backlog receipts need no per-message lookup call. Only
  // trusted for an account that is bound here (webhook path is token-gated).
  if (providedMap?.smpp_message_id && providedMap.system_id && binds.has(String(providedMap.system_id))) {
    const systemId = String(providedMap.system_id);
    const state = binds.get(systemId);
    const entry = entryFromMap(providedMap, systemId, state.account.apiKey);
    messageIndex.set(openTxtId, entry);
    return entry;
  }
  const missedAt = missCache.get(openTxtId);
  if (missedAt && Date.now() - missedAt < MISS_TTL_MS) return null;
  // We don't know which account owns the message, so ask each bound account.
  // Binds are few (one per customer), and each key can only read its own rows.
  // A private webhook hint narrows the lookup to the owning account.
  // It grants no access: lookupMessageMap still authenticates that account key.
  // Missing hints retain legacy behavior for existing callers.
  const hinted = systemIdHint && binds.get(String(systemIdHint));
  const candidates = hinted ? [[String(systemIdHint), hinted]] : [...binds.entries()];
  for (const [systemId, state] of candidates) {
    const row = await lookupMessageMap({ apiKey: state.account.apiKey, requestId: openTxtId });
    if (!row) continue;
    const entry = entryFromMap(row, systemId, state.account.apiKey);
    messageIndex.set(openTxtId, entry);
    log(`[map] recovered mapping for ${openTxtId} from durable store (${systemId})`);
    return entry;
  }
  missCache.set(openTxtId, Date.now());
  return null;
}

setInterval(() => {
  const cutoff = Date.now() - MESSAGE_TTL_MS;
  for (const [k, v] of messageIndex) if (v.at < cutoff) messageIndex.delete(k);
}, 60_000).unref();

// SMPP message_id must be a short opaque string; we hand the customer a hex id
// and keep the mapping to the OpenTxt UUID in memory.
// Waiting parts of long texts, keyed by account|from|to|ref|total.
const partGroups = new Map();
const PART_WAIT_MS = 60_000;
const STRICT_PART_WAIT_MS = 20_000;
function expirePartGroup(key) {
  const g = partGroups.get(key);
  if (!g) return;
  partGroups.delete(key);
  if (g.pendingResponses) {
    for (const item of g.pendingResponses) {
      try { item.session.send(item.pdu.response({ command_status: smpp.ESME_RSUBMITFAIL })); } catch {}
    }
    return;
  }
  // Never send a text with missing pieces; tell the customer it failed.
  log(`[smpp] ${g.systemId} long text incomplete after ${PART_WAIT_MS / 1000}s (${g.parts.size} parts), rejecting`);
  if (g.registeredDelivery & 1) {
    sendDeliveryReceipt({ ...g, smppMessageId: g.ids[0], extraSmppIds: g.ids.slice(1) }, 'REJECTD', '001').catch(() => {});
  }
}

function shortId() {
  return crypto.randomBytes(8).toString('hex').toUpperCase();
}

function getState(systemId, account) {
  let state = binds.get(systemId);
  if (!state) {
    state = {
      account,
      limiter: new RateLimiter(account.tps),
      inFlight: 0,
      sessions: new Set(),
    };
    binds.set(systemId, state);
  }
  return state;
}

/** Sessions that are allowed to receive deliver_sm (rx + trx binds). */
function receiveSessions(systemId) {
  const state = binds.get(systemId);
  if (!state) return [];
  return [...state.sessions].filter((s) => s.otxtCanReceive);
}

/**
 * Pick exactly ONE session to hand a deliver_sm to.
 *
 * An ESME that holds several trx sessions for throughput must still receive a
 * single receipt per message — fanning the same DLR out to every open session
 * made customers see 2-3 duplicate receipts for one submit and broke their
 * reconciliation. Prefer the session that submitted the message (still bound
 * and receive-capable), otherwise round-robin so load spreads evenly.
 */
function pickReceiveSession(systemId, preferred, preferredSessionId) {
  const targets = receiveSessions(systemId);
  if (targets.length === 0) return null;
  if (preferred && targets.includes(preferred)) return preferred;
  if (preferredSessionId) {
    const restored = targets.find((target) => target.otxtSessionId === preferredSessionId);
    if (restored) return restored;
  }
  const state = binds.get(systemId);
  state.rrCursor = ((state.rrCursor ?? 0) + 1) % targets.length;
  return targets[state.rrCursor];
}

// ---------------------------------------------------------------------------
// Helpers: SMPP payload decoding
// ---------------------------------------------------------------------------
const DATA_CODING_LABELS = new Map([
  [0, 'smsc-default/gsm7'],
  [1, 'ia5/ascii'],
  [3, 'latin1'],
  [8, 'ucs2'],
]);

function dataCodingLabel(raw) {
  const dataCoding = Number(raw || 0);
  return DATA_CODING_LABELS.get(dataCoding) || `vendor-specific-${dataCoding}`;
}

function decodeUcs2Be(buf) {
  let text = '';
  for (let i = 0; i + 1 < buf.length; i += 2) {
    text += String.fromCharCode(buf.readUInt16BE(i));
  }
  return text;
}

function stripUdhIfPresent(buf, pdu) {
  const hasUdh = (Number(pdu.esm_class || 0) & 0x40) === 0x40;
  if (!hasUdh || buf.length === 0) return buf;
  const udhLength = Number(buf[0]);
  if (!Number.isFinite(udhLength) || udhLength < 0 || udhLength + 1 > buf.length) return buf;
  return buf.subarray(udhLength + 1);
}

// Concatenated (long) texts: read the part reference from the UDH (IE 0x00 /
// 0x08) or the sar_* TLVs. Returns { ref, total, seq } or null.
export function concatInfo(pdu, buf) {
  if (pdu.sar_msg_ref_num != null && Number(pdu.sar_total_segments) > 1) {
    return { ref: Number(pdu.sar_msg_ref_num), total: Number(pdu.sar_total_segments), seq: Number(pdu.sar_segment_seqnum) };
  }
  // node-smpp already splits the UDH into information elements [iei, len, ...].
  const ies = pdu.short_message && Array.isArray(pdu.short_message.udh) ? pdu.short_message.udh : null;
  if (ies) {
    for (const ie of ies) {
      if (ie[0] === 0x00 && ie[1] === 3) return { ref: ie[2], total: ie[3], seq: ie[4] };
      if (ie[0] === 0x08 && ie[1] === 4) return { ref: (ie[2] << 8) | ie[3], total: ie[4], seq: ie[5] };
    }
    return null;
  }
  const hasUdh = (Number(pdu.esm_class || 0) & 0x40) === 0x40;
  if (!hasUdh || !buf || buf.length < 2) return null;
  const udhl = buf[0];
  let i = 1;
  while (i + 1 < udhl + 1 && i + 1 < buf.length) {
    const iei = buf[i];
    const len = buf[i + 1];
    if (iei === 0x00 && len === 3) return { ref: buf[i + 2], total: buf[i + 3], seq: buf[i + 4] };
    if (iei === 0x08 && len === 4) return { ref: (buf[i + 2] << 8) | buf[i + 3], total: buf[i + 4], seq: buf[i + 5] };
    i += 2 + len;
  }
  return null;
}

function shortMessageBuffer(pdu) {
  const sm = pdu.short_message;
  if (sm == null) return null;
  if (Buffer.isBuffer(sm)) return sm;
  if (typeof sm === 'object') {
    if (Buffer.isBuffer(sm.message)) return sm.message;
    if (typeof sm.message === 'string') return Buffer.from(sm.message, 'utf8');
  }
  return null;
}

function decodeShortMessage(pdu) {
  // node-smpp gives us either a string (already decoded), an object, or a Buffer.
  const sm = pdu.short_message;
  if (sm == null) return '';
  if (typeof sm === 'string') return sm;
  if (typeof sm === 'object' && typeof sm.message === 'string') return sm.message;

  const rawBuffer = shortMessageBuffer(pdu);
  if (rawBuffer) {
    const payload = stripUdhIfPresent(rawBuffer, pdu);
    const dataCoding = Number(pdu.data_coding || 0);
    if (dataCoding === 8) return decodeUcs2Be(payload);
    // Accept common SMPP text codings plus provider-specific text defaults.
    // Previously customers using Latin-1/vendor DCS could see confusing data-coding errors.
    return payload.toString(dataCoding === 1 ? 'ascii' : 'latin1');
  }
  return String(sm);
}

function e164(raw) {
  const digits = String(raw || '').replace(/\D/g, '');
  if (!digits) return null;
  if (digits.length === 10) return `+1${digits}`;
  if (digits.length === 11 && digits.startsWith('1')) return `+${digits}`;
  return `+${digits}`;
}

// ---------------------------------------------------------------------------
// Hybrid queue: local refusal lists + durable send queue
// ---------------------------------------------------------------------------
const recipientGuard = new RecipientGuard({
  apiBaseUrl: config.feedBaseUrl,
  headers: {
    'x-otxt-gateway-token': config.webhookToken,
    ...(config.functionRegion && config.functionRegion !== 'off' ? { 'x-region': config.functionRegion } : {}),
  },
  deltaMs: config.guardDeltaMs,
  staleMs: config.guardStaleMs,
  fullRefreshMs: config.guardFullRefreshMs,
  log,
});
for (const account of config.accounts.values()) {
  if (queuedSubmitFor(account.systemId, config.queuedSystems)) recipientGuard.addAccount(account.systemId, account.apiKey);
}

// A queue that would not survive a redeploy must never acknowledge texts.
function durableQueueDir() {
  if (config.queuedSystems.length === 0) return null;
  try {
    const root = config.queueDir.startsWith('/data') ? '/data' : config.queueDir;
    if (!config.queueAllowEphemeral && !fs.existsSync(root)) {
      log(`[queue] ${root} not mounted (add a Railway volume at /data); queued mode disabled, strict behaviour kept`);
      return null;
    }
    fs.mkdirSync(config.queueDir, { recursive: true });
    fs.accessSync(config.queueDir, fs.constants.W_OK);
    return config.queueDir;
  } catch (e) {
    log(`[queue] ${config.queueDir} not writable (${e?.message || e}); queued mode disabled`);
    return null;
  }
}

const QUEUE_DIR = durableQueueDir();
const submitQueue = QUEUE_DIR
  ? new SubmitQueue({ dir: QUEUE_DIR, handler: deliverQueued, log, maxConcurrency: config.queueMaxConcurrency, maxPending: config.queueMaxPending })
  : null;

function queuedReady(systemId) {
  return Boolean(
    submitQueue &&
      queuedSubmitFor(systemId, config.queuedSystems) &&
      recipientGuard.ready(systemId) &&
      submitQueue.canAccept(),
  );
}

const localRefusals = {}; // systemId -> { dnc, opted_out, suppressed, link_dropped }
function noteLocalRefusal(state, kind) {
  const r = (localRefusals[state.account.systemId] ||= { dnc: 0, opted_out: 0, suppressed: 0, link_dropped: 0 });
  r[kind] += 1;
}

const retryDelay = (attempts) => Math.min(30_000, 1000 * 2 ** Math.min(attempts, 5));

async function deliverQueued(item) {
  const account = config.accounts.get(item.systemId);
  const entry = {
    systemId: item.systemId,
    smppMessageId: item.id,
    extraSmppIds: item.extraSmppIds || [],
    to: item.to,
    registeredDelivery: item.registeredDelivery,
    sourceAddr: item.sourceAddr,
    apiKey: account?.apiKey,
    session: null,
    submitSessionId: item.submitSessionId,
  };
  const age = Date.now() - item.receivedAt;
  // A final outcome already decided; only the REJECTD receipt is still owed.
  if (item.final) return closeWithReceipt(item, entry, age);
  if (!account) {
    item.final = 'account removed';
    return closeWithReceipt(item, entry, age);
  }
  if (age > config.queueMaxAgeMs) {
    item.final = `not sent within ${Math.round(config.queueMaxAgeMs / 60000)} min`;
    return closeWithReceipt(item, entry, age);
  }
  const t0 = Date.now();
  const result = await sendSms({
    apiKey: account.apiKey,
    strictSubmit: false,
    to: item.to,
    message: item.message,
    idempotencyKey: `smpp_${item.systemId}_${item.id}`,
    // The backend's response window starts when we hand it the text, not when
    // the customer submitted it (the queue wait is ours, not the backend's).
    receivedAt: t0,
    sourceAddr: item.sourceAddr,
    registeredDelivery: item.registeredDelivery,
    sessionId: item.submitSessionId,
    extraSmppIds: entry.extraSmppIds,
    systemId: item.systemId,
  });
  if (result.ok) {
    rememberMessage(result.id, {
      ...entry,
      supplierMessageId: result.raw?.supplier_message_id || result.raw?.data?.supplier_message_id || null,
      requestId: result.id,
    });
    return {};
  }
  const status = Number(result.status || 0);
  const retryable = result.error?.code === 'network_error' || status >= 500 || status === 429 || status === 402 || status === 408;
  if (retryable) {
    // The backend may have admitted it before we stopped waiting.
    const admitted = await lookupMessageMap({ apiKey: account.apiKey, smppMessageId: item.id }).catch(() => null);
    if (admitted?.request_id) {
      rememberMessage(admitted.request_id, { ...entry, requestId: admitted.request_id });
      return {};
    }
    return { retryInMs: retryDelay(item.attempts) };
  }
  item.final = `${result.error?.code || status} ${result.error?.message || ''}`.trim();
  return closeWithReceipt(item, entry, age);
}

async function closeWithReceipt(item, entry, age) {
  if (!item.finalLogged) {
    log(`[queue] ${item.systemId} ${item.id} not sent: ${item.final}; REJECTD receipt`);
    item.finalLogged = true;
  }
  if (!(item.registeredDelivery & 1)) return {};
  const ok = await sendDeliveryReceipt(entry, 'REJECTD', '001').catch(() => false);
  // Customer disconnected: keep trying to hand over the receipt for up to an hour.
  if (!ok && age < config.queueMaxAgeMs + 3600_000) return { retryInMs: 15_000 };
  return {};
}

// ---------------------------------------------------------------------------
// SMPP server
// ---------------------------------------------------------------------------
const server = smpp.createServer({ debug: config.logLevel === 'debug' }, (session) => {
  let bound = null;

  session.on('error', (err) => log('[smpp] session error', err?.message));

  session.on('close', () => {
    if (!bound) return;
    const state = binds.get(bound.systemId);
    if (!state) return;
    state.sessions.delete(session);
    log(`[smpp] ${bound.systemId} session closed (${state.sessions.size} left)`);
    if (state.sessions.size === 0) binds.delete(bound.systemId);
  });

  function handleBind(pdu, mode) {
    const systemId = String(pdu.system_id || '');
    const account = config.accounts.get(systemId);
    if (!account || account.password !== String(pdu.password || '')) {
      log(`[smpp] bind rejected for "${systemId}"`);
      return session.send(pdu.response({ command_status: smpp.ESME_RBINDFAIL }));
    }
    bound = account;
    session.otxtMode = mode;
    // Give parallel binds a stable account-local slot. Clients normally reconnect
    // their workers in the same order, allowing a persisted submit slot to route
    // a delayed receipt back to that worker after a gateway restart.
    const usedSessionIds = new Set([...getState(systemId, account).sessions].map((s) => s.otxtSessionId));
    let sessionOrdinal = 1;
    while (usedSessionIds.has(`${mode}:${sessionOrdinal}`)) sessionOrdinal += 1;
    session.otxtSessionId = `${mode}:${sessionOrdinal}`;
    session.otxtCanReceive = mode !== 'tx'; // rx + trx get deliver_sm
    session.otxtCanSubmit = mode !== 'rx'; // tx + trx may submit
    const state = getState(systemId, account);
    state.sessions.add(session);
    log(`[smpp] ${systemId} bound (${mode}) @ ${account.tps} tps - ${state.sessions.size} session(s)`);
    session.send(pdu.response({ system_id: 'opentxt' }));
  }

  session.on('bind_transceiver', (pdu) => handleBind(pdu, 'trx'));
  session.on('bind_transmitter', (pdu) => handleBind(pdu, 'tx'));
  session.on('bind_receiver', (pdu) => handleBind(pdu, 'rx'));

  session.on('enquire_link', (pdu) => session.send(pdu.response()));
  session.on('unbind', (pdu) => {
    session.send(pdu.response());
    session.close();
  });

  session.on('submit_sm', async (pdu) => {
    if (!bound || !session.otxtCanSubmit) {
      return session.send(pdu.response({ command_status: smpp.ESME_RINVBNDSTS }));
    }
    const state = binds.get(bound.systemId);
    if (!state) {
      return session.send(pdu.response({ command_status: smpp.ESME_RINVBNDSTS }));
    }
    const tr = stageTimings.trace(bound.systemId);
    const to = e164(pdu.destination_addr);
    const message = decodeShortMessage(pdu).trim();
    const dataCoding = Number(pdu.data_coding || 0);
    const dataCodingName = dataCodingLabel(dataCoding);
    const messageBytes = shortMessageBuffer(pdu)?.length || Buffer.byteLength(message, 'utf8');
    if (!to || !message) {
      log(
        `[smpp] ${bound.systemId} invalid submit: to=${pdu.destination_addr || ''} ` +
          `data_coding=${dataCoding}(${dataCodingName}) bytes=${messageBytes}`,
      );
      return session.send(pdu.response({ command_status: smpp.ESME_RINVDSTADR }));
    }
    if (!DATA_CODING_LABELS.has(dataCoding)) {
      log(
        `[smpp] ${bound.systemId} accepting non-standard data_coding=${dataCoding}(${dataCodingName}) ` +
          `as latin1 fallback bytes=${messageBytes}`,
      );
    }

    // Hybrid queue: refuse do-not-contact / STOP / spam-paused recipients (and
    // carrier-dropped links) instantly from the local lists, accept everything
    // else instantly and send it from the durable queue. Falls back to the
    // normal path below whenever the lists are stale or the queue is full.
    const queuedMode = queuedReady(bound.systemId);
    if (queuedMode) {
      const part0 = concatInfo(pdu, shortMessageBuffer(pdu));
      const hit = recipientGuard.check(bound.systemId, to, part0 && part0.total > 1 ? '' : message);
      if (hit) {
        noteLocalRefusal(state, hit);
        return session.send(pdu.response({ command_status: refusalStatusFor(bound.systemId, REFUSAL[hit].status) }));
      }
    } else if (state.inFlight >= (state.account.maxInFlight || config.maxInFlight)) {
      // Backpressure: tell the ESME to slow down instead of silently dropping.
      noteThrottle(state);
      return session.send(pdu.response({ command_status: smpp.ESME_RTHROTTLED }));
    }

    // Long texts arrive as several submit_sm parts. Join them and send ONE
    // text, otherwise the handset gets each part as a separate message.
    const strictSubmit = !queuedMode && strictSubmitFor(bound.systemId);
    let pendingPartResponses = [];
    let extraSmppIds = [];
    let finalMessage = message;
    let transitReceivedAt = Date.now();
    const part = concatInfo(pdu, shortMessageBuffer(pdu));
    if (part && part.total > 1 && part.seq >= 1 && part.seq <= part.total) {
      const key = `${bound.systemId}|${pdu.source_addr || ''}|${to}|${part.ref}|${part.total}`;
      let group = partGroups.get(key);
      if (!group) {
        group = { receivedAt: transitReceivedAt, parts: new Map(), ids: [], registeredDelivery: 0, session, systemId: bound.systemId, to, sourceAddr: String(pdu.source_addr || ''), submitSessionId: session.otxtSessionId };
        if (strictSubmit) group.pendingResponses = [];
        group.timer = setTimeout(() => expirePartGroup(key), strictSubmit ? STRICT_PART_WAIT_MS : PART_WAIT_MS);
        group.timer.unref?.();
        partGroups.set(key, group);
      }
      group.parts.set(part.seq, decodeShortMessage(pdu));
      group.registeredDelivery |= Number(pdu.registered_delivery || 0);
      const partId = shortId();
      group.ids.push(partId);
      if (group.pendingResponses) group.pendingResponses.push({ session, pdu, partId });
      if (group.parts.size < part.total) {
        if (group.pendingResponses) return;
        return session.send(pdu.response({ message_id: partId }));
      }
      transitReceivedAt = group.receivedAt;
      if (group.pendingResponses) pendingPartResponses = group.pendingResponses;
      clearTimeout(group.timer);
      partGroups.delete(key);
      finalMessage = [...group.parts.entries()].sort((a, b) => a[0] - b[0]).map(([, t]) => t).join('').trim();
      extraSmppIds = group.ids.filter((id) => id !== partId);
      pdu.__otxtPartId = partId;
      pdu.__otxtRegistered = group.registeredDelivery;
      log(`[smpp] ${bound.systemId} joined ${part.total}-part text ref=${part.ref}`);
    }

    if (queuedMode) {
      const smppMessageId = pdu.__otxtPartId || shortId();
      try {
        submitQueue.enqueue({
          id: smppMessageId,
          systemId: bound.systemId,
          to,
          message: finalMessage,
          extraSmppIds,
          sourceAddr: String(pdu.source_addr || ''),
          registeredDelivery: Number(pdu.__otxtRegistered ?? pdu.registered_delivery ?? 0),
          submitSessionId: session.otxtSessionId,
          receivedAt: Date.now(),
        });
      } catch (e) {
        // Could not write the journal: never acknowledge a text we might lose.
        log(`[queue] journal write failed for ${bound.systemId}: ${e?.message || e}`);
        return session.send(pdu.response({ command_status: smpp.ESME_RSYSERR }));
      }
      noteAccept(state, 0);
      tr.mark('wire'); tr.span('queued_enqueue_to_wire', 'arrive', 'wire');
      if (pendingPartResponses.length) {
        for (const item of pendingPartResponses) {
          try { item.session.send(item.pdu.response({ message_id: item.partId })); } catch {}
        }
        return;
      }
      return session.send(pdu.response({ message_id: smppMessageId }));
    }

    // Fast acknowledgement: never make the customer wait on our backend.
    // We wait up to SUBMIT_ACK_MS for the real answer (so normal refusals keep
    // their exact SMPP error code). If the backend is slower than that, we
    // acknowledge with our message_id right away and finish in the background;
    // a late refusal is reported to the customer as a REJECTD delivery receipt.
    state.inFlight += 1;
    noteInFlight(state);
    const smppMessageId = pdu.__otxtPartId || shortId();
    const submitEntry = {
      systemId: bound.systemId,
      smppMessageId,
      extraSmppIds,
      to,
      registeredDelivery: Number(pdu.__otxtRegistered ?? pdu.registered_delivery ?? 0),
      sourceAddr: String(pdu.source_addr || ''),
      apiKey: bound.apiKey,
      session,
      submitSessionId: session.otxtSessionId,
    };
    let responded = false;
    const respond = (fields) => {
      if (responded) return;
      responded = true;
      clearTimeout(ackTimer);
      tr.mark('wire'); tr.span('arrive_to_wire', 'arrive', 'wire'); tr.span('db_end_to_wire', 'db_end', 'wire');
      try {
        if (pendingPartResponses.length) {
          for (const item of pendingPartResponses) {
            try { item.session.send(item.pdu.response(fields.command_status ? fields : { ...fields, message_id: item.partId })); } catch {}
          }
        } else {
          session.send(pdu.response(fields));
        }
      } catch (e) {
        log(`[smpp] ${bound.systemId} submit_sm_resp send error: ${e?.message || e}`);
      }
    };
    const startedAt = transitDeadlineFor(bound.systemId, transitReceivedAt) ? transitReceivedAt : Date.now();
    const ackTimer = strictSubmit ? null : setTimeout(() => {
      log(`[smpp] ${bound.systemId} early ack ${smppMessageId} after ${config.submitAckMs}ms (backend slow)`);
      respond({ message_id: smppMessageId });
    }, config.submitAckMs);
    ackTimer?.unref?.();

    try {
      tr.mark('wait_start');
      await state.limiter.take();
      tr.mark('db_start'); tr.span('limiter_wait', 'wait_start', 'db_start'); tr.span('arrive_to_db_start', 'arrive', 'db_start');
      const result = await sendSms({
        apiKey: bound.apiKey,
        strictSubmit,
        to,
        message: finalMessage,
        idempotencyKey: `smpp_${bound.systemId}_${smppMessageId}`,
        receivedAt: startedAt,
        deadlineAt: transitDeadlineFor(bound.systemId, startedAt),
        sourceAddr: submitEntry.sourceAddr,
        registeredDelivery: submitEntry.registeredDelivery,
        sessionId: submitEntry.submitSessionId,
        extraSmppIds: submitEntry.extraSmppIds,
        systemId: bound.systemId,
      });
      tr.mark('db_end'); tr.span('db_call', 'db_start', 'db_end');
      const tookMs = Date.now() - startedAt;
      noteAccept(state, tookMs);
      if (tookMs > 3000) log(`[smpp] ${bound.systemId} slow accept ${smppMessageId} ${tookMs}ms`);

      if (!transitDeadlineFor(bound.systemId, startedAt) && !result.ok && (result.error?.code === 'network_error' || Date.now() - startedAt > 60_000)) {
        // We stopped waiting, but the backend may still have admitted the text.
        // It records this message ID when it does, so ask before saying "failed".
        const admitted = await lookupMessageMap({ apiKey: bound.apiKey, smppMessageId }).catch(() => null);
        if (admitted?.request_id) {
          log(`[smpp] ${bound.systemId} ${smppMessageId} admitted after slow backend; real receipt will follow`);
          rememberMessage(admitted.request_id, { ...submitEntry, requestId: admitted.request_id });
          return respond({ message_id: smppMessageId });
        }
      }
      if (!result.ok) {
        const code = String(result.error?.code || '').toLowerCase();
        const reason = `${code} ${String(result.error?.message || '').toLowerCase()}`;
        // Suppressed / opted-out / DNC destinations are a policy rejection, not
        // a malformed address. Returning ESME_RINVDSTADR (0x0B) here made
        // customers think their number formatting was wrong.
        const suppressed = /dnc|opt.?out|suppress|unsubscrib|blocked|do_not_call/.test(reason);
        const status = submitFailureStatus(result);
        log(
          `[smpp] ${bound.systemId} submit failed: ${result.error?.code} ${result.error?.message}` +
            (suppressed ? ' (suppressed destination)' : '') +
            (responded ? ' (after early ack, sending REJECTD receipt)' : ''),
        );
        if (!responded) return respond({ command_status: status });
        if (submitEntry.registeredDelivery & 1) {
          sendDeliveryReceipt(submitEntry, 'REJECTD', '001').catch(() => {});
        }
        return;
      }

      rememberMessage(result.id, {
        ...submitEntry,
        supplierMessageId: result.raw?.supplier_message_id || result.raw?.data?.supplier_message_id || null,
        requestId: result.id,
      });
      respond({ message_id: smppMessageId });
    } catch (e) {
      log('[smpp] submit_sm error', e?.message);
      if (!responded) respond({ command_status: smpp.ESME_RSUBMITFAIL });
      else if (submitEntry.registeredDelivery & 1) sendDeliveryReceipt(submitEntry, 'REJECTD', '001').catch(() => {});
    } finally {
      clearTimeout(ackTimer);
      state.inFlight -= 1;
    }
  });
});


// ---- Throughput visibility (no secrets): exposed on /health as bind_stats ----
const statsFor = (state) => (state.stats ||= { throttledTotal: 0, throttled: [], acceptMs: [], peak: [], acceptedTotal: 0, lastThrottleLog: 0, throttledSinceLog: 0 });
const trim = (arr, now) => { while (arr.length && now - arr[0][0] > 60_000) arr.shift(); };
function noteThrottle(state) {
  const st = statsFor(state); const now = Date.now();
  st.throttledTotal += 1; st.throttledSinceLog += 1; st.throttled.push([now, 1]); trim(st.throttled, now);
  if (now - st.lastThrottleLog > 10_000) {
    log(`[smpp] ${state.account.systemId} THROTTLED ${st.throttledSinceLog} submit(s) in last ${Math.round((now - (st.lastThrottleLog || now)) / 1000)}s (in-flight ${state.inFlight}/${state.account.maxInFlight || config.maxInFlight})`);
    st.lastThrottleLog = now; st.throttledSinceLog = 0;
  }
}
function noteInFlight(state) {
  const st = statsFor(state); const now = Date.now();
  st.peak.push([now, state.inFlight]); trim(st.peak, now);
  if (st.peak.length > 5000) st.peak.splice(0, st.peak.length - 5000);
}
function noteAccept(state, ms) {
  const st = statsFor(state); const now = Date.now();
  st.acceptedTotal += 1; st.acceptMs.push([now, ms]); trim(st.acceptMs, now);
  if (st.acceptMs.length > 5000) st.acceptMs.splice(0, st.acceptMs.length - 5000);
}
function bindStats() {
  const now = Date.now(); const out = {};
  for (const [id, state] of binds.entries()) {
    const st = statsFor(state); trim(st.throttled, now); trim(st.acceptMs, now); trim(st.peak, now);
    const ms = st.acceptMs.map((x) => x[1]).sort((a, b) => a - b);
    const pct = (p) => (ms.length ? ms[Math.min(ms.length - 1, Math.floor(ms.length * p))] : null);
    out[id] = {
      tps: state.account.tps,
      max_in_flight: state.account.maxInFlight || config.maxInFlight,
      in_flight: state.inFlight,
      peak_in_flight_60s: st.peak.reduce((m, x) => Math.max(m, x[1]), state.inFlight),
      accepted_60s: ms.length,
      accept_ms_p50_60s: pct(0.5),
      accept_ms_p95_60s: pct(0.95),
      throttled_60s: st.throttled.length,
      throttled_total: st.throttledTotal,
      accepted_total: st.acceptedTotal,
    };
  }
  return out;
}

server.listen(config.smppPort, () => log(`[smpp] listening on :${config.smppPort}`));

// ---------------------------------------------------------------------------
// Delivery receipts + inbound MO, pushed here by the OpenTxt webhook
// ---------------------------------------------------------------------------
async function sendDeliveryReceipt(entry, stateText, statusCode) {
  // A joined long text owes the customer one receipt per part they submitted.
  const ids = receiptIdsFor(entry);
  if (ids.length > 1) {
    const results = [];
    for (const id of ids) results.push(await sendOneReceipt({ ...entry, smppMessageId: id }, stateText, statusCode));
    return results.every(Boolean);
  }
  return sendOneReceipt(entry, stateText, statusCode);
}

async function sendOneReceipt(entry, stateText, statusCode) {
  // Uncharged refusals on binds with an agreed code: err:XXX (hex) + network_error_code TLV.
  const rejectCode = stateText === 'REJECTD' ? rejectCodeFor(entry.systemId) : null;
  if (rejectCode) statusCode = errField(rejectCode);
  // Binds that read uncharged refusals as "Failed" get stat:UNDELIV with the same code.
  if (rejectCode) stateText = rejectStatFor(entry.systemId);
  const category = receiptFieldsFor(entry.systemId, rejectCode ? 'REJECTD' : stateText, statusCode);
  stateText = category.stateText;
  statusCode = category.statusCode;
  const receiptNetworkError = category.networkError ?? (rejectCode ? networkErrorTlv(rejectCode) : null);
  const target = pickReceiveSession(entry.systemId, entry.session, entry.submitSessionId);
  if (!target) {
    log(`[webhook] no receive-capable session bound for ${entry.systemId}`);
    return false;
  }
  const now = new Date();
  const stamp = `${String(now.getUTCFullYear()).slice(2)}${String(now.getUTCMonth() + 1).padStart(2, '0')}${String(
    now.getUTCDate(),
  ).padStart(2, '0')}${String(now.getUTCHours()).padStart(2, '0')}${String(now.getUTCMinutes()).padStart(2, '0')}`;
  const text =
    `id:${entry.smppMessageId} sub:001 dlvrd:${stateText === 'DELIVRD' ? '001' : '000'} ` +
    `submit date:${stamp} done date:${stamp} stat:${stateText} err:${statusCode} text:`;

  const acknowledged = await new Promise((resolve) => {
    let settled = false;
    const finish = (ok) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(ok);
    };
    const timer = setTimeout(() => finish(false), 10_000);
    timer.unref?.();
    try {
      target.deliver_sm(
        {
          source_addr: entry.to.replace('+', ''),
          destination_addr: (entry.sourceAddr || '').replace('+', ''),
          esm_class: 4, // delivery receipt
          short_message: text,
          receipted_message_id: entry.smppMessageId,
          message_state: stateText === 'DELIVRD' ? 2 : (stateText === 'REJECTD' ? 8 : 5),
          ...(receiptNetworkError ? { network_error_code: receiptNetworkError } : {}),
        },
        (pdu) => finish(Number(pdu?.command_status ?? -1) === 0),
      );
    } catch (error) {
      log(`[webhook] DLR send error for ${entry.systemId}: ${error?.message || error}`);
      finish(false);
    }
  });
  log(
    `[webhook] DLR ${stateText} -> ${entry.systemId} id=${entry.smppMessageId} session=${target.otxtSessionId || '?'} ` +
      `ack=${acknowledged ? 'ok' : 'missing'}`,
  );
  return acknowledged;
}

// How long a customer has to confirm (deliver_sm_resp) an inbound reply.
const MO_ACK_MS = Number(process.env.MO_ACK_MS || 10_000);
let moConcatRef = Math.floor(Math.random() * 256);

// Split a reply into what fits one SMS each, in the encoding the text needs:
// one part when it fits (160 GSM / 140 bytes otherwise), else standard
// concatenated parts (153 GSM / 134 bytes). Never cuts a character in half.
function moParts(message) {
  const text = String(message ?? '');
  const encoding = smpp.encodings.detect(text) || 'UCS2';
  const size = (ch) => (encoding === 'UCS2' ? ch.length * 2 : encoding === 'ASCII' ? smpp.encodings.ASCII.encode(ch).length : 1);
  const chars = Array.from(text);
  const total = chars.reduce((n, ch) => n + size(ch), 0);
  const single = encoding === 'ASCII' ? 160 : 140;
  if (total <= single) return { encoding, parts: [text] };
  const limit = encoding === 'ASCII' ? 153 : 134;
  const parts = [];
  let cur = '', used = 0;
  for (const ch of chars) {
    const n = size(ch);
    if (used + n > limit) { parts.push(cur); cur = ''; used = 0; }
    cur += ch; used += n;
  }
  if (cur) parts.push(cur);
  // 255 parts is the format's ceiling (~39,000 characters); never reached by a real reply.
  return { encoding, parts: parts.slice(0, 255) };
}

function sendMoPart(target, fields) {
  return new Promise((resolve) => {
    let settled = false;
    const finish = (ok) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(ok);
    };
    const timer = setTimeout(() => finish(false), MO_ACK_MS);
    timer.unref?.();
    try {
      target.deliver_sm(fields, (pdu) => finish(Number(pdu?.command_status ?? -1) === 0));
    } catch (error) {
      log(`[webhook] inbound send error: ${error?.message || error}`);
      finish(false);
    }
  });
}

// One copy of an inbound message to ONE session of the owning account (same
// rule as receipts). Resolves true only when the customer confirmed every part;
// anything else is answered as retryable so the backend sends it again.
async function sendMoMessage(systemId, from, to, message) {
  const target = pickReceiveSession(systemId, null, null);
  if (!target) return false;
  const { encoding, parts } = moParts(message);
  const base = {
    source_addr: String(from || '').replace('+', ''),
    destination_addr: String(to || '').replace('+', ''),
  };
  if (parts.length === 1) return sendMoPart(target, { ...base, short_message: parts[0] });
  moConcatRef = (moConcatRef + 1) % 256;
  const ref = moConcatRef;
  for (let i = 0; i < parts.length; i++) {
    const ok = await sendMoPart(target, {
      ...base,
      data_coding: smpp.consts.ENCODING[encoding],
      short_message: { udh: Buffer.from([0x05, 0x00, 0x03, ref, parts.length, i + 1]), message: parts[i] },
    });
    if (!ok) return false;
  }
  return true;
}

async function findSystemIdForApiKeyEvent(payload) {
  // A reply or STOP belongs to the account that sent the text. The backend
  // names that account's login on this token-gated path; replies have no
  // message mapping of their own, so without this they could not be routed.
  const hint = payload.smpp_system_id_hint && String(payload.smpp_system_id_hint);
  if (hint && config.accounts.has(hint)) return hint;
  // Otherwise the mapping we stored at submit time, then the durable store
  // (replies to texts that were held and replayed carry the replayed id).
  const known = payload.id && (await resolveEntry(payload.id, payload.smpp_system_id_hint, payload.smpp_map));
  if (known) return known.systemId;
  // A gateway set up for one account only: it can belong to nobody else.
  // (With several accounts a reply is never guessed onto whoever is connected.)
  if (!hint && config.accounts.size === 1 && binds.size === 1) return [...binds.keys()][0];
  return null;
}

const httpServer = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');

  if (req.method === 'GET' && url.pathname === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(
      JSON.stringify({
        ok: true,
        receipt_account_hint: true,
        every_part_receipts: true,
        inbound_replies_confirmed: true,
        sink_live_account_control: true,
        configured_accounts: [...config.accounts.keys()],
        smpp_port: config.smppPort,
        bound: [...binds.keys()],
        sessions: Object.fromEntries(
          [...binds.entries()].map(([id, s]) => [id, [...s.sessions].map((x) => x.otxtMode || '?')]),
        ),
        tracked_messages: messageIndex.size,
        durable_map_queue: [...mapQueues.values()].reduce((n, q) => n + q.rows.length, 0),
        accepted_data_codings: [0, 1, 3, 8],
        non_standard_data_coding_fallback: 'latin1',
        max_in_flight_default: config.maxInFlight,
        bind_stats: bindStats(),
        edge_region: edgeRegionStats(),
        hybrid_queue: {
          systems: config.queuedSystems,
          durable_dir: QUEUE_DIR,
          active_for: config.queuedSystems.filter((s) => [...binds.keys()].some((b) => b.toLowerCase() === s && queuedReady(b))),
          recipient_guard: recipientGuard.stats(),
          local_refusals: localRefusals,
          queue: submitQueue ? submitQueue.stats() : null,
        },
      }),
    );
  }

  // 44a: live number-block cache toggle per login (GET shows state). Config list is read per text.
  if (url.pathname === `/block-cache/${config.webhookToken}`) {
    if (req.method === 'GET') { res.writeHead(200, { 'Content-Type': 'application/json' }); res.end(JSON.stringify({ ok: true, systems: config.blockCacheSystems, stats: blockCache.stats })); return; }
    let raw = '';
    req.on('data', (c) => { raw += c; if (raw.length > 1000) req.destroy(); });
    req.on('end', () => {
      try {
        const b = JSON.parse(raw || '{}');
        if (typeof b.system_id !== 'string' || !/^[A-Za-z0-9_-]{1,16}$/.test(b.system_id) || typeof b.on !== 'boolean') throw new Error('refused');
        const id = b.system_id.toLowerCase();
        config.blockCacheSystems = config.blockCacheSystems.filter((s) => s !== id);
        if (b.on) config.blockCacheSystems.push(id);
        log(`[block-cache] ${b.system_id} ${b.on ? 'on' : 'off'}`);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: true, systems: config.blockCacheSystems, stats: blockCache.stats }));
      } catch { res.writeHead(400, { 'Content-Type': 'application/json' }); res.end(JSON.stringify({ ok: false })); }
    });
    return;
  }

  // Round 38b: live grouped hand-off toggle, sink login only (never a customer).
  if (req.method === 'POST' && url.pathname === `/accept-batch/${config.webhookToken}`) {
    let raw = '';
    req.on('data', (c) => { raw += c; if (raw.length > 1000) req.destroy(); });
    req.on('end', () => {
      try {
        const b = JSON.parse(raw || '{}');
        if (b.system_id !== 'OTXTLT1' || typeof b.on !== 'boolean') throw new Error('refused');
        const id = 'otxtlt1';
        config.acceptBatchSystems = config.acceptBatchSystems.filter((s) => s !== id);
        if (b.on) config.acceptBatchSystems.push(id);
        log(`[accept-batch] OTXTLT1 ${b.on ? 'on' : 'off'}`);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: true, systems: config.acceptBatchSystems, stats: batchStats }));
      } catch {
        res.writeHead(400, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: false }));
      }
    });
    return;
  }

  if (req.method === 'POST' && url.pathname === `/accounts/${config.webhookToken}`) {
    let raw = '';
    req.on('data', (c) => { raw += c; if (raw.length > 16000) req.destroy(); });
    req.on('end', () => {
      try {
        const update = accountControl(JSON.parse(raw || '{}'));
        for (const id of update.remove) {
          config.accounts.delete(id);
          const state = binds.get(id);
          if (state) for (const session of [...state.sessions]) session.close();
          binds.delete(id);
        }
        for (const account of update.accounts) config.accounts.set(account.systemId, account);
        log(`[accounts] loaded=${update.accounts.map((a) => a.systemId).join(',')} removed=${update.remove.join(',')}`);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: true, accounts: [...config.accounts.keys()] }));
      } catch {
        res.writeHead(400, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: 'account update refused' }));
      }
    });
    return;
  }

  if (req.method === 'POST' && url.pathname === `/webhook/${config.webhookToken}`) {
    let raw = '';
    req.on('data', (c) => {
      raw += c;
      if (raw.length > 1_000_000) req.destroy();
    });
    req.on('end', async () => {
      let payload = {};
      try {
        payload = JSON.parse(raw || '{}');
      } catch {
        res.writeHead(400).end('bad json');
        return;
      }

      const eventType = payload.event_type || 'delivered';
      try {
        if (eventType === 'delivered' || eventType === 'failed') {
          const rt = stageTimings.trace(payload.smpp_system_id_hint || 'receipt');
          const entry = await resolveEntry(payload.id, payload.smpp_system_id_hint, payload.smpp_map);
          if (!entry) {
            log(`[webhook] no mapping for message ${payload.id} (${eventType})`);
            res.writeHead(503, { 'Content-Type': 'application/json', 'Retry-After': '5' });
            res.end(JSON.stringify({ ok: false, retryable: true, error: 'message mapping unavailable' }));
            return;
          }
          // Uncharged failure (refused before sending) on a bind with an agreed
          // reject code: REJECTD with that code. Charged failures stay UNDELIV.
          const unchargedReject = eventType === 'failed' && payload.charged === false && rejectCodeFor(entry.systemId) != null;
          // Binds that asked for per-reason codes get the backend's reason_code as err:NNN.
          const reason = eventType === 'failed' ? reasonCodeFor(entry.systemId, payload.reason_code) : null;
          rt.mark('resolved'); rt.span('receipt_map_lookup', 'arrive', 'resolved');
          const acknowledged = await sendDeliveryReceipt(
            entry,
            eventType === 'delivered' ? 'DELIVRD' : (unchargedReject ? 'REJECTD' : 'UNDELIV'),
            eventType === 'delivered' ? '000' : (reason ? reasonErrField(reason) : '001'),
          );
          rt.mark('acked'); rt.span(acknowledged ? 'receipt_deliver_to_ack' : 'receipt_deliver_unacked', 'resolved', 'acked');
          if (!acknowledged) {
            res.writeHead(503, { 'Content-Type': 'application/json', 'Retry-After': '5' });
            res.end(JSON.stringify({ ok: false, retryable: true, error: 'deliver_sm not acknowledged' }));
            return;
          }
        } else if (eventType === 'inbound_reply' || eventType === 'opt_out') {
          const systemId = await findSystemIdForApiKeyEvent(payload);
          const confirmed = systemId
            ? await sendMoMessage(systemId, payload.from || payload.to_phone, payload.to || payload.from_phone, payload.message || payload.body)
            : false;
          log(`[webhook] ${eventType} -> ${systemId || 'no account'} id=${payload.id || '?'} ack=${confirmed ? 'ok' : 'missing'}`);
          if (!confirmed) {
            // Not confirmed by the customer (no connection, no answer, or refused):
            // say so, so the backend retries instead of recording it as delivered.
            res.writeHead(503, { 'Content-Type': 'application/json', 'Retry-After': '5' });
            res.end(JSON.stringify({ ok: false, retryable: true, error: systemId ? 'deliver_sm not acknowledged' : 'no account to route this reply to' }));
            return;
          }
        }
      } catch (e) {
        log('[webhook] handler error', e?.message);
      }

      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true }));
    });
    return;
  }

  res.writeHead(404).end('not found');
});

stageTimings.start(log);
httpServer.listen(config.httpPort, () => log(`[http] listening on :${config.httpPort}`));

if (submitQueue) {
  submitQueue.open();
  recipientGuard.start();
  log(`[queue] hybrid mode armed for ${config.queuedSystems.join(', ')} (journal ${QUEUE_DIR}); active once the refusal lists load`);
}

// Clean stop (50a). Railway sends SIGTERM to the old copy only after the new
// copy passes /health (overlap), then allows drainingSeconds (30) before SIGKILL.
// The service is started with `node src/index.js` directly so the signal reaches
// this handler (under `npm start`, npm received it and the handler never ran).
// Order: stop new binds -> send unbind (logout) to every login's sessions so the
// customer reconnects to the new copy -> let every submit already received finish
// and get its submit_sm_resp -> close sessions -> persist the map -> exit by ~27s.
let shuttingDown = false;
async function cleanShutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  const t0 = Date.now();
  log(`shutting down (${signal}): no new binds, logging out every session, draining in-flight submits`);
  server.close();
  recipientGuard.stop();
  // Queued texts not yet started stay in the journal on the volume and are
  // replayed by the next process; let calls already running finish.
  if (submitQueue) submitQueue.paused = true;
  // Keep the login states: a session closing after its unbind must not hide
  // submits that are still waiting for their answer.
  const states = [...binds.values()];
  const unbinds = [];
  for (const [systemId, state] of binds.entries()) {
    let n = 0;
    for (const session of [...state.sessions]) {
      n += 1;
      unbinds.push(new Promise((resolve) => {
        const done = setTimeout(resolve, 3000);
        try { session.unbind(() => { clearTimeout(done); resolve(); }); } catch { clearTimeout(done); resolve(); }
      }));
    }
    log(`[shutdown] ${systemId}: unbind sent to ${n} session(s)`);
  }
  await Promise.all(unbinds);
  const deadline = t0 + 22_000;
  const inFlight = () => states.reduce((n, b) => n + (b.inFlight || 0), 0) + (submitQueue ? submitQueue.activeCount() : 0);
  while (inFlight() > 0 && Date.now() < deadline) await new Promise((r) => setTimeout(r, 200));
  const left = inFlight();
  for (const state of states) for (const session of [...state.sessions]) { try { session.close(); } catch { /* already closed */ } }
  submitQueue?.close();
  for (const systemId of mapQueues.keys()) await flushDurableMap(systemId);
  log(`drained in ${Date.now() - t0} ms (in-flight left: ${left}), exiting`);
  httpServer.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 3000).unref();
}
process.on('SIGTERM', () => { cleanShutdown('SIGTERM'); });
process.on('SIGINT', () => { cleanShutdown('SIGINT'); });

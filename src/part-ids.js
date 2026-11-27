// Long texts: the customer holds one SMPP message ID per submitted part, and
// each part is owed its own receipt. The joined text keeps the last part's ID
// as its main ID; the others travel as "extra" IDs, in memory AND in the
// durable map, so a receipt resolved after a restart, a hold/replay (new
// backend ID) or from the backend-provided map still reaches every part.
const ID_RE = /^[0-9A-Za-z]{6,40}$/;
export const MAX_EXTRA_IDS = 20;

/** Clean list of extra part IDs (deduplicated, never the main ID). */
export function normalizeExtraIds(value, mainId = null) {
  const raw = Array.isArray(value) ? value : (typeof value === 'string' && value ? value.split(',') : []);
  const out = [];
  for (const v of raw) {
    const id = String(v ?? '').trim();
    if (!ID_RE.test(id) || id === mainId || out.includes(id)) continue;
    out.push(id);
    if (out.length >= MAX_EXTRA_IDS) break;
  }
  return out;
}

/** Header value sent to the backend with a joined text (null when single-part). */
export function extraIdsHeader(ids) {
  const clean = normalizeExtraIds(ids);
  return clean.length ? clean.join(',') : null;
}

/** Bind entry rebuilt from a durable map row (backend-provided or looked up). */
export function entryFromMap(row, systemId, apiKey) {
  return {
    systemId,
    smppMessageId: row.smpp_message_id,
    extraSmppIds: normalizeExtraIds(row.extra_smpp_message_ids, row.smpp_message_id),
    to: row.to_phone,
    sourceAddr: row.source_addr || '',
    submitSessionId: row.submit_session_id || null,
    registeredDelivery: Number(row.registered_delivery || 0),
    apiKey,
    at: Date.now(),
  };
}

/** Every part ID that gets the final receipt, main ID first. */
export function receiptIdsFor(entry) {
  const main = entry?.smppMessageId || null;
  return [main, ...normalizeExtraIds(entry?.extraSmppIds, main)].filter(Boolean);
}

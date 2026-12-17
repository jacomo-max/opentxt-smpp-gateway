// Per-bind status codes for customers whose billing reads SMPP codes (Lexico, Nov 5 2026).
//
// SMPP_STATUS_FALLBACKS  "otxt01:0x1fff"  instant local refusals (DNC/STOP/spam-pause/
//   dropped link) use the same code the backend already returns for this bind
//   (api_keys.smpp_vendor_status_fallback). Our vendor-range codes 0x451-0x457 are
//   unknown to these clients ("VENDOR_SPECIFIC_ERROR").
// SMPP_REJECT_CODES      "otxt01:0x45"    uncharged REJECTD receipts carry this code in
//   the receipt text (err:045, hex) and in the network_error_code TLV, and uncharged
//   "failed" receipts go out as REJECTD instead of UNDELIV. Charged failures unchanged.
const parse = (raw) => {
  const out = new Map();
  for (const part of String(raw || '').split(',')) {
    const [sys, code] = part.split(':').map((s) => s && s.trim());
    const n = Number(code);
    if (sys && Number.isInteger(n) && n > 0 && n <= 0xffff) out.set(sys.toLowerCase(), n);
  }
  return out;
};

const fallbacks = parse(process.env.SMPP_STATUS_FALLBACKS ?? 'otxt01:0x1fff,otxt29:0x1fff');
const rejects = parse(process.env.SMPP_REJECT_CODES ?? 'otxt01:0x45,otxt29:0x45');

const isVendor = (s) => Number.isInteger(s) && s >= 0x400 && s <= 0x4ff;

/** submit_sm_resp status for a local refusal on this bind. */
export function refusalStatusFor(systemId, status, map = fallbacks) {
  const fb = map.get(String(systemId || '').toLowerCase());
  return fb && isVendor(status) ? fb : status;
}

/** Code for uncharged REJECTD receipts on this bind, or null (legacy err:001, no TLV). */
export function rejectCodeFor(systemId, map = rejects) {
  return map.get(String(systemId || '').toLowerCase()) ?? null;
}

/** Receipt text err field: 3 hex digits (045), wider codes as-is (1fff). */
export const errField = (code) => code.toString(16).toUpperCase().padStart(3, '0');

/** network_error_code TLV: network type 3 (GSM) + 2-byte error code. */
export const networkErrorTlv = (code) => Buffer.from([0x03, (code >> 8) & 0xff, code & 0xff]);

// SMPP_REJECT_STAT "otxt01:UNDELIV": binds whose billing reads uncharged refusals as
//   "Failed" get stat:UNDELIV (message_state 5) instead of stat:REJECTD, keeping the
//   agreed code (err:045 + network_error_code). Lexico asked for this Nov 9 2026.
const parseStat = (raw) => {
  const out = new Map();
  for (const part of String(raw || '').split(',')) {
    const [sys, st] = part.split(':').map((x) => x && x.trim());
    if (sys && /^(UNDELIV|REJECTD)$/i.test(st || '')) out.set(sys.toLowerCase(), st.toUpperCase());
  }
  return out;
};
const rejectStats = parseStat(process.env.SMPP_REJECT_STAT ?? 'otxt01:UNDELIV,otxt29:UNDELIV');

/** Receipt stat for an uncharged refusal on this bind (default REJECTD). */
export function rejectStatFor(systemId, map = rejectStats) {
  return map.get(String(systemId || '').toLowerCase()) ?? 'REJECTD';
}

// SMPP_REASON_CODE_BINDS "smsedge": failed receipts on these binds carry a per-reason
//   code in the receipt text (err:NNN, decimal) instead of the single err:001. The
//   backend sends the code as reason_code. stat stays UNDELIV; no extra TLV. Other
//   binds are unchanged. Smsedge asked Dec 7 2026 (not enabled until her notice goes out);
//   Lexico (OTXT01 + OTXT29) asked and was enabled Dec 14 2026 (owner approved).
//   Smsedge enabled Dec 17 2026 (owner approved; codes table sent to all SMPP customers Dec 14).
const reasonBinds = new Set(
  String(process.env.SMPP_REASON_CODE_BINDS ?? 'otxt01,otxt29,smsedge').split(',').map((s) => s.trim().toLowerCase()).filter(Boolean),
);

/** Per-reason receipt code for this bind (1-999), or null (legacy err:001). */
export function reasonCodeFor(systemId, reasonCode, set = reasonBinds) {
  const n = Number(reasonCode);
  if (!set.has(String(systemId || '').toLowerCase())) return null;
  return Number.isInteger(n) && n >= 1 && n <= 999 ? n : null;
}

/** Receipt text err field for a reason code: 3 decimal digits (002). */
export const reasonErrField = (n) => String(n).padStart(3, '0');

export const _parse = parse;
export const _parseStat = parseStat;

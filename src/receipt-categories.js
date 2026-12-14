// Lexico's error description reads decimal receipt err values, not hex codes.
// REJECTD is the internal pre-dispatch signal; UNDELIV means already dispatched.
// Never infer an uncharged refusal from a missing carrier report.
export function receiptFieldsFor(systemId, stateText, statusCode) {
  if (!['otxt01', 'otxt29'].includes(String(systemId || '').toLowerCase())) { // OTXT29 = Lexico RR, same receipt shape
    return { stateText, statusCode, networkError: null };
  }
  if (stateText === 'REJECTD') {
    return { stateText: 'REJECTD', statusCode: '8191', networkError: Buffer.from([3, 31, 255]) };
  }
  if (stateText === 'UNDELIV') {
    // Charged failure. Per-reason code (Dec 14 2026, Lexico asked): err:NNN decimal and
    // the same number in network_error_code; no code -> legacy err:000 + 0x0000.
    const n = /^\d{3}$/.test(String(statusCode)) && statusCode !== '001' ? Number(statusCode) : 0;
    return { stateText, statusCode: n ? String(n).padStart(3, '0') : '000', networkError: Buffer.from([3, (n >> 8) & 255, n & 255]) };
  }
  return { stateText, statusCode, networkError: null };
}
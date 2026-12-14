import assert from 'node:assert/strict';
import { refusalStatusFor, rejectCodeFor, rejectStatFor, errField, networkErrorTlv, reasonCodeFor, reasonErrField, _parse, _parseStat } from '../src/receipt-codes.js';
const fb = _parse('otxt01:0x1fff'), rj = _parse('otxt01:0x45');
// Lexico local refusals use the agreed 0x1FFF, never vendor-range codes.
for (const s of [0x451, 0x452, 0x453, 0x457]) assert.equal(refusalStatusFor('OTXT01', s, fb), 0x1fff);
// Standard codes and other binds untouched.
assert.equal(refusalStatusFor('OTXT01', 0x58, fb), 0x58);
assert.equal(refusalStatusFor('OTXT04', 0x451, fb), 0x451);
// Lexico REJECTD: hex err field + TLV; other binds keep legacy receipt.
assert.equal(rejectCodeFor('OTXT01', rj), 0x45);
assert.equal(rejectCodeFor('OTXT04', rj), null);
assert.equal(errField(0x45), '045');
assert.deepEqual([...networkErrorTlv(0x45)], [3, 0, 0x45]);
assert.notEqual(rejectCodeFor('OTXT01', rj), 0); // never ASMSC_OK
const st = _parseStat('otxt01:UNDELIV');
// Lexico (Nov 9): uncharged refusals come back as Failed (UNDELIV) with err:045, not Rejected.
assert.equal(rejectStatFor('OTXT01', st), 'UNDELIV');
assert.equal(rejectStatFor('OTXT04', st), 'REJECTD');
// Per-reason codes (Dec 7): only binds that asked for them; everything else keeps err:001.
const rb = new Set(['smsedge']);
assert.equal(reasonCodeFor('smsedge', 2, rb), 2);
assert.equal(reasonCodeFor('SMSEDGE', '13', rb), 13);
assert.equal(reasonCodeFor('OTXT01', 2, rb), null);
for (const bad of [undefined, null, '', 0, -1, 1000, 1.5, 'abc']) assert.equal(reasonCodeFor('smsedge', bad, rb), null);
assert.equal(reasonErrField(2), '002');
assert.equal(reasonErrField(13), '013');
assert.equal(reasonCodeFor('otxt01', 5), 5); // default list: Lexico OTXT01 + OTXT29
assert.equal(reasonCodeFor('OTXT29', 8), 8);
assert.equal(reasonCodeFor('smsedge', 5), null); // Smsedge waits for her notice
assert.equal(reasonCodeFor('otxt04', 5), null);
console.log('receipt-codes ok');

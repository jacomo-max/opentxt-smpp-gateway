import assert from 'node:assert/strict';
const d=new URL('../src/', import.meta.url).pathname;
const p=await import(d+'submit-policy.js'),r=await import(d+'receipt-codes.js'),c=await import(d+'receipt-categories.js');
for (const id of ['OTXT01','OTXT29']) {
  assert.equal(p.strictSubmitFor(id),true);
  assert.equal(p.queuedSubmitFor(id,['otxt01','otxt04','otxt29']),true);
  assert.equal(r.rejectCodeFor(id),0x45); assert.equal(r.rejectStatFor(id),'UNDELIV'); assert.equal(r.refusalStatusFor(id,0x401),0x1fff);
  assert.deepEqual(c.receiptFieldsFor(id,'REJECTD','x'), c.receiptFieldsFor('OTXT01','REJECTD','x'));
  assert.equal(p.transitDeadlineFor(id,1000),undefined);
}
assert.equal(r.rejectCodeFor('OTXT28'),null); assert.equal(r.rejectStatFor('OTXT04'),'REJECTD'); assert.equal(c.receiptFieldsFor('OTXT04','REJECTD','x').networkError,null);
console.log('PASS: OTXT29 identical to OTXT01; MMD binds unchanged');

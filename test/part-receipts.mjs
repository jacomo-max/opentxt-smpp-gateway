import assert from 'node:assert/strict';
const d = new URL('../src/', import.meta.url).pathname;
const { normalizeExtraIds, extraIdsHeader, entryFromMap, receiptIdsFor } = await import(d + 'part-ids.js');

// Nov 25, 5:29 AM ET: 2-part OTXT28 text, main ID CD399FEA505AB051. It was held and
// replayed under a new backend ID, so its receipt came from the saved map, which
// held only the main ID: DAE7457CD0C20A7B (other part) never got its receipt.
const savedRow = { system_id: 'OTXT28', smpp_message_id: 'CD399FEA505AB051', to_phone: '+16625903987', source_addr: 'zelda', registered_delivery: 1, extra_smpp_message_ids: ['DAE7457CD0C20A7B'] };
const e = entryFromMap(savedRow, 'OTXT28', 'k');
assert.deepEqual(receiptIdsFor(e), ['CD399FEA505AB051', 'DAE7457CD0C20A7B'], 'every part gets the receipt from the saved map');

// Old saved rows (no column) behave exactly as before: one receipt.
assert.deepEqual(receiptIdsFor(entryFromMap({ ...savedRow, extra_smpp_message_ids: undefined }, 'OTXT28', 'k')), ['CD399FEA505AB051']);
// In-memory entries keep working the same way.
assert.deepEqual(receiptIdsFor({ smppMessageId: 'A1B2C3D4E5F6', extraSmppIds: ['B1B2C3D4E5F6', 'A1B2C3D4E5F6'] }), ['A1B2C3D4E5F6', 'B1B2C3D4E5F6']);
// Header for the backend's own map write; none for single-part texts.
assert.equal(extraIdsHeader(['77B25470A5300C43']), '77B25470A5300C43');
assert.equal(extraIdsHeader([]), null);
assert.deepEqual(normalizeExtraIds('EEE0CD2C027BC2B4,bad id,EEE0CD2C027BC2B4'), ['EEE0CD2C027BC2B4']);
console.log('PASS: every part of a long text gets its receipt, including after a restart or hold/replay');

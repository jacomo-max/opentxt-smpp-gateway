import assert from 'node:assert/strict';
import { createBlockCache } from '../src/number-block.js';
let t = 1000, calls = 0;
const c = createBlockCache({ ttlMs: 2000, now: () => t, fetchBlock: async () => { calls++; return { numbers: [{ id: 'a', phone: '+1', room: 2 }, { id: 'b', phone: '+2', room: 1 }, { id: 'z', phone: '+3', room: 0 }] }; } });
assert.equal(c.take('k'), null);            // first text: no block yet, normal backend pick
await c.refresh('k');
const got = [c.take('k'), c.take('k'), c.take('k')].map((x) => x.id);
assert.deepEqual(got.sort(), ['a', 'a', 'b']); // room respected, zero-room never handed out
assert.equal(c.take('k'), null);            // all room used -> no hint, falls back
await c.refresh('k'); c.reject('k', 'a');
assert.equal(c.take('k').id, 'b');          // rejected number dropped
t += 2500; c.take('k'); await new Promise((r) => setTimeout(r, 0));
assert.ok(calls >= 3);                      // stale block refreshes
const f = createBlockCache({ fetchBlock: async () => { throw new Error('down'); } });
await f.refresh('k'); assert.equal(f.take('k'), null); // outage -> no hint, never blocks a send
console.log('number-block ok');

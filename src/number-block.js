// Number-block cache (44a). OFF unless the login is listed in BLOCK_CACHE_SYSTEMS.
// Holds a small block of ready senders per login and hands one out per text as a
// hint (x-otxt-prepick-number). The backend re-runs every accept check on it and
// falls back to its normal pick, so a stale hint can never bypass a rule.
export function createBlockCache({ fetchBlock, ttlMs = 2000, now = () => Date.now() }) {
  const blocks = new Map(); // apiKey -> { at, numbers:[{id,room}], i, loading }
  const stats = { hints: 0, refreshes: 0, misses: 0, rejected: 0 };
  async function refresh(apiKey) {
    let b = blocks.get(apiKey);
    if (b?.loading) return b.loading;
    b = b || { at: 0, numbers: [], i: 0 };
    blocks.set(apiKey, b);
    b.loading = (async () => {
      try {
        const r = await fetchBlock(apiKey);
        stats.refreshes++;
        b.numbers = (r?.numbers || []).filter((n) => n && n.id && n.room > 0).map((n) => ({ id: n.id, phone: n.phone || null, room: n.room }));
        b.i = 0;
      } catch { b.numbers = []; }
      b.at = now();
      b.loading = null;
    })();
    return b.loading;
  }
  function take(apiKey) {
    const b = blocks.get(apiKey);
    if (!b || now() - b.at > ttlMs) { refresh(apiKey); }
    if (!b || !b.numbers.length) { stats.misses++; return null; }
    for (let k = 0; k < b.numbers.length; k++) {
      const n = b.numbers[(b.i + k) % b.numbers.length];
      if (n.room > 0) { n.room--; b.i = (b.i + k + 1) % b.numbers.length; stats.hints++; return { id: n.id, phone: n.phone }; }
    }
    stats.misses++;
    refresh(apiKey);
    return null;
  }
  // Backend used a different number: drop the hinted one until the next refresh.
  function reject(apiKey, id) {
    const b = blocks.get(apiKey);
    if (!b) return;
    b.numbers = b.numbers.filter((n) => n.id !== id);
    stats.rejected++;
  }
  // 52a registration-aware: hand the whole ready block (ids with room left) to the
  // backend, which uses the best one on the registration it chose for this text.
  function takeBlock(apiKey) {
    const b = blocks.get(apiKey);
    if (!b || now() - b.at > ttlMs) { refresh(apiKey); }
    const ready = b ? b.numbers.filter((n) => n.room > 0) : [];
    if (!ready.length) { stats.misses++; if (b) refresh(apiKey); return null; }
    stats.hints++;
    return ready.slice(0, 30).map((n) => n.id);
  }
  // The backend answered with the number it used: spend one unit of that number's room.
  function used(apiKey, phone) {
    const b = blocks.get(apiKey);
    if (!b || !phone) return;
    const n = b.numbers.find((x) => x.phone === phone);
    if (n) { n.room--; stats.used = (stats.used || 0) + 1; } else { stats.outside = (stats.outside || 0) + 1; }
  }
  return { take, takeBlock, used, reject, refresh, stats };
}

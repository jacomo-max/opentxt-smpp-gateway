// 72a: measurement only. Sampled per-login stage timings, logged once a minute.
// Never changes any decision; every call is wrapped so an error here is ignored.
const RATE = Math.max(0, Math.min(1, Number(process.env.STAGE_SAMPLE_RATE ?? 0.05)));
const MAX = 2000;
const buckets = new Map(); // key -> Map(stage -> number[])
export function sampled(rand = Math.random) { return RATE > 0 && rand() < RATE; }
export function record(login, stage, ms) {
  try {
    if (!Number.isFinite(ms) || ms < 0) return;
    const k = String(login || '?');
    let b = buckets.get(k); if (!b) buckets.set(k, (b = new Map()));
    let a = b.get(stage); if (!a) b.set(stage, (a = []));
    if (a.length < MAX) a.push(ms);
  } catch {}
}
export function trace(login, on = sampled()) {
  const t0 = Date.now(); const marks = { arrive: t0 };
  return {
    on,
    mark(name) { if (on) marks[name] = Date.now(); },
    span(stage, from, to) { if (on && marks[from] != null && marks[to] != null) record(login, stage, marks[to] - marks[from]); },
  };
}
function pct(a, p) { const s = [...a].sort((x, y) => x - y); return s[Math.min(s.length - 1, Math.floor(p * s.length))]; }
export function snapshot() {
  const out = {};
  for (const [login, b] of buckets) {
    out[login] = {};
    for (const [stage, a] of b) if (a.length) out[login][stage] = { n: a.length, avg: Math.round(a.reduce((x, y) => x + y, 0) / a.length * 10) / 10, p90: pct(a, 0.9), max: Math.max(...a) };
  }
  return out;
}
export function flush(log = console.log) {
  try { const s = snapshot(); buckets.clear(); if (Object.keys(s).length) log(JSON.stringify({ kind: 'stage_timings', sample_rate: RATE, logins: s })); } catch {}
}
export function start(log) { const t = setInterval(() => flush(log), 60_000); t.unref?.(); return t; }

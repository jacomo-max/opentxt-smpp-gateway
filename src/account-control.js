// Shared-token management is deliberately limited to the isolated sink and
// the one owner-approved unsigned login cut-off. Other customer config is immutable.
export function accountControl(payload) {
  if (!payload || typeof payload !== 'object') throw new Error('invalid account update');
  const accounts = payload.accounts ?? [];
  const remove = payload.remove ?? [];
  if (!Array.isArray(accounts) || !Array.isArray(remove) || accounts.length > 1 || remove.length > 2) throw new Error('invalid account update');
  const parsed = accounts.map((a) => {
    if (a?.system_id !== 'OTXTLT1' || typeof a.password !== 'string' || !a.password || a.password.length > 8 || typeof a.api_key !== 'string' || !a.api_key.startsWith('otxt_')) throw new Error('only the sink login may be loaded live');
    return { systemId: a.system_id, password: a.password, apiKey: a.api_key, tps: Number(a.tps) > 0 ? Number(a.tps) : 250, maxInFlight: null };
  });
  if (remove.some((id) => !['OTXTLT1', 'OTXT23'].includes(id))) throw new Error('customer removal not authorized');
  return { accounts: parsed, remove: [...new Set(remove)] };
}
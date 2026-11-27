import type { SupabaseClient } from '@supabase/supabase-js';

const viennaDate = new Intl.DateTimeFormat('en-CA', {
  timeZone: 'Europe/Vienna', year: 'numeric', month: '2-digit', day: '2-digit'
});
const allowedReasons = new Set(['homeoffice', 'unterbrechung', 'pause']);

// This is an observation of the saved activities, never a client-supplied exemption.
// An empty day, any market visit, or any other activity keeps the KM requirement.
export async function isHomeofficeOnlyDay(client: SupabaseClient, glId: string, date: string): Promise<boolean> {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) throw new Error('Invalid tracking date');
  const midnight = Date.parse(`${date}T00:00:00Z`);
  if (!Number.isFinite(midnight) || new Date(midnight).toISOString().slice(0, 10) !== date) {
    throw new Error('Invalid tracking date');
  }
  // Vienna is UTC+1/+2. Read the enclosing window and filter the exact local date,
  // including midnight and DST boundaries, without relying on the server timezone.
  const from = new Date(midnight - 2 * 60 * 60 * 1000).toISOString();
  const until = new Date(midnight + 23 * 60 * 60 * 1000).toISOString();
  const pageSize = 500;
  let hasHomeoffice = false;
  for (let offset = 0; ; offset += pageSize) {
    const { data, error } = await client.from('fb_zusatz_zeiterfassung')
      .select('id, reason, market_id').eq('gebietsleiter_id', glId).eq('entry_date', date)
      .order('id').range(offset, offset + pageSize - 1);
    if (error) throw error;
    const rows = data || [];
    for (const row of rows) {
      const reason = String(row.reason || '').trim().toLowerCase();
      if (!allowedReasons.has(reason) || row.market_id) return false;
      if (reason === 'homeoffice') hasHomeoffice = true;
    }
    if (rows.length < pageSize) break;
  }
  if (!hasHomeoffice) return false;

  for (let offset = 0; ; offset += pageSize) {
    const { data, error } = await client.from('fb_zeiterfassung_submissions')
      .select('id, created_at').eq('gebietsleiter_id', glId)
      .gte('created_at', from).lt('created_at', until)
      .order('created_at').order('id').range(offset, offset + pageSize - 1);
    if (error) throw error;
    const rows = data || [];
    if (rows.some(row => viennaDate.format(new Date(row.created_at)) === date)) return false;
    if (rows.length < pageSize) break;
  }
  return true;
}

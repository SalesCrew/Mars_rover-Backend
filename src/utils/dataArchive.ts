import type { SupabaseClient } from '@supabase/supabase-js';
import type { AuthRequest } from '../middleware/auth';

// Jahresabschluss: a closed period (1 January up to a chosen day of that year)
// recorded in public.data_archives. Business rows are never changed. Admin and
// customer list views and default exports leave archived rows out; the same
// endpoints return exactly one archived period with ?archive=<id>.
//
// Field (GL) requests are never filtered, so every GL flow keeps working the
// same way (history, 14-day edit window, Wochen-Check, pending photos).
//
// Membership must match public.data_archive_counts() in the migration:
//   waves (and rows hanging on a wave)  -> wellen.end_date
//   created_at based submissions        -> Vienna calendar day of created_at
//   date columns                        -> the date itself

export type DataArchive = {
  id: string;
  label: string;
  period_start: string;
  period_end: string;
  summary?: Record<string, number>;
  created_at?: string;
  created_by?: string;
};

export type ArchiveScope =
  | { kind: 'all' }
  | { kind: 'current'; archives: DataArchive[] }
  | { kind: 'archive'; archive: DataArchive; archives: DataArchive[] };

export class ArchiveScopeError extends Error {
  constructor(public status: number, message: string) {
    super(message);
  }
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const DATE = /^\d{4}-\d{2}-\d{2}$/;
export const ARCHIVE_SELECT = 'id, label, period_start, period_end, summary, created_at, created_by';

const missingTable = (error: any) =>
  ['42P01', 'PGRST205'].includes(String(error?.code || ''));

export async function loadActiveArchives(client: SupabaseClient): Promise<DataArchive[]> {
  const { data, error } = await client
    .from('data_archives')
    .select(ARCHIVE_SELECT)
    .is('restored_at', null)
    .order('period_start', { ascending: false });
  // Before the migration exists no archive can exist either.
  if (error && missingTable(error)) return [];
  if (error) throw error;
  for (const row of data || []) {
    if (!DATE.test(row.period_start) || !DATE.test(row.period_end)) throw new Error('Invalid archive period');
  }
  return (data || []) as DataArchive[];
}

const isFieldUser = (req: AuthRequest) => req.user?.role !== 'admin' && req.user?.role !== 'customer';

/**
 * - GL requests: everything, unchanged.
 * - ?archive=<id>: only that archived period (admin and customer only).
 * - explicit date range given by the caller: exactly that range, archived or not.
 * - otherwise: everything outside active archives.
 */
export async function resolveArchiveScope(
  req: AuthRequest,
  client: SupabaseClient,
  options: { explicitRange?: boolean; archiveId?: unknown } = {}
): Promise<ArchiveScope> {
  const requested = options.archiveId !== undefined ? options.archiveId : req.query?.archive;
  const hasRequest = requested !== undefined && requested !== null && requested !== '';
  if (isFieldUser(req)) {
    if (hasRequest) throw new ArchiveScopeError(403, 'Archiv nur für Admins.');
    return { kind: 'all' };
  }
  if (hasRequest) {
    if (typeof requested !== 'string' || !UUID.test(requested)) throw new ArchiveScopeError(400, 'Ungültiges Archiv.');
    const archives = await loadActiveArchives(client);
    const archive = archives.find((a) => a.id === requested);
    if (!archive) throw new ArchiveScopeError(404, 'Archiv nicht gefunden.');
    return { kind: 'archive', archive, archives };
  }
  if (options.explicitRange) return { kind: 'all' };
  const archives = await loadActiveArchives(client);
  return archives.length ? { kind: 'current', archives } : { kind: 'all' };
}

export function sendArchiveScopeError(res: any, error: unknown): boolean {
  if (!(error instanceof ArchiveScopeError)) return false;
  res.status(error.status).json({ error: error.message });
  return true;
}

export const addDays = (date: string, days: number): string => {
  const d = new Date(date + 'T00:00:00Z');
  d.setUTCDate(d.getUTCDate() + days);
  return d.toISOString().slice(0, 10);
};

const viennaParts = new Intl.DateTimeFormat('en-CA', {
  timeZone: 'Europe/Vienna',
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hourCycle: 'h23',
});

/** Calendar day in Vienna of an instant, as YYYY-MM-DD. */
export function viennaDate(value: string | Date): string {
  const parts = Object.fromEntries(viennaParts.formatToParts(new Date(value)).map((p) => [p.type, p.value]));
  return `${parts.year}-${parts.month}-${parts.day}`;
}

/** UTC instant of 00:00 Europe/Vienna on the given day. */
export function viennaMidnightUtc(date: string): string {
  const guess = Date.parse(date + 'T00:00:00Z');
  const parts = Object.fromEntries(viennaParts.formatToParts(new Date(guess)).map((p) => [p.type, p.value]));
  const wall = Date.UTC(+parts.year, +parts.month - 1, +parts.day, +parts.hour, +parts.minute, +parts.second);
  let instant = guess - (wall - guess);
  // Re-check once in case the first guess crossed a DST change.
  if (viennaDate(new Date(instant)) !== date) instant += viennaDate(new Date(instant)) < date ? 3600_000 : -3600_000;
  return new Date(instant).toISOString();
}

export type ArchiveColumnKind = 'date' | 'timestamp';

/** Half-open bounds [from, to) of an archive for a column type. */
export function archiveBounds(archive: DataArchive, kind: ArchiveColumnKind) {
  const endExclusive = addDays(archive.period_end, 1);
  return kind === 'date'
    ? { from: archive.period_start, to: endExclusive }
    : { from: viennaMidnightUtc(archive.period_start), to: viennaMidnightUtc(endExclusive) };
}

/** Applies the scope to a PostgREST query on one date or timestamp column. */
export function applyArchiveScope<Q>(query: Q, scope: ArchiveScope, column: string, kind: ArchiveColumnKind): Q {
  if (scope.kind === 'all') return query;
  const q: any = query;
  if (scope.kind === 'archive') {
    const { from, to } = archiveBounds(scope.archive, kind);
    return q.gte(column, from).lt(column, to);
  }
  let out: any = q;
  // One `or` per archive; PostgREST combines repeated `or` filters with AND.
  for (const archive of scope.archives) {
    const { from, to } = archiveBounds(archive, kind);
    out = out.or(`${column}.lt.${from},${column}.gte.${to},${column}.is.null`);
  }
  return out;
}

/** Waves belong to the archive of their end date. */
export const applyWaveArchiveScope = <Q>(query: Q, scope: ArchiveScope, column = 'end_date'): Q =>
  applyArchiveScope(query, scope, column, 'date');

export function dayInArchive(day: string | null | undefined, archive: DataArchive): boolean {
  return !!day && day >= archive.period_start && day <= archive.period_end;
}

/** In-memory membership for a row value, matching applyArchiveScope. */
export function isVisibleInScope(
  value: string | null | undefined,
  scope: ArchiveScope,
  kind: ArchiveColumnKind
): boolean {
  if (scope.kind === 'all') return true;
  const day = value ? (kind === 'date' ? String(value).slice(0, 10) : viennaDate(value)) : null;
  if (scope.kind === 'archive') return dayInArchive(day, scope.archive);
  return !scope.archives.some((a) => dayInArchive(day, a));
}

/** Ids of all waves (deleted ones included) whose end date lies in the given archives. */
export async function archivedWaveIds(client: SupabaseClient, archives: DataArchive[]): Promise<Set<string>> {
  const ids = new Set<string>();
  for (const archive of archives) {
    for (let from = 0; ; from += 1000) {
      const { data, error } = await client
        .from('wellen')
        .select('id')
        .gte('end_date', archive.period_start)
        .lte('end_date', archive.period_end)
        .order('id', { ascending: true })
        .range(from, from + 999);
      if (error) throw error;
      for (const row of data || []) ids.add(String(row.id));
      if (!data || data.length < 1000) break;
    }
  }
  return ids;
}

/**
 * Row filter for rows that hang on a wave (submissions, photos): resolves the
 * archived wave ids once and returns a predicate on welle_id.
 */
export async function waveRowFilter(client: SupabaseClient, scope: ArchiveScope) {
  if (scope.kind === 'all') return (_welleId: unknown) => true;
  if (scope.kind === 'archive') {
    const inside = await archivedWaveIds(client, [scope.archive]);
    return (welleId: unknown) => inside.has(String(welleId));
  }
  const hidden = await archivedWaveIds(client, scope.archives);
  return (welleId: unknown) => !hidden.has(String(welleId));
}

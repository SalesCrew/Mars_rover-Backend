import { Router, Response } from 'express';
import { AuthRequest, requireAdmin, requireAdminRead } from '../middleware/auth';
import { createFreshClient } from '../config/supabase';
import { sendInternalError } from '../utils/httpErrors';
import { ARCHIVE_SELECT, loadActiveArchives } from '../utils/dataArchive';

// Jahresabschluss: list, preview, close a year, undo. Closing a year only
// records the period; no business row is changed or deleted (see migration
// 20261211100000_year_archive.sql). Every write goes through one SQL function
// that re-checks admin role, period, typed confirmation and preview counts.
const router = Router();

const YEAR = /^\d{4}$/;
const DATE = /^\d{4}-\d{2}-\d{2}$/;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

// Errors raised by the SQL functions carry German messages meant for the admin.
const SQL_STATUS: Record<string, number> = { '22023': 400, '42501': 403, '23505': 409, '40001': 409 };
function sendSqlError(res: Response, error: any) {
  const status = SQL_STATUS[String(error?.code || '')];
  if (status) return res.status(status).json({ error: String(error.message || 'Anfrage abgelehnt.') });
  console.error('Data archive operation failed');
  return sendInternalError(res);
}

const parsePeriod = (body: any) => {
  const year = typeof body?.year === 'number' ? String(body.year) : String(body?.year ?? '');
  const periodEnd = String(body?.period_end ?? '');
  if (!YEAR.test(year) || !DATE.test(periodEnd)) return null;
  return { year: Number(year), periodEnd };
};

router.get('/', requireAdminRead, async (req: AuthRequest, res: Response) => {
  try {
    const client = createFreshClient();
    const archives = await loadActiveArchives(client);
    if (req.user?.role !== 'admin') return res.json({ archives });
    const { data: history, error } = await client
      .from('data_archives')
      .select(`${ARCHIVE_SELECT}, restored_at, restored_by`)
      .order('created_at', { ascending: false });
    if (error && !['42P01', 'PGRST205'].includes(String(error.code))) throw error;
    const userIds = [...new Set((history || []).flatMap((a: any) => [a.created_by, a.restored_by]).filter(Boolean))];
    const names = new Map<string, string>();
    if (userIds.length) {
      const { data: users, error: usersError } = await client.from('users').select('id, first_name, last_name').in('id', userIds);
      if (usersError) throw usersError;
      for (const u of users || []) names.set(u.id, [u.first_name, u.last_name].filter(Boolean).join(' '));
    }
    res.json({
      archives,
      history: (history || []).map((a: any) => ({
        ...a,
        created_by_name: names.get(a.created_by) || null,
        restored_by_name: a.restored_by ? names.get(a.restored_by) || null : null,
      })),
    });
  } catch {
    console.error('Error loading data archives');
    sendInternalError(res);
  }
});

router.post('/preview', requireAdmin, async (req: AuthRequest, res: Response) => {
  const period = parsePeriod(req.body);
  if (!period) return res.status(400).json({ error: 'Jahr und Enddatum sind erforderlich.' });
  const { data, error } = await createFreshClient().rpc('preview_data_archive', {
    p_year: period.year,
    p_period_end: period.periodEnd,
  });
  if (error) return sendSqlError(res, error);
  res.json(data);
});

router.post('/', requireAdmin, async (req: AuthRequest, res: Response) => {
  const period = parsePeriod(req.body);
  const expected = req.body?.expected;
  if (!period || !expected || typeof expected !== 'object' || Array.isArray(expected)) {
    return res.status(400).json({ error: 'Bitte zuerst die Vorschau laden.' });
  }
  const { data, error } = await createFreshClient().rpc('create_data_archive', {
    p_actor: req.user!.id,
    p_year: period.year,
    p_period_end: period.periodEnd,
    p_confirmation: String(req.body?.confirmation ?? '').trim(),
    p_expected: expected,
  });
  if (error) return sendSqlError(res, error);
  console.log(`Data archive created for ${period.year} until ${period.periodEnd}`);
  res.status(201).json(data);
});

router.post('/:id/restore', requireAdmin, async (req: AuthRequest, res: Response) => {
  if (!UUID.test(req.params.id)) return res.status(400).json({ error: 'Ungültiges Archiv.' });
  const { data, error } = await createFreshClient().rpc('restore_data_archive', {
    p_actor: req.user!.id,
    p_archive_id: req.params.id,
    p_confirmation: String(req.body?.confirmation ?? '').trim(),
  });
  if (error) return sendSqlError(res, error);
  console.log('Data archive restored');
  res.json(data);
});

export default router;

import { Router } from 'express';
import { AuthRequest, getAuthenticatedGlId, requireAdmin, requireSelfOrAdmin } from '../middleware/auth';
import { createFreshClient } from '../config/supabase';
import { sendInternalError } from '../utils/httpErrors';
import { dayTimeMinutes, isVehicleUsage, normalizeDayRepairTime, validDayDate } from '../utils/dayVehicle';

const router = Router();
const today = () => new Intl.DateTimeFormat('en-CA', { timeZone: 'Europe/Vienna', year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date());
const owner = (req: AuthRequest) => req.user?.role === 'admin' ? req.body.gebietsleiter_id : getAuthenticatedGlId(req.user);

router.patch('/day-tracking/vehicle-use', requireSelfOrAdmin(req => req.body.gebietsleiter_id), async (req: AuthRequest, res) => {
  try {
    const glId = owner(req);
    const { date, vehicle_usage, updated_at, vehicle_start_time, vehicle_usage_version } = req.body;
    if (!glId || !validDayDate(date) || date > today() || !isVehicleUsage(vehicle_usage) || !updated_at || !Number.isSafeInteger(vehicle_usage_version)) {
      return res.status(400).json({ error: 'Datum, Autonutzung und aktueller Stand sind erforderlich.' });
    }
    const client = createFreshClient();
    const { data: day, error } = await client.from('fb_day_tracking').select('*').eq('gebietsleiter_id', glId).eq('tracking_date', date).maybeSingle();
    if (error) throw error;
    if (!day || day.status !== 'active') return res.status(409).json({ error: 'Nur ein offener Tag kann geändert werden.' });
    if (day.updated_at !== updated_at || day.vehicle_usage_version !== vehicle_usage_version) return res.status(409).json({ error: 'Der Tag wurde inzwischen geändert. Bitte neu laden.' });
    // Anchor the first actual use of the car, not the start of a no-car morning.
    let start = day.vehicle_start_time;
    if (vehicle_usage === 'with_car' && !start) {
      start = vehicle_start_time || new Intl.DateTimeFormat('en-GB', { timeZone: 'Europe/Vienna', hour: '2-digit', minute: '2-digit', hour12: false }).format(new Date());
      if (dayTimeMinutes(start) === null || dayTimeMinutes(start)! < dayTimeMinutes(day.day_start_time)!) return res.status(400).json({ error: 'Beginn der Autonutzung ist ungültig.' });
    }
    const { data, error: updateError } = await client.from('fb_day_tracking').update({
      vehicle_usage, vehicle_start_time: start, vehicle_usage_version: day.vehicle_usage_version + 1,
      skipped_first_fahrzeit: vehicle_usage === 'with_car' && day.vehicle_usage !== 'with_car' ? false : day.skipped_first_fahrzeit,
      vehicle_usage_confirmed_at: new Date().toISOString(), vehicle_usage_confirmed_by: req.user!.id,
      km_stand_start_deferred: vehicle_usage !== 'without_car' && day.km_stand_start == null,
    }).eq('id', day.id).eq('updated_at', day.updated_at).eq('vehicle_usage_version', day.vehicle_usage_version).eq('status', 'active').select('*').maybeSingle();
    if (updateError) throw updateError;
    if (!data) return res.status(409).json({ error: 'Der Tag wurde inzwischen geändert. Bitte neu laden.' });
    res.json(data);
  } catch { sendInternalError(res); }
});

// Explicit, reviewed repair of a missing historical day; never a bulk backfill.
router.post('/day-tracking/repair', requireSelfOrAdmin(req => req.body.gebietsleiter_id), async (req: AuthRequest, res) => {
  try {
    const glId = owner(req);
    const { date, vehicle_usage, km_stand_start, km_stand_end } = req.body;
    const day_start_time = normalizeDayRepairTime(req.body.day_start_time);
    const day_end_time = normalizeDayRepairTime(req.body.day_end_time);
    const start = dayTimeMinutes(day_start_time), end = dayTimeMinutes(day_end_time);
    if (!glId || !validDayDate(date) || date > today() || !['with_car','without_car'].includes(vehicle_usage)) {
      return res.status(400).json({ error: 'Bitte Datum und Autonutzung bestätigen.' });
    }
    if (start === null || end === null) return res.status(400).json({ error: 'Bitte gültige Arbeitszeiten eingeben, z. B. 09:15 oder 0915.', code: 'INVALID_DAY_TIMES' });
    if (end <= start) return res.status(400).json({ error: 'Das Arbeitsende muss nach dem Arbeitsbeginn liegen.', code: 'INVALID_DAY_TIME_ORDER' });
    const km = (v: unknown) => v !== null && v !== undefined && v !== '' && Number.isFinite(Number(v)) && Number(v) >= 0 ? Number(v) : null;
    const kmStart = km(km_stand_start), kmEnd = km(km_stand_end);
    if (vehicle_usage === 'with_car' && (kmStart === null || kmEnd === null || kmEnd < kmStart)) return res.status(400).json({ error: 'Gültige Start- und End-KM sind erforderlich.' });
    const client = createFreshClient();
    const { data: existing, error: readError } = await client.from('fb_day_tracking').select('id').eq('gebietsleiter_id', glId).eq('tracking_date', date).maybeSingle();
    if (readError) throw readError;
    if (existing) return res.status(409).json({ error: 'Tagesdaten existieren bereits. Bitte neu laden.' });
    const { data: entries, error: entryError } = await client.from('fb_zusatz_zeiterfassung').select('id, reason, zeit_von, zeit_bis, is_work_time_deduction').eq('gebietsleiter_id', glId).eq('entry_date', date);
    if (entryError) throw entryError;
    const { data: visits, error: visitError } = await client.from('fb_zeiterfassung_submissions').select('id').eq('gebietsleiter_id', glId)
      .gte('created_at', `${date}T00:00:00`).lt('created_at', `${date}T23:59:59`).limit(1);
    if (visitError) throw visitError;
    if (visits?.length) return res.status(400).json({ error: 'Ein Tag mit Marktbesuchen muss vom Admin geprüft werden.' });
    // This correction is for days entered through Zusatz-Zeiterfassung.
    if (!entries?.length) return res.status(400).json({ error: 'Für diesen Tag sind keine Zusatzeinträge vorhanden.' });
    const breaks = entries.filter(e => e.is_work_time_deduction || ['pause','unterbrechung'].includes(e.reason)).map(e => {
      const a = dayTimeMinutes(e.zeit_von), b = dayTimeMinutes(e.zeit_bis);
      return a === null || b === null ? null : [Math.max(start,a), Math.min(end,b)];
    }).filter((v): v is number[] => !!v && v[1] > v[0]).sort((a,b) => a[0]-b[0]);
    let breakMins = 0, boundary = start;
    for (const [a,b] of breaks) { breakMins += Math.max(0,b-Math.max(a,boundary)); boundary=Math.max(boundary,b); }
    const interval = (m: number) => `${Math.floor(m/60)}:${String(m%60).padStart(2,'0')}:00`;
    const { data, error } = await client.from('fb_day_tracking').insert({
      gebietsleiter_id: glId, tracking_date: date, day_start_time, day_end_time,
      vehicle_usage, vehicle_start_time: vehicle_usage === 'with_car' ? day_start_time : null,
      vehicle_usage_confirmed_at: new Date().toISOString(), vehicle_usage_confirmed_by: req.user!.id,
      skipped_first_fahrzeit: vehicle_usage === 'without_car', status: 'completed',
      km_stand_start: vehicle_usage === 'with_car' ? kmStart : null, km_stand_end: vehicle_usage === 'with_car' ? kmEnd : null,
      km_stand_start_deferred: false, total_unterbrechung: interval(breakMins), total_arbeitszeit: interval(end-start-breakMins),
      total_fahrzeit: vehicle_usage === 'without_car' ? '0:00:00' : null, markets_visited: 0,
      // No invented visit/travel totals for historical Zusatz-only days.
    }).select('*').single();
    if (error?.code === '23505') return res.status(409).json({ error: 'Tagesdaten existieren bereits. Bitte neu laden.' });
    if (error) throw error;
    res.status(201).json(data);
  } catch { sendInternalError(res); }
});

// Admin-only undo of a day that was ended by mistake. Only today's day, so a
// GL can continue it; start, vehicle decision, start KM and all entries stay.
// Everything the end step wrote is cleared and recomputed when the GL ends again.
router.post('/day-tracking/reopen', requireAdmin, async (req: AuthRequest, res) => {
  try {
    const { gebietsleiter_id: glId, date, updated_at } = req.body;
    if (typeof glId !== 'string' || !glId || !validDayDate(date) || typeof updated_at !== 'string' || !updated_at) {
      return res.status(400).json({ error: 'GL, Datum und aktueller Stand sind erforderlich.' });
    }
    if (date !== today()) return res.status(400).json({ error: 'Nur der heutige Tag kann wieder geöffnet werden.', code: 'REOPEN_ONLY_TODAY' });
    const client = createFreshClient();
    const { data: day, error } = await client.from('fb_day_tracking').select('*').eq('gebietsleiter_id', glId).eq('tracking_date', date).maybeSingle();
    if (error) throw error;
    if (!day || !['completed', 'force_closed'].includes(day.status)) return res.status(409).json({ error: 'Dieser Tag ist nicht beendet.', code: 'DAY_NOT_ENDED' });
    if (day.updated_at !== updated_at) return res.status(409).json({ error: 'Der Tag wurde inzwischen geändert. Bitte neu laden.', code: 'DAY_CHANGED' });
    const { data, error: updateError } = await client.from('fb_day_tracking').update({
      status: 'active', day_end_time: null, km_stand_end: null,
      total_fahrzeit: null, total_besuchszeit: null, total_unterbrechung: null, total_arbeitszeit: null,
      km_stand_start_deferred: day.vehicle_usage !== 'without_car' && day.km_stand_start == null,
    }).eq('id', day.id).eq('updated_at', day.updated_at).eq('status', day.status).select('*').maybeSingle();
    if (updateError) throw updateError;
    if (!data) return res.status(409).json({ error: 'Der Tag wurde inzwischen geändert. Bitte neu laden.', code: 'DAY_CHANGED' });
    res.json(data);
  } catch { sendInternalError(res); }
});

export default router;

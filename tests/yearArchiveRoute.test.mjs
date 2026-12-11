import assert from 'node:assert/strict';
import { before, after, test } from 'node:test';
import ExcelJS from 'exceljs';
import {
  createYearArchiveHarness, SEED, dayTrackingSeed, ARCHIVE_YEAR, ARCHIVE_END,
  adminId, customerId, glId, uid,
} from './helpers/yearArchiveHarness.mjs';

// Jahresabschluss end to end against the real routers, the real migration and
// the production table structure, with synthetic data in a local PGlite only.

let h, admin, customer, gl;
const archived = {
  waves: SEED.waves.filter(w => w.in).map(w => w.id),
  vorverkauf: SEED.vorverkauf.filter(v => v.in).map(v => v.id),
  nara: SEED.nara.filter(n => n.in).map(n => n.id),
  visits: SEED.visits.filter(v => v.in).map(v => v.id),
  zusatz: SEED.zusatz.filter(z => z.in).map(z => z.id),
};
const days = dayTrackingSeed();
const expectedCounts = {
  wellen: SEED.waves.filter(w => w.in && !w.deleted).length,
  wellen_submissions: SEED.waves.filter(w => w.in).length * 3,
  wellen_photos: SEED.waves.filter(w => w.in).length,
  vorverkauf_entries: archived.vorverkauf.length,
  nara_incentive_submissions: archived.nara.length,
  fb_responses: SEED.responses.filter(r => r.in).length,
  fb_zeiterfassung_submissions: archived.visits.length,
  fb_zusatz_zeiterfassung: archived.zusatz.length,
  fb_day_tracking: days.filter(d => d.in).length,
};
const viennaToday = () => new Intl.DateTimeFormat('en-CA', { timeZone: 'Europe/Vienna' }).format(new Date());

before(async () => {
  h = await createYearArchiveHarness();
  admin = h.tokenFor(adminId);
  customer = h.tokenFor(customerId);
  gl = h.tokenFor(glId);
});
after(async () => { await h?.close(); });

const call = async (path, { token = admin, method = 'GET', body } = {}) => {
  const r = await fetch(h.base + path, {
    method,
    headers: { ...(token ? { Authorization: 'Bearer ' + token } : {}), ...(body ? { 'Content-Type': 'application/json' } : {}) },
    ...(body ? { body: JSON.stringify(body) } : {}),
  });
  const type = r.headers.get('content-type') || '';
  return { status: r.status, data: type.includes('json') ? await r.json() : Buffer.from(await r.arrayBuffer()) };
};
const ids = list => new Set(list.map(x => x.id));
const preview = (body = { year: ARCHIVE_YEAR, period_end: ARCHIVE_END }, token = admin) => call('/data-archives/preview', { method: 'POST', body, token });
const create = (body, token = admin) => call('/data-archives', { method: 'POST', body, token });
const restore = (id, confirmation, token = admin) => call(`/data-archives/${id}/restore`, { method: 'POST', body: { confirmation }, token });
const businessWrites = () => h.writes.filter(w => w.method !== 'RPC');

async function exportCells(filters) {
  const r = await call('/export/custom', {
    method: 'POST',
    body: {
      datasets: ['vorverkauf_entries', 'wellen_submissions'],
      columns: { vorverkauf_entries: ['id', 'created_at'], wellen_submissions: ['welle_name', 'created_at'] },
      filters,
      options: { fileName: 'test.xlsx' },
    },
  });
  assert.equal(r.status, 200, 'export status');
  const workbook = new ExcelJS.Workbook();
  await workbook.xlsx.load(r.data);
  const cells = new Set();
  workbook.eachSheet(sheet => sheet.eachRow(row => row.eachCell(cell => cells.add(String(cell.value)))));
  return cells;
}

let archiveId;
let fingerprintBefore;

test('preview counts match the synthetic data, including Vienna day boundaries, and change nothing', async () => {
  fingerprintBefore = await h.fingerprint();
  const r = await preview();
  assert.equal(r.status, 200);
  assert.deepEqual(r.data.counts, expectedCounts);
  assert.equal(r.data.period_start, '2026-01-01');
  assert.equal(r.data.period_end, ARCHIVE_END);
  assert.equal(r.data.existing_archive_id, null);
  assert.deepEqual(businessWrites(), []);
  assert.deepEqual(await h.fingerprint(), fingerprintBefore);
});

test('before closing a year every list shows all rows', async () => {
  assert.equal((await call('/vorverkauf')).data.length, SEED.vorverkauf.length);
  assert.equal((await call('/fragebogen/day-tracking-all')).data.length, days.length);
  assert.equal((await call('/activities')).data.length, SEED.waves.length * 3 + SEED.vorverkauf.length + SEED.nara.length);
});

test('only admins may preview, close or undo; GL, customer and anonymous are refused', async () => {
  for (const token of [gl, customer]) {
    assert.equal((await preview(undefined, token)).status, 403);
    assert.equal((await create({ year: ARCHIVE_YEAR, period_end: ARCHIVE_END, confirmation: '2026', expected: expectedCounts }, token)).status, 403);
  }
  assert.equal((await preview(undefined, null)).status, 401);
  assert.equal((await call('/data-archives', { token: gl })).status, 403);
  assert.equal((await h.db.query('SELECT count(*)::int n FROM data_archives')).rows[0].n, 0);
});

test('invalid periods, confirmations and stale previews are rejected without any change', async () => {
  const today = viennaToday();
  const cases = [
    [{ year: ARCHIVE_YEAR, period_end: today }, 400],                 // end must be before today
    [{ year: ARCHIVE_YEAR, period_end: '2025-12-31' }, 400],          // end outside the year
    [{ year: 2019, period_end: '2019-12-31' }, 400],                  // year out of range
    [{ year: Number(today.slice(0, 4)) + 1, period_end: `${Number(today.slice(0, 4)) + 1}-01-01` }, 400],
    [{ year: 'abc', period_end: ARCHIVE_END }, 400],
    [{ year: ARCHIVE_YEAR, period_end: '30.11.2026' }, 400],
  ];
  for (const [body, status] of cases) assert.equal((await preview(body)).status, status, JSON.stringify(body));

  const base = { year: ARCHIVE_YEAR, period_end: ARCHIVE_END, expected: expectedCounts };
  assert.equal((await create({ ...base, confirmation: '2025' })).status, 400);
  assert.equal((await create({ ...base, confirmation: '' })).status, 400);
  assert.equal((await create({ ...base, confirmation: 'ja' })).status, 400);
  assert.equal((await create({ year: ARCHIVE_YEAR, period_end: ARCHIVE_END, confirmation: '2026' })).status, 400);
  const stale = await create({ ...base, confirmation: '2026', expected: { ...expectedCounts, vorverkauf_entries: expectedCounts.vorverkauf_entries - 1 } });
  assert.equal(stale.status, 409);
  assert.match(stale.data.error, /Vorschau/);
  const missingKey = { ...expectedCounts }; delete missingKey.fb_day_tracking;
  assert.equal((await create({ ...base, confirmation: '2026', expected: missingKey })).status, 409);
  // A year without any data cannot be closed.
  const empty = await preview({ year: 2021, period_end: '2021-12-31' });
  assert.equal(empty.status, 200);
  assert.equal(Object.values(empty.data.counts).reduce((a, b) => a + b, 0), 0);
  assert.equal((await create({ year: 2021, period_end: '2021-12-31', confirmation: '2021', expected: empty.data.counts })).status, 400);

  assert.equal((await h.db.query('SELECT count(*)::int n FROM data_archives')).rows[0].n, 0);
  assert.deepEqual(businessWrites(), []);
  assert.deepEqual(await h.fingerprint(), fingerprintBefore);
});

test('closing the year records the period only; no business row changes', async () => {
  const p = await preview();
  const r = await create({ year: ARCHIVE_YEAR, period_end: ARCHIVE_END, confirmation: ' 2026 ', expected: p.data.counts });
  assert.equal(r.status, 201);
  archiveId = r.data.id;
  assert.equal(r.data.label, '2026');
  assert.equal(r.data.period_start, '2026-01-01');
  assert.equal(r.data.period_end, ARCHIVE_END);
  assert.equal(r.data.created_by, adminId);
  assert.deepEqual(r.data.summary, expectedCounts);
  // A second close of the same year is refused while the first is active.
  assert.equal((await create({ year: ARCHIVE_YEAR, period_end: '2026-10-31', confirmation: '2026', expected: p.data.counts })).status, 409);
  const again = await preview();
  assert.equal(again.data.existing_archive_id, archiveId);
  assert.equal(again.data.existing_period_end, ARCHIVE_END);

  assert.deepEqual(businessWrites(), []);
  assert.deepEqual(await h.fingerprint(), fingerprintBefore);
  const list = await call('/data-archives');
  assert.equal(list.data.archives.length, 1);
  assert.equal(list.data.history.length, 1);
  assert.equal(list.data.history[0].created_by_name, 'Alex Admin');
});

test('admin lists hide the closed year by default and return exactly that year on request', async () => {
  const q = `?archive=${archiveId}`;
  const vv = await call('/vorverkauf'), vvA = await call('/vorverkauf' + q);
  assert.deepEqual(ids(vv.data), new Set(SEED.vorverkauf.filter(v => !v.in).map(v => v.id)));
  assert.deepEqual(ids(vvA.data), new Set(archived.vorverkauf));

  const nara = await call('/nara-incentive'), naraA = await call('/nara-incentive' + q);
  const naraIds = list => new Set((Array.isArray(list) ? list : list.submissions || []).map(x => x.id));
  assert.deepEqual(naraIds(nara.data), new Set(SEED.nara.filter(n => !n.in).map(n => n.id)));
  assert.deepEqual(naraIds(naraA.data), new Set(archived.nara));

  const waves = await call('/wellen'), wavesA = await call('/wellen' + q);
  assert.deepEqual(ids(waves.data), new Set(SEED.waves.filter(w => !w.in && !w.deleted).map(w => w.id)));
  assert.deepEqual(ids(wavesA.data), new Set(SEED.waves.filter(w => w.in && !w.deleted).map(w => w.id)));
  for (const w of wavesA.data) assert.equal(w.status, 'past');

  const dash = await call('/wellen/dashboard/waves'), dashA = await call('/wellen/dashboard/waves' + q);
  assert.equal(dash.status, 200);
  for (const w of dash.data) assert.ok(!archived.waves.includes(w.id), 'archived wave on dashboard');
  assert.deepEqual(ids(dashA.data), new Set(SEED.waves.filter(w => w.in && !w.deleted).map(w => w.id)));
  for (const w of dashA.data) assert.equal(w.status, 'finished');
  assert.equal((await call('/wellen/dashboard/chain-averages' + q)).status, 200);

  const visits = await call('/fragebogen/zeiterfassung/admin'), visitsA = await call('/fragebogen/zeiterfassung/admin' + q);
  assert.deepEqual(ids(visits.data), new Set(SEED.visits.filter(v => !v.in).map(v => v.id)));
  assert.deepEqual(ids(visitsA.data), new Set(archived.visits));

  const zusatz = await call('/fragebogen/zusatz-zeiterfassung-all'), zusatzA = await call('/fragebogen/zusatz-zeiterfassung-all' + q);
  assert.deepEqual(ids(zusatz.data), new Set(SEED.zusatz.filter(z => !z.in).map(z => z.id)));
  assert.deepEqual(ids(zusatzA.data), new Set(archived.zusatz));

  // More than 1000 archived days: the list pages through all of them.
  const dt = await call('/fragebogen/day-tracking-all'), dtA = await call('/fragebogen/day-tracking-all' + q);
  assert.equal(dt.data.length, days.filter(d => !d.in).length);
  assert.equal(dtA.data.length, expectedCounts.fb_day_tracking);
  assert.ok(dtA.data.length > 1000);
  assert.ok(dtA.data.every(d => d.tracking_date >= '2026-01-01' && d.tracking_date <= ARCHIVE_END));
  assert.equal(new Set(dtA.data.map(d => d.gebietsleiter_id + d.tracking_date)).size, dtA.data.length, 'no duplicates across pages');

  const activities = await call('/activities');
  assert.equal(activities.data.length, (SEED.waves.length - archived.waves.length) * 3 + (SEED.vorverkauf.length - archived.vorverkauf.length) + (SEED.nara.length - archived.nara.length));
});

test('an explicit date range always includes closed days', async () => {
  const dt = await call('/fragebogen/day-tracking-all?start_date=2026-11-01&end_date=2026-12-10');
  assert.equal(dt.data.length, days.filter(d => d.date >= '2026-11-01' && d.date <= '2026-12-10').length);
  const zusatz = await call('/fragebogen/zusatz-zeiterfassung-all?start_date=2026-11-30&end_date=2026-12-01');
  assert.deepEqual(ids(zusatz.data), new Set([uid(600), uid(601)]));
  const visits = await call('/fragebogen/zeiterfassung/admin?start_date=2026-05-01&end_date=2026-12-31');
  assert.ok(ids(visits.data).has(uid(500)));
});

test('the dashboard export leaves the closed year out unless it is chosen or a date range is set', async () => {
  const current = await exportCells({});
  for (const id of archived.vorverkauf) assert.ok(!current.has(id), 'archived entry in default export');
  for (const v of SEED.vorverkauf.filter(v => !v.in)) assert.ok(current.has(v.id));
  for (const w of SEED.waves.filter(w => w.in)) assert.ok(!current.has(w.name), 'archived wave in default export: ' + w.name);
  assert.ok(current.has('Laufende Welle'));

  const year = await exportCells({ archiveId });
  for (const id of archived.vorverkauf) assert.ok(year.has(id));
  for (const v of SEED.vorverkauf.filter(v => !v.in)) assert.ok(!year.has(v.id), 'current entry in archive export');
  assert.ok(year.has('Welle Q1 2026'));
  assert.ok(!year.has('Laufende Welle'));

  const range = await exportCells({ dateRange: { start: '2026-01-01', end: '2026-12-31' } });
  assert.ok(range.has(uid(202)));
  assert.ok(range.has(uid(206)));
});

test('GL requests are never filtered and cannot ask for an archive', async () => {
  const own = await call('/vorverkauf', { token: gl });
  assert.equal(own.status, 200);
  assert.deepEqual(ids(own.data), new Set(SEED.vorverkauf.map(v => v.id)));
  assert.equal((await call('/vorverkauf?archive=' + archiveId, { token: gl })).status, 403);
});

test('customers see the closed year read-only through their page permissions', async () => {
  const list = await call('/data-archives', { token: customer });
  assert.equal(list.status, 200);
  assert.equal(list.data.archives.length, 1);
  assert.equal(list.data.history, undefined);
  const year = await call('/vorverkauf?archive=' + archiveId, { token: customer });
  assert.equal(year.status, 200);
  assert.deepEqual(ids(year.data), new Set(archived.vorverkauf));
  assert.equal((await restore(archiveId, '2026', customer)).status, 403);
});

test('unknown or malformed archive ids are refused', async () => {
  assert.equal((await call('/vorverkauf?archive=nope')).status, 400);
  assert.equal((await call('/vorverkauf?archive=' + uid(9999))).status, 404);
  assert.equal((await call('/fragebogen/day-tracking-all?archive=' + uid(9999))).status, 404);
  assert.equal((await restore('nope', '2026')).status, 400);
});

test('the archive row cannot be deleted or edited directly', async () => {
  await assert.rejects(h.db.query('DELETE FROM data_archives WHERE id=$1', [archiveId]), /nicht gelöscht/);
  await assert.rejects(h.db.query(`UPDATE data_archives SET period_end='2026-10-31' WHERE id=$1`, [archiveId]), /nicht verändert/);
  await assert.rejects(h.db.query(`UPDATE data_archives SET summary='{}' WHERE id=$1`, [archiveId]), /nicht verändert/);
  await assert.rejects(h.db.query(`INSERT INTO data_archives(label, period_start, period_end, summary, created_by) VALUES ('2026','2026-01-01','2026-06-30','{}',$1)`, [adminId]), /duplicate key|unique/);
  await assert.rejects(h.db.query(`INSERT INTO data_archives(label, period_start, period_end, summary, created_by) VALUES ('2025','2025-02-01','2025-06-30','{}',$1)`, [adminId]), /data_archives_year_start/);
  await assert.rejects(h.db.query(`INSERT INTO data_archives(label, period_start, period_end, summary, created_by) VALUES ('2025','2025-01-01','2026-01-31','{}',$1)`, [adminId]), /data_archives_same_year/);
  // The SQL functions check the actor themselves, independent of the route guard.
  await assert.rejects(h.db.query(`SELECT public.restore_data_archive($1,$2,'2026')`, [glId, archiveId]), /Nur Admins/);
  await assert.rejects(h.db.query(`SELECT public.create_data_archive($1,2025,'2025-12-31','2025','{}'::jsonb)`, [customerId]), /Nur Admins/);
});

test('undo brings everything back unchanged, keeps the audit row, and the year can be closed again', async () => {
  assert.equal((await restore(archiveId, '2025')).status, 400);
  const r = await restore(archiveId, '2026');
  assert.equal(r.status, 200);
  assert.equal(r.data.restored_by, adminId);
  assert.ok(r.data.restored_at);
  assert.equal((await restore(archiveId, '2026')).status, 400);
  await assert.rejects(h.db.query(`UPDATE data_archives SET restored_at=NULL, restored_by=NULL WHERE id=$1`, [archiveId]), /rückgängig/);

  assert.equal((await call('/vorverkauf')).data.length, SEED.vorverkauf.length);
  assert.equal((await call('/fragebogen/day-tracking-all')).data.length, days.length);
  assert.equal((await call('/vorverkauf?archive=' + archiveId)).status, 404);
  assert.deepEqual(businessWrites(), []);
  assert.deepEqual(await h.fingerprint(), fingerprintBefore);

  const p = await preview({ year: ARCHIVE_YEAR, period_end: '2026-10-31' });
  assert.equal(p.data.existing_archive_id, null);
  const again = await create({ year: ARCHIVE_YEAR, period_end: '2026-10-31', confirmation: '2026', expected: p.data.counts });
  assert.equal(again.status, 201);
  const list = await call('/data-archives');
  assert.equal(list.data.archives.length, 1);
  assert.equal(list.data.archives[0].period_end, '2026-10-31');
  assert.equal(list.data.history.length, 2);
  assert.equal(list.data.history.find(a => a.id === archiveId).restored_by_name, 'Alex Admin');
  // 30.11. now belongs to the current data again.
  assert.ok(ids((await call('/fragebogen/zusatz-zeiterfassung-all')).data).has(uid(600)));
  assert.deepEqual(await h.fingerprint(), fingerprintBefore);
});

test('two simultaneous closes of the same year create exactly one archive', async () => {
  const active = (await call('/data-archives')).data.archives[0];
  assert.equal((await restore(active.id, '2026')).status, 200);
  const p = await preview();
  const body = { year: ARCHIVE_YEAR, period_end: ARCHIVE_END, confirmation: '2026', expected: p.data.counts };
  const results = await Promise.all([create(body), create(body), create(body)]);
  assert.deepEqual(results.map(r => r.status).sort(), [201, 409, 409]);
  assert.equal((await h.db.query('SELECT count(*)::int n FROM data_archives WHERE restored_at IS NULL')).rows[0].n, 1);
  assert.deepEqual(h.errors.filter(e => !/aktives Archiv|Vorschau|Bestätigung|Enddatum|Jahr|keine Daten|Kein aktives|Nur Admins/.test(e)), []);
});

import assert from 'node:assert/strict';
import { before, after, test, mock } from 'node:test';
import { createHomeofficeDayFixture, glId } from './helpers/homeofficeDayFixture.mjs';
import { adminId, customerId } from './helpers/customerAccessHarness.mjs';

// Synthetic data in a local PGlite database only.
let h, glToken, adminToken;
const date = '2026-12-03';
before(async () => {
  mock.timers.enable({ apis: ['Date'], now: new Date(date + 'T12:00:00Z') });
  h = await createHomeofficeDayFixture();
  glToken = h.tokenFor(glId);
  adminToken = h.tokenFor(adminId);
});
after(async () => { await h?.close(); mock.timers.reset(); });

const call = async (path, body, method = 'POST', auth = glToken) => {
  // The mocked clock also drives PGlite's clock; advance it so each write gets its own updated_at.
  mock.timers.tick(1000);
  const r = await fetch(h.base + '/fragebogen/' + path, {
    method,
    headers: { 'Content-Type': 'application/json', ...(auth ? { Authorization: 'Bearer ' + auth } : {}) },
    ...(body ? { body: JSON.stringify(body) } : {}),
  });
  return { status: r.status, data: await r.json() };
};
const start = (usage = 'without_car', extra = {}) => call('day-tracking/start', { gebietsleiter_id: glId, start_time: '08:49', vehicle_usage: usage, ...extra });
const end = (extra = {}) => call('day-tracking/end', { gebietsleiter_id: glId, end_time: '10:34', ...extra });
const status = () => call('day-tracking/status/' + glId, null, 'GET');
const listAll = () => call('day-tracking-all', null, 'GET', adminToken);
const reopen = (body, auth = adminToken) => call('day-tracking/reopen', { gebietsleiter_id: glId, date, ...body }, 'POST', auth);
const row = async () => (await h.db.query('SELECT * FROM fb_day_tracking WHERE gebietsleiter_id=$1 AND tracking_date=$2', [glId, date])).rows[0];

test('reported case: ended no-car day with deleted entries can be reopened by an admin and continued', async () => {
  await h.reset();
  assert.equal((await start()).status, 200);
  await h.db.query(`INSERT INTO fb_zusatz_zeiterfassung(gebietsleiter_id,entry_date,reason,zeit_von,zeit_bis) VALUES($1,$2,'homeoffice','08:49','10:30')`, [glId, date]);
  const ended = await end();
  assert.equal(ended.status, 200);
  assert.equal(ended.data.status, 'completed');
  await h.db.query('DELETE FROM fb_zusatz_zeiterfassung WHERE gebietsleiter_id=$1', [glId]);
  // Before the fix: a second start is refused and nothing can reopen the day.
  assert.equal((await start()).status, 400);

  const listed = (await listAll()).data.find(d => d.gebietsleiter_id === glId && d.tracking_date === date);
  assert.equal(listed.status, 'completed');
  assert.ok(listed.updated_at);
  const before = await row();
  const result = await reopen({ updated_at: listed.updated_at });
  assert.equal(result.status, 200);
  assert.equal(result.data.status, 'active');
  assert.equal(result.data.day_end_time, null);
  for (const key of ['total_fahrzeit', 'total_besuchszeit', 'total_unterbrechung', 'total_arbeitszeit', 'km_stand_end']) assert.equal(result.data[key], null, key);
  const after = await row();
  for (const key of ['id', 'day_start_time', 'vehicle_usage', 'vehicle_usage_version', 'vehicle_start_time', 'km_stand_start', 'skipped_first_fahrzeit', 'created_at']) {
    assert.deepEqual(after[key], before[key], key);
  }
  assert.equal(after.km_stand_start_deferred, false);

  // The GL app now loads an active day and can end it again normally.
  assert.equal((await status()).data.status, 'active');
  const again = await end({ end_time: '16:30' });
  assert.equal(again.status, 200);
  assert.equal(again.data.status, 'completed');
  assert.equal(again.data.day_end_time.slice(0, 5), '16:30');
  assert.equal((await h.db.query('SELECT count(*)::int n FROM fb_day_tracking')).rows[0].n, 1);
  assert.deepEqual(h.errors, []);
});

test('car day keeps its start reading, drops the end reading and needs a new one to close again', async () => {
  await h.reset();
  await start('with_car', { km_stand_start: 1000 });
  const ended = await end({ km_stand_end: 1020 });
  assert.equal(ended.status, 200);
  const result = await reopen({ updated_at: ended.data.updated_at });
  assert.equal(result.status, 200);
  assert.equal(Number(result.data.km_stand_start), 1000);
  assert.equal(result.data.km_stand_end, null);
  assert.equal(result.data.km_stand_start_deferred, false);
  assert.equal((await end({ end_time: '17:00' })).data.code, 'KM_END_REQUIRED');
  const closed = await end({ end_time: '17:00', km_stand_end: 1080 });
  assert.equal(closed.status, 200);
  assert.equal(Number(closed.data.km_stand_end), 1080);
});

test('force-closed day of today can be reopened as well', async () => {
  await h.reset();
  await start();
  const closed = await end({ force_close: true });
  assert.equal(closed.data.status, 'force_closed');
  const result = await reopen({ updated_at: closed.data.updated_at });
  assert.equal(result.status, 200);
  assert.equal(result.data.status, 'active');
});

test('stale, open, missing and past days are refused without any change', async () => {
  await h.reset();
  const open = (await start()).data;
  assert.equal((await reopen({ updated_at: open.updated_at })).data.code, 'DAY_NOT_ENDED');
  const ended = (await end()).data;
  const snapshot = await row();
  const stale = await reopen({ updated_at: open.updated_at });
  assert.equal(stale.status, 409);
  assert.equal(stale.data.code, 'DAY_CHANGED');
  assert.deepEqual(await row(), snapshot);

  assert.equal((await reopen({ updated_at: ended.updated_at, gebietsleiter_id: '00000000-0000-4000-8000-000000000099' })).data.code, 'DAY_NOT_ENDED');
  await h.db.query(`INSERT INTO fb_day_tracking(gebietsleiter_id,tracking_date,day_start_time,day_end_time,status,vehicle_usage) VALUES($1,'2026-12-02','08:00','16:00','completed','without_car')`, [glId]);
  const past = (await h.db.query(`SELECT * FROM fb_day_tracking WHERE tracking_date='2026-12-02'`)).rows[0];
  const pastResult = await reopen({ date: '2026-12-02', updated_at: new Date(past.updated_at).toISOString() });
  assert.equal(pastResult.status, 400);
  assert.equal(pastResult.data.code, 'REOPEN_ONLY_TODAY');
  assert.equal((await h.db.query(`SELECT status FROM fb_day_tracking WHERE tracking_date='2026-12-02'`)).rows[0].status, 'completed');
  for (const bad of [{ updated_at: '' }, { updated_at: ended.updated_at, date: '2026-13-01' }, { updated_at: ended.updated_at, gebietsleiter_id: '' }]) {
    assert.equal((await reopen(bad)).status, 400);
  }
  assert.deepEqual(await row(), snapshot);
});

test('only admins can reopen: anonymous, the GL itself and customers are refused', async () => {
  await h.reset();
  await start();
  const ended = (await end()).data;
  assert.equal((await reopen({ updated_at: ended.updated_at }, null)).status, 401);
  assert.equal((await reopen({ updated_at: ended.updated_at }, glToken)).status, 403);
  assert.equal((await reopen({ updated_at: ended.updated_at }, h.tokenFor(customerId))).status, 403);
  assert.equal((await row()).status, 'completed');
  assert.ok(h.writes.every(w => w.table === 'fb_day_tracking'));
});

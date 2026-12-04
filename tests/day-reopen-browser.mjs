import assert from 'node:assert/strict';
import { mock } from 'node:test';
import { createRequire } from 'node:module';
import { spawn } from 'node:child_process';
import { mkdir, writeFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { createHomeofficeDayFixture, glId } from './helpers/homeofficeDayFixture.mjs';
import { adminId } from './helpers/customerAccessHarness.mjs';

// Synthetic data in a local PGlite database only; external hosts are blocked.
const { chromium, webkit } = createRequire(import.meta.url)('/Users/kiliansternath/.cache/codex-runtimes/codex-primary-runtime/dependencies/node/node_modules/playwright');
const engine = process.argv.includes('--webkit') ? 'webkit' : 'chromium';
const now = '2026-12-04T11:00:00Z', today = '2026-12-04';
mock.timers.enable({ apis: ['Date'], now: new Date(now) });
const h = await createHomeofficeDayFixture();
const root = fileURLToPath(new URL('../../frontend/', import.meta.url));
const output = root + 'outputs/day-reopen-2026-12-04/' + engine;
await mkdir(output, { recursive: true });
const port = engine === 'webkit' ? 5233 : 5232, origin = 'http://127.0.0.1:' + port, config = output + '/vite.config.mjs';
await writeFile(config, 'export default ' + JSON.stringify({ root, envDir: false, define: { 'import.meta.env.VITE_API_URL': JSON.stringify(h.base) }, server: { host: '127.0.0.1', port, strictPort: true } }) + ';');
const vite = spawn(process.execPath, [root + 'node_modules/vite/bin/vite.js', '--config', config], { cwd: root, stdio: 'pipe' });
let log = '', browser, gl, admin;
const errors = [], checks = [], blocked = [], alerts = [];
vite.stdout.on('data', c => log += c); vite.stderr.on('data', c => log += c);
const url = (role, actor) => origin + '/tests/day-reopen-preview.html?role=' + role + '&actor=' + actor + '&token=' + encodeURIComponent(h.tokenFor(actor));
const day = async () => (await h.db.query('SELECT * FROM fb_day_tracking WHERE gebietsleiter_id=$1 AND tracking_date=$2', [glId, today])).rows[0];
const newPage = async (context) => {
  await context.route('**/*', r => {
    const u = new URL(r.request().url());
    if (u.hostname === 'fonts.googleapis.com') return r.fulfill({ status: 200, contentType: 'text/css', body: '' });
    if (['http:', 'https:'].includes(u.protocol) && !['127.0.0.1', 'localhost'].includes(u.hostname)) { blocked.push(u.origin); return r.abort(); }
    return r.continue();
  });
  const page = await context.newPage();
  page.setDefaultTimeout(15000);
  await page.clock.setFixedTime(new Date(now));
  page.on('pageerror', e => errors.push(e.message));
  return page;
};
const openProfile = async () => {
  await admin.goto(url('admin', adminId));
  await admin.getByText('Robin Gebietsleiter', { exact: true }).first().click();
  await admin.getByRole('heading', { name: 'Robin Gebietsleiter', exact: true }).waitFor();
};
try {
  for (let i = 0; i < 100; i++) { try { if ((await fetch(origin + '/tests/day-reopen-preview.html')).ok) break; } catch {} if (i === 99) throw Error(log); await new Promise(r => setTimeout(r, 100)); }
  browser = await (engine === 'webkit' ? webkit : chromium).launch({ headless: true });
  gl = await newPage(await browser.newContext({ viewport: { width: 390, height: 844 }, isMobile: engine === 'chromium', hasTouch: true, timezoneId: 'Europe/Vienna' }));
  admin = await newPage(await browser.newContext({ viewport: { width: 1280, height: 900 }, timezoneId: 'Europe/Vienna' }));
  gl.on('dialog', d => { alerts.push(d.message()); d.dismiss(); });

  // Reported state: earlier work history, today's no-car day ended at 10:34 and all of today's entries deleted.
  await h.reset();
  await h.db.query(`INSERT INTO fb_zeiterfassung_submissions(id,gebietsleiter_id,market_id,created_at,besuchszeit_von,besuchszeit_bis,besuchszeit_diff) VALUES(gen_random_uuid(),$1,'DEMO-1','2026-12-01T08:00:00Z','09:00','10:00','1:00:00')`, [glId]);
  await h.db.query(`INSERT INTO fb_day_tracking(gebietsleiter_id,tracking_date,day_start_time,day_end_time,status,vehicle_usage,skipped_first_fahrzeit,total_fahrzeit,total_besuchszeit,total_unterbrechung,total_arbeitszeit,markets_visited)
    VALUES($1,$2,'08:49','10:34','completed','without_car',true,'0:00:00','0:00:00','0:00:00','1:45:00',0)`, [glId, today]);

  await gl.goto(url('gl', glId));
  await gl.getByRole('button', { name: 'Tag starten', exact: true }).click();
  await gl.getByRole('textbox', { name: 'Startzeit', exact: true }).fill('12:00');
  const refused = gl.waitForResponse(r => r.url().endsWith('/day-tracking/start'));
  await gl.getByRole('button', { name: /Ohne Auto/ }).click();
  assert.equal((await refused).status(), 400);
  for (let i = 0; i < 50 && !alerts.length; i++) await new Promise(r => setTimeout(r, 100));
  assert.match(alerts[0] || '', /Fehler beim Starten des Tages/);
  assert.equal((await day()).status, 'completed');
  checks.push('reported bug reproduced in the real GL app: an ended day cannot be started again (400 + error alert), row unchanged');

  // Admin sees the action only in the GL profile header; a concurrent change is refused without writing.
  await openProfile();
  const chip = admin.getByRole('button', { name: /Heute beendet 10:34.*Tag wieder öffnen/ });
  await chip.waitFor();
  await admin.screenshot({ path: output + '/admin-header.png', animations: 'disabled' });
  await chip.click();
  const dialog = admin.getByRole('dialog', { name: 'Tag wieder öffnen?' });
  await dialog.waitFor();
  await dialog.getByText(/Das Tagesende von Robin Gebietsleiter heute um 10:34 wird aufgehoben/).waitFor();
  await admin.screenshot({ path: output + '/admin-confirm.png', animations: 'disabled' });
  mock.timers.tick(60_000);
  await h.db.query('UPDATE fb_day_tracking SET markets_visited=0 WHERE gebietsleiter_id=$1 AND tracking_date=$2', [glId, today]);
  const stale = await day();
  await dialog.getByRole('button', { name: 'Wieder öffnen', exact: true }).click();
  await dialog.getByRole('alert').filter({ hasText: 'Der Tag wurde inzwischen geändert. Bitte neu laden.' }).waitFor();
  await admin.screenshot({ path: output + '/admin-conflict.png', animations: 'disabled' });
  assert.deepEqual(await day(), stale);
  await dialog.getByRole('button', { name: 'Abbrechen', exact: true }).click();
  await dialog.waitFor({ state: 'hidden' });
  checks.push('admin profile header shows "Heute beendet 10:34 · Tag wieder öffnen"; a stale confirmation shows the conflict message and writes nothing');

  // After a reload the admin reopens the day; the action disappears and the row is open again.
  await openProfile();
  await chip.click();
  const reopened = admin.waitForResponse(r => r.url().endsWith('/day-tracking/reopen'));
  await dialog.getByRole('button', { name: 'Wieder öffnen', exact: true }).click();
  assert.equal((await reopened).status(), 200);
  await dialog.waitFor({ state: 'hidden' });
  await chip.waitFor({ state: 'hidden' });
  let row = await day();
  assert.equal(row.status, 'active');
  assert.equal(row.day_end_time, null);
  assert.equal(row.day_start_time.slice(0, 5), '08:49');
  assert.equal(row.vehicle_usage, 'without_car');
  await admin.screenshot({ path: output + '/admin-after.png', animations: 'disabled' });
  await admin.setViewportSize({ width: 390, height: 844 });
  await h.db.query(`UPDATE fb_day_tracking SET status='completed',day_end_time='10:34' WHERE gebietsleiter_id=$1 AND tracking_date=$2`, [glId, today]);
  await openProfile();
  await chip.waitFor();
  const box = await chip.boundingBox();
  assert.ok(box && box.x >= 0 && box.x + box.width <= 390 + 1, 'chip fits a narrow admin viewport');
  await admin.screenshot({ path: output + '/admin-header-narrow.png', animations: 'disabled' });
  await h.db.query(`UPDATE fb_day_tracking SET status='active',day_end_time=NULL WHERE gebietsleiter_id=$1 AND tracking_date=$2`, [glId, today]);
  checks.push('admin reopen keeps start time and vehicle choice, clears the end; header action also fits 390px');

  // The GL reloads the app, sees an open day and ends it normally again.
  await gl.reload();
  await gl.getByRole('button', { name: 'Tag beenden', exact: true }).click();
  await gl.getByRole('button', { name: 'Ja, Tag beenden', exact: true }).click();
  await gl.getByRole('heading', { name: 'Tag beenden', exact: true }).waitFor({ state: 'hidden' });
  row = await day();
  assert.equal(row.status, 'completed');
  assert.equal(row.day_end_time.slice(0, 5), '12:00');
  assert.equal((await h.db.query('SELECT count(*)::int n FROM fb_day_tracking WHERE gebietsleiter_id=$1', [glId])).rows[0].n, 1);
  await gl.screenshot({ path: output + '/gl-after-end.png', animations: 'disabled' });
  checks.push('GL continues the reopened day after a reload and ends it again at 12:00 in the real app; still one row for the day');

  assert.deepEqual(errors, []);
  assert.deepEqual(h.errors, []);
  assert.deepEqual(blocked, []);
  await writeFile(output + '/result.json', JSON.stringify({ ok: true, engine, syntheticOnly: true, checks, alerts, errors, blocked, productionBusinessRequests: 0 }, null, 2));
  console.log(JSON.stringify({ ok: true, engine, checks, output }));
} catch (error) {
  console.error('BROWSER FAILURE', error);
  await admin?.screenshot({ path: output + '/failure-admin.png', fullPage: true });
  await gl?.screenshot({ path: output + '/failure-gl.png', fullPage: true });
  console.error(log.slice(-1500));
  process.exitCode = 1;
} finally {
  await browser?.close();
  vite.kill('SIGTERM');
  await h.close();
  mock.timers.reset();
}

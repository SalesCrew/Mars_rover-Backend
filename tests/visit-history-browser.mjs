import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { spawn } from 'node:child_process';
import { mkdir, writeFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import {
  createVisitHistoryFixture,
  glId,
} from './helpers/visitHistoryFixture.mjs';
const { chromium } = createRequire(import.meta.url)(
  '/Users/kiliansternath/.cache/codex-runtimes/codex-primary-runtime/dependencies/node/node_modules/playwright'
);
const root = fileURLToPath(new URL('../../frontend/', import.meta.url));
const output = root + 'outputs/visit-history-e2e';
await mkdir(output, { recursive: true });
const h = await createVisitHistoryFixture();
await h.seed();
const before = (
  await h.db.query('SELECT * FROM fb_zeiterfassung_submissions ORDER BY id')
).rows;
const origin = 'http://127.0.0.1:5201',
  config = output + '/vite.config.mjs';
await writeFile(
  config,
  'export default ' +
    JSON.stringify({
      root,
      envDir: false,
      define: { 'import.meta.env.VITE_API_URL': JSON.stringify(h.base) },
      server: { host: '127.0.0.1', port: 5201, strictPort: true },
    }) +
    ';'
);
const vite = spawn(
  process.execPath,
  [root + 'node_modules/vite/bin/vite.js', '--config', config],
  { cwd: root, stdio: 'pipe' }
);
let serverLog = '',
  browser,
  page;
vite.stdout.on('data', (c) => (serverLog += c));
vite.stderr.on('data', (c) => (serverLog += c));
const errors = [],
  blocked = [],
  writes = [],
  checks = [];
try {
  for (let i = 0; i < 100; i++) {
    try {
      if ((await fetch(origin + '/tests/visit-history-preview.html')).ok) break;
    } catch {}
    if (i === 99) throw Error(serverLog);
    await new Promise((r) => setTimeout(r, 100));
  }
  browser = await chromium.launch({ headless: true });
  const context = await browser.newContext({
    viewport: { width: 1360, height: 1000 },
    timezoneId: 'Europe/Vienna',
  });
  await context.route('**/*', (r) => {
    const u = new URL(r.request().url());
    if (u.hostname === 'fonts.googleapis.com')
      return r.fulfill({ status: 200, contentType: 'text/css', body: '' });
    if (
      ['http:', 'https:'].includes(u.protocol) &&
      !['127.0.0.1', 'localhost'].includes(u.hostname)
    ) {
      blocked.push(u.origin);
      return r.abort();
    }
    if (!['GET', 'HEAD', 'OPTIONS'].includes(r.request().method()))
      writes.push({ path: u.pathname, method: r.request().method() });
    return r.continue();
  });
  page = await context.newPage();
  page.setDefaultTimeout(20000);
  await page.clock.setFixedTime(new Date('2026-11-26T12:00:00Z'));
  page.on('pageerror', (e) => errors.push(e.message));
  const history = page.waitForResponse(
    (r) =>
      r.url().includes('/zeiterfassung/gl/' + glId) &&
      r.request().method() === 'GET'
  );
  await page.goto(
    origin +
      '/tests/visit-history-preview.html?token=' +
      encodeURIComponent(h.tokenFor(glId))
  );
  const response = await history;
  assert.equal(response.status(), 200);
  const rows = await response.json();
  assert.equal(rows.length, 1501);
  await page
    .getByRole('heading', { name: 'Zeiterfassung Verlauf', exact: true })
    .waitFor();
  await page
    .getByText('Lade Zeiteinträge...', { exact: true })
    .waitFor({ state: 'hidden' });
  const summary = page.locator('div[class*=summaryCard]').first();
  assert.deepEqual(
    await summary.locator('span[class*=summaryValue]').allTextContents(),
    ['14:00', '1501', '7:00']
  );
  assert.deepEqual(
    await page
      .locator('div[class*=summaryCard]')
      .nth(1)
      .locator('span[class*=summaryValue]')
      .allTextContents(),
    ['14:00', '1501', '7:00']
  );
  checks.push(
    'real GL history UI obtains all 1501 own visits through actual authentication, API, capped PostgREST adapter and isolated PostgreSQL'
  );
  checks.push(
    'overall and current-week summaries show 1501 visits, 14 hours after breaks and a 7-hour average across both days'
  );
  await page.screenshot({
    path: output + '/desktop.png',
    fullPage: true,
    animations: 'disabled',
  });
  await page
    .getByPlaceholder('Markt oder Aktivität suchen...')
    .fill('Synthetic nonexistent location');
  await page
    .getByText('Keine Zeiteinträge gefunden', { exact: true })
    .waitFor();
  assert.deepEqual(
    await summary.locator('span[class*=summaryValue]').allTextContents(),
    ['14:00', '1501', '7:00']
  );
  await page.getByPlaceholder('Markt oder Aktivität suchen...').fill('');
  await page.setViewportSize({ width: 390, height: 844 });
  assert.equal(
    await summary.locator('span[class*=summaryValue]').nth(1).innerText(),
    '1501'
  );
  await page.screenshot({
    path: output + '/mobile.png',
    fullPage: true,
    animations: 'disabled',
  });
  checks.push(
    'history search retains the complete totals and the mobile view displays counts above 1000'
  );
  assert.deepEqual(
    (await h.db.query('SELECT * FROM fb_zeiterfassung_submissions ORDER BY id'))
      .rows,
    before
  );
  assert.deepEqual(writes, []);
  assert.deepEqual(h.businessWrites, []);
  assert.deepEqual(blocked, []);
  assert.deepEqual(errors, []);
  assert.deepEqual(h.errors, []);
  const report = {
    ok: true,
    checks,
    visits: 1501,
    workTime: '14:00',
    averageDay: '7:00',
    syntheticOnly: true,
    productionConnections: false,
    businessWrites: [],
    errors,
    blocked,
  };
  await writeFile(output + '/result.json', JSON.stringify(report, null, 2));
  console.log(JSON.stringify({ ...report, output }, null, 2));
} catch (error) {
  await page
    ?.screenshot({
      path: output + '/failure.png',
      fullPage: true,
      animations: 'disabled',
    })
    .catch(() => {});
  console.error({ errors, blocked, fixtureErrors: h.errors });
  throw error;
} finally {
  await browser?.close();
  vite.kill('SIGTERM');
  await h.close();
}

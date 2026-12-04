import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { spawn } from 'node:child_process';
import { mkdir, writeFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { createGlHistoryFixture, glId } from './helpers/glHistoryFixture.mjs';

// Synthetic data in a local PGlite database only; external hosts are blocked.
// Real GL app (dashboard → Historie → Fragebogen) against the real backend route.
const { chromium, webkit } = createRequire(import.meta.url)('/Users/kiliansternath/.cache/codex-runtimes/codex-primary-runtime/dependencies/node/node_modules/playwright');
const engine = process.argv.includes('--webkit') ? 'webkit' : 'chromium';
const explore = process.argv.includes('--explore');
const h = await createGlHistoryFixture();
const root = fileURLToPath(new URL('../../frontend/', import.meta.url));
const output = root + 'outputs/gl-history-2026-12-04/' + engine;
await mkdir(output, { recursive: true });
const port = engine === 'webkit' ? 5243 : 5242, origin = 'http://127.0.0.1:' + port, config = output + '/vite.config.mjs';
await writeFile(config, 'export default ' + JSON.stringify({ root, envDir: false, define: { 'import.meta.env.VITE_API_URL': JSON.stringify(h.base) }, server: { host: '127.0.0.1', port, strictPort: true } }) + ';');
const vite = spawn(process.execPath, [root + 'node_modules/vite/bin/vite.js', '--config', config], { cwd: root, stdio: 'pipe' });
let log = '', browser, gl;
const errors = [], checks = [], blocked = [], alerts = [];
vite.stdout.on('data', c => log += c); vite.stderr.on('data', c => log += c);
const url = origin + '/tests/day-reopen-preview.html?role=gl&actor=' + glId + '&token=' + encodeURIComponent(h.tokenFor(glId));
try {
  for (let i = 0; i < 100; i++) { try { if ((await fetch(origin + '/tests/day-reopen-preview.html')).ok) break; } catch {} if (i === 99) throw Error(log); await new Promise(r => setTimeout(r, 100)); }
  browser = await (engine === 'webkit' ? webkit : chromium).launch({ headless: true });
  const context = await browser.newContext({ viewport: { width: 390, height: 844 }, isMobile: engine === 'chromium', hasTouch: true, timezoneId: 'Europe/Vienna' });
  await context.route('**/*', r => {
    const u = new URL(r.request().url());
    if (u.hostname === 'fonts.googleapis.com') return r.fulfill({ status: 200, contentType: 'text/css', body: '' });
    if (['http:', 'https:'].includes(u.protocol) && !['127.0.0.1', 'localhost'].includes(u.hostname)) { blocked.push(u.origin); return r.abort(); }
    return r.continue();
  });
  gl = await context.newPage();
  gl.setDefaultTimeout(20000);
  gl.on('pageerror', e => errors.push(e.message));
  gl.on('dialog', d => { alerts.push(d.message()); d.dismiss(); });

  // Reported state: a GL with a long questionnaire history (450 completed runs in
  // earlier markets) saved today's Perfect Store questionnaire for later.
  await h.seedQuestionnaire();
  await h.seedRuns(450);
  const deferred = await h.seedDeferredVisit();

  await gl.goto(url);
  const [historyLoaded] = await Promise.all([
    gl.waitForResponse(r => r.url().includes('/responses/gl-history/')),
    gl.getByRole('navigation').getByRole('button', { name: 'Vorbesteller', exact: true }).click(),
  ]);
  assert.equal(historyLoaded.status(), 200);
  await gl.getByText('451 Einreichungen in 6 Märkten').waitFor();
  assert.equal(await gl.getByText(/Failed to fetch fragebogen history|konnte nicht geladen werden/).count(), 0);
  await gl.getByText('451 Einreichungen in 6 Märkten').evaluate(el => el.scrollIntoView({ block: 'start' }));
  await gl.evaluate(() => window.scrollBy(0, -90));
  await gl.screenshot({ path: output + '/history-loaded.png', animations: 'disabled' });
  checks.push('Historie → Fragebogen loads for a GL with 451 runs: "451 Einreichungen in 6 Märkten", no error message');

  // The GL continues today's saved Perfect Store questionnaire from the Historie and completes it.
  const today = new Intl.DateTimeFormat('de-AT', { timeZone: 'Europe/Vienna', day: 'numeric', month: 'numeric', year: 'numeric' }).format(new Date()).replace(/\s/g, '');
  const deferredHeader = gl.getByRole('button', { name: new RegExp('Marktbesuch: ' + today.replace(/\./g, '\\.')) });
  await deferredHeader.click();
  await gl.getByRole('button', { name: 'Fortsetzen', exact: true }).click();
  for (const [i, answer] of ['Ja', 'Ja', 'Nein', 'Ja'].entries()) {
    await gl.getByText(`${i + 1} / 4`).waitFor();
    await gl.getByRole('button', { name: answer, exact: true }).click();
    if (i === 0) await gl.screenshot({ path: output + '/deferred-question.png', animations: 'disabled' });
    if (i < 3) await gl.getByRole('button', { name: 'Weiter', exact: true }).click();
  }
  await gl.getByRole('button', { name: 'Fragebogen abschließen', exact: true }).click();
  if (explore) {
    await new Promise(r => setTimeout(r, 1500));
    await gl.screenshot({ path: output + '/explore-3.png' });
    console.log(JSON.stringify({ text: (await gl.locator('body').innerText()).slice(0, 1500),
      buttons: await gl.getByRole('button').evaluateAll(b => b.map(x => (x.getAttribute('aria-label') || x.innerText).trim()).filter(Boolean)) }));
  }
  const [reloaded] = await Promise.all([
    gl.waitForResponse(r => r.url().includes('/responses/gl-history/')),
    gl.getByRole('button', { name: 'Zurück zur Historie', exact: true }).click(),
  ]);
  assert.equal(reloaded.status(), 200);
  await gl.getByText('451 Einreichungen in 6 Märkten').waitFor();
  const { rows: [run] } = await h.db.query('SELECT status, completed_at FROM fb_responses WHERE id=$1', [deferred.responseId]);
  assert.equal(run.status, 'completed');
  const { rows: saved } = await h.db.query(`SELECT q.order_index, a.answer_boolean FROM fb_response_answers a JOIN fb_module_questions q ON q.question_id=a.question_id
    WHERE a.response_id=$1 ORDER BY q.order_index`, [deferred.responseId]);
  assert.deepEqual(saved.map(a => a.answer_boolean), [true, true, false, true]);
  assert.ok(h.rpcCalls.includes('save_deferred_questionnaire'));
  const musterfiliale = gl.locator('[class*="fbMarketCard"]').filter({ hasText: 'Musterfiliale' });
  await musterfiliale.getByText('Distribution 75%').waitFor();
  await musterfiliale.getByText(/erledigt/i).waitFor();
  assert.equal(await musterfiliale.getByText(/für später/i).count(), 0);
  await musterfiliale.evaluate(el => el.scrollIntoView({ block: 'start' }));
  await gl.evaluate(() => window.scrollBy(0, -140));
  await gl.screenshot({ path: output + '/history-after.png', animations: 'disabled' });
  checks.push('GL opens the deferred Perfect Store run from the Historie ("Fortsetzen"), answers Ja/Ja/Nein/Ja, completes it; back in the Historie it shows "Distribution 75%" and "Erledigt", DB has the 4 answers and status completed');
  assert.deepEqual(h.errors, []);

  assert.deepEqual(errors, []);
  assert.deepEqual(blocked, []);
  await writeFile(output + '/result.json', JSON.stringify({ ok: true, engine, syntheticOnly: true, checks, alerts, errors, blocked, productionRequests: 0 }, null, 2));
  console.log(JSON.stringify({ ok: true, engine, checks, output }));
} catch (error) {
  console.error('BROWSER FAILURE', error);
  await gl?.screenshot({ path: output + '/failure-gl.png', fullPage: true });
  console.error(log.slice(-1500));
  process.exitCode = 1;
} finally {
  await browser?.close();
  vite.kill('SIGTERM');
  await h.close();
}

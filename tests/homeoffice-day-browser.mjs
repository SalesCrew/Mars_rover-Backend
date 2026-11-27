import assert from 'node:assert/strict';
import {mock} from 'node:test';
import {createRequire} from 'node:module';
import {spawn} from 'node:child_process';
import {mkdir,writeFile} from 'node:fs/promises';
import {fileURLToPath} from 'node:url';
import {createHomeofficeDayFixture,glId,id} from './helpers/homeofficeDayFixture.mjs';
const {chromium}=createRequire(import.meta.url)('/Users/kiliansternath/.cache/codex-runtimes/codex-primary-runtime/dependencies/node/node_modules/playwright');
mock.timers.enable({apis:['Date'],now:new Date('2026-11-27T12:00:00Z')});
const h=await createHomeofficeDayFixture(),token=h.tokenFor(glId);
const root=fileURLToPath(new URL('../../frontend/',import.meta.url));
const output=process.env.HOMEOFFICE_OUTPUT_DIR || root+'outputs/homeoffice-day-e2e';
await mkdir(output,{recursive:true});
const origin='http://127.0.0.1:5211',config=output+'/vite.config.mjs';
await writeFile(config,'export default '+JSON.stringify({root,envDir:false,define:{'import.meta.env.VITE_API_URL':JSON.stringify(h.base)},server:{host:'127.0.0.1',port:5211,strictPort:true}})+';');
const vite=spawn(process.execPath,[root+'node_modules/vite/bin/vite.js','--config',config],{cwd:root,stdio:'pipe'});
let log='',browser,page;const errors=[],blocked=[],checks=[],endRequests=[];
vite.stdout.on('data',c=>log+=c);vite.stderr.on('data',c=>log+=c);
const api=async(path,body)=>{const r=await fetch(h.base+path,{method:'POST',headers:{Authorization:'Bearer '+token,'Content-Type':'application/json'},body:JSON.stringify(body)});assert.equal(r.status,200,await r.clone().text());return r.json();};
const dashboard=()=>page.goto(origin+'/tests/homeoffice-day-preview.html?token='+encodeURIComponent(token));
const closeReminder=async()=>{await page.getByRole('heading',{name:'KM-Stand nachtragen',exact:true}).waitFor();await page.getByRole('button',{name:'Noch nicht beim Auto',exact:true}).click();};
try{
  for(let i=0;i<100;i++){try{if((await fetch(origin+'/tests/homeoffice-day-preview.html')).ok)break;}catch{}if(i===99)throw Error(log);await new Promise(r=>setTimeout(r,100));}
  browser=await chromium.launch({headless:true});
  const context=await browser.newContext({viewport:{width:1280,height:1000},timezoneId:'Europe/Vienna'});
  await context.route('**/*',r=>{const u=new URL(r.request().url());
    if(u.hostname==='fonts.googleapis.com')return r.fulfill({status:200,contentType:'text/css',body:''});
    if(['http:','https:'].includes(u.protocol)&&!['127.0.0.1','localhost'].includes(u.hostname)){blocked.push(u.origin);return r.abort();}
    if(u.pathname.endsWith('/day-tracking/end'))endRequests.push(r.request().postDataJSON());
    return r.continue();});
  page=await context.newPage();page.setDefaultTimeout(15000);await page.clock.setFixedTime(new Date('2026-11-27T14:20:00Z'));
  page.on('pageerror',e=>errors.push(e.message));
  await h.reset();await dashboard();
  await page.getByRole('button',{name:'Tag starten',exact:true}).click();
  await page.getByRole('button',{name:/Ich bin schon beim Markt/}).click();
  await page.getByRole('button',{name:'Noch nicht beim Auto',exact:true}).click();
  await page.getByRole('heading',{name:'Tag starten',exact:true}).waitFor({state:'hidden'});
  await api('/fragebogen/zusatz-zeiterfassung',{gebietsleiter_id:glId,entries:[{reason:'homeoffice',reasonLabel:'Homeoffice',von:'07:00',bis:'13:00',entryDate:'2026-11-27'},{reason:'unterbrechung',reasonLabel:'Unterbrechung',von:'13:00',bis:'13:30',entryDate:'2026-11-27'},{reason:'homeoffice',reasonLabel:'Homeoffice',von:'13:30',bis:'15:20',entryDate:'2026-11-27'}]});
  for(let i=0;i<2;i++){await page.reload();await closeReminder();}
  checks.push('real Dashboard permits deferred start KM and reminds again on each reload while the day is active');
  // Fix the fixture start clock only; the actual UI chose the current time above.
  await h.db.query("UPDATE fb_day_tracking SET day_start_time='07:00:00'");
  await page.getByRole('button',{name:'Tag beenden',exact:true}).click();
  const ended=page.waitForResponse(r=>r.url().endsWith('/day-tracking/end'));
  h.failReadsFor='fb_zusatz_zeiterfassung';
  await page.getByRole('button',{name:'Ja, Tag beenden',exact:true}).click();
  await page.getByText('Tagesdaten konnten nicht geprüft werden. Bitte erneut versuchen.',{exact:true}).waitFor();
  assert.equal(endRequests.length,0);
  h.failReadsFor=null;
  checks.push('a failed fresh activity check shows a retry error and never sends a closing request');
  await page.getByRole('button',{name:'Ja, Tag beenden',exact:true}).click();
  assert.equal((await ended).status(),200);
  await page.getByRole('heading',{name:'Tag beenden',exact:true}).waitFor({state:'hidden'});
  assert.equal(endRequests[0].km_stand_start,undefined);assert.equal(endRequests[0].km_stand_end,undefined);
  const saved=(await h.db.query('SELECT * FROM fb_day_tracking')).rows[0];
  assert.equal(saved.status,'completed');assert.equal(saved.km_stand_start,null);assert.equal(saved.km_stand_end,null);
  await page.reload();await page.getByRole('button',{name:'Tag starten',exact:true}).waitFor();
  assert.equal(await page.getByRole('heading',{name:'KM-Stand nachtragen',exact:true}).count(),0);
  checks.push('Homeoffice-only day closes through the real modal/API/PostgreSQL without invented KM; completed-day reload has no reminder');
  await page.screenshot({path:output+'/homeoffice-completed.png',fullPage:true,animations:'disabled'});

  await h.reset();await h.addHomeoffice('2026-11-17');
  const legacyBefore=(await h.db.query('SELECT * FROM fb_zusatz_zeiterfassung ORDER BY id')).rows;
  await page.goto(origin+'/tests/homeoffice-day-preview.html?week=1&token='+encodeURIComponent(token));
  await page.getByText('Homeoffice',{exact:true}).first().waitFor();
  const scroll=page.locator('div[class*=content]').first();
  await scroll.evaluate(el=>{el.scrollTop=el.scrollHeight;el.dispatchEvent(new Event('scroll'));});
  await page.getByRole('button',{name:'Zeiteinträge bestätigen',exact:true}).waitFor();
  assert.equal(await page.getByRole('button',{name:'Zeiteinträge bestätigen',exact:true}).isEnabled(),true);
  assert.equal(await page.getByText('Tagesdaten fehlen',{exact:true}).count(),0);
  await page.screenshot({path:output+'/legacy-homeoffice-week.png',fullPage:true,animations:'disabled'});
  await page.getByRole('button',{name:'Zeiteinträge bestätigen',exact:true}).click();
  const confirmed=page.waitForResponse(r=>r.url().endsWith('/wochen-check')&&r.request().method()==='POST');
  await page.getByRole('button',{name:/Ja.*bestätigen/i}).click();
  assert.equal((await confirmed).status(),200);
  assert.equal((await h.db.query('SELECT count(*)::int n FROM zeiterfassung_wochen_checks')).rows[0].n,1);
  assert.equal((await h.db.query('SELECT count(*)::int n FROM fb_day_tracking')).rows[0].n,0);
  assert.deepEqual((await h.db.query('SELECT * FROM fb_zusatz_zeiterfassung ORDER BY id')).rows,legacyBefore);
  checks.push('the screenshot case (legacy Homeoffice/break/Homeoffice without day-tracking) confirms the week without modifying historical time entries');
  await h.db.query(`INSERT INTO fb_zeiterfassung_submissions(id,gebietsleiter_id,market_id,created_at,besuchszeit_von,besuchszeit_bis,besuchszeit_diff) VALUES($1,$2,'DEMO-1','2026-11-17T10:00:00Z','10:00','10:20','0:20:00')`,[id(907),glId]);
  await page.reload();await page.getByText('Tagesdaten fehlen',{exact:true}).waitFor();
  assert.equal(await page.getByRole('button',{name:'Bitte fehlende Tagesdaten korrigieren',exact:true}).isDisabled(),true);
  checks.push('the weekly check remains blocked for a mixed day with missing tracking/KM');

  await h.reset();await api('/fragebogen/day-tracking/start',{gebietsleiter_id:glId,start_time:'07:00',skip_fahrzeit:true});await h.addHomeoffice('2026-11-27');
  await dashboard();await closeReminder();await page.getByRole('button',{name:'Tag beenden',exact:true}).click();await page.getByRole('button',{name:'Ja, Tag beenden',exact:true}).waitFor();
  await h.db.query(`INSERT INTO fb_zeiterfassung_submissions(id,gebietsleiter_id,market_id,created_at,besuchszeit_von,besuchszeit_bis,besuchszeit_diff) VALUES($1,$2,'DEMO-1','2026-11-27T10:00:00Z','10:00','10:20','0:20:00')`,[id(906),glId]);
  await page.getByRole('button',{name:'Ja, Tag beenden',exact:true}).click();
  await page.getByText('Start-KM nachtragen',{exact:true}).waitFor();
  await page.getByPlaceholder('z.B. 45320').fill('57238');await page.getByRole('button',{name:'Weiter',exact:true}).click();
  await page.getByText('End-KM eingeben',{exact:true}).waitFor();
  await page.getByPlaceholder('z.B. 45480').fill('57280');
  const mixed=page.waitForResponse(r=>r.url().endsWith('/day-tracking/end'));
  await page.locator('button[class*=kmStandConfirmEnd]').click();assert.equal((await mixed).status(),200);
  checks.push('a market added after opening the closing dialog is detected by fresh server preflight; mixed day requires and saves both KM readings');

  await h.reset();await api('/fragebogen/day-tracking/start',{gebietsleiter_id:glId,start_time:'07:00',skip_fahrzeit:true});await h.addHomeoffice('2026-11-27');
  await dashboard();await page.getByRole('heading',{name:'KM-Stand nachtragen',exact:true}).waitFor();
  await page.getByPlaceholder('z.B. 45320').fill('57238');
  await page.getByRole('button',{name:'Bestätigen',exact:true}).click();
  await page.getByRole('heading',{name:'KM-Stand nachtragen',exact:true}).waitFor({state:'hidden'});
  await page.reload();await page.getByRole('button',{name:'Tag beenden',exact:true}).waitFor();
  // Wait for the actual summary response as well: reminder initialization follows it.
  await page.waitForFunction(()=>!document.querySelector('button[class*=kmStandSkip]'));
  assert.equal((await h.db.query('SELECT km_stand_start FROM fb_day_tracking')).rows[0].km_stand_start,57238);
  checks.push('entering start KM later through the actual reminder stops it on the next dashboard reload');
+
  assert.deepEqual(errors,[]);assert.deepEqual(blocked,[]);assert.deepEqual(h.errors,[]);
  await writeFile(output+'/result.json',JSON.stringify({ok:true,checks,syntheticOnly:true,productionConnections:false,blocked,errors,endRequests},null,2));
  console.log(JSON.stringify({ok:true,checks,output}));
}catch(error){if(page)await page.screenshot({path:output+'/failure.png',fullPage:true});console.error({errors,blocked,log:log.slice(-1500)});throw error;}
finally{await browser?.close();vite.kill('SIGTERM');await h.close();mock.timers.reset();}

import assert from 'node:assert/strict';
import {mock} from 'node:test';
import {createRequire} from 'node:module';
import {spawn} from 'node:child_process';
import {mkdir,writeFile,readFile} from 'node:fs/promises';
import {fileURLToPath} from 'node:url';
import ts from 'typescript';
import {createHomeofficeDayFixture,glId} from './helpers/homeofficeDayFixture.mjs';
const {chromium}=createRequire(import.meta.url)('/Users/kiliansternath/.cache/codex-runtimes/codex-primary-runtime/dependencies/node/node_modules/playwright');
mock.timers.enable({apis:['Date'],now:new Date('2026-11-30T12:00:00Z')});
const h=await createHomeofficeDayFixture(),token=h.tokenFor(glId);
const root=fileURLToPath(new URL('../../frontend/',import.meta.url));
const output=root+'outputs/day-vehicle-e2e';await mkdir(output,{recursive:true});
const origin='http://127.0.0.1:5212',config=output+'/vite.config.mjs';
await writeFile(config,'export default '+JSON.stringify({root,envDir:false,define:{'import.meta.env.VITE_API_URL':JSON.stringify(h.base)},server:{host:'127.0.0.1',port:5212,strictPort:true}})+';');
const vite=spawn(process.execPath,[root+'node_modules/vite/bin/vite.js','--config',config],{cwd:root,stdio:'pipe'});
let log='',browser,page;const errors=[],checks=[],blocked=[],ends=[];
vite.stdout.on('data',c=>log+=c);vite.stderr.on('data',c=>log+=c);
const goto=(query='')=>page.goto(origin+'/tests/homeoffice-day-preview.html?token='+encodeURIComponent(token)+query);
const saved=async()=>(await h.db.query('SELECT * FROM fb_day_tracking ORDER BY tracking_date DESC')).rows[0];
const closeToday=async()=>{await page.getByRole('button',{name:'Tag beenden',exact:true}).click();await page.getByRole('button',{name:'Ja, Tag beenden',exact:true}).click();};
const startChoice=async()=>{await page.getByRole('button',{name:'Tag starten',exact:true}).click();await page.getByRole('textbox',{name:'Startzeit',exact:true}).fill('07:00');};
const clickSaved=async(name,path)=>{const response=page.waitForResponse(r=>r.url().endsWith(path)&&r.request().method()!=='GET');await page.getByRole('dialog').last().getByRole('button',{name,exact:true}).click();assert.ok((await response).ok());};
try {
 for(let i=0;i<100;i++){try{if((await fetch(origin+'/tests/homeoffice-day-preview.html')).ok)break;}catch{}if(i===99)throw Error(log);await new Promise(r=>setTimeout(r,100));}
 browser=await chromium.launch({headless:true});
 const context=await browser.newContext({viewport:{width:1280,height:1000},timezoneId:'Europe/Vienna'});
 await context.route('**/*',r=>{const u=new URL(r.request().url());if(u.hostname==='fonts.googleapis.com')return r.fulfill({status:200,contentType:'text/css',body:''});if(['http:','https:'].includes(u.protocol)&&!['127.0.0.1','localhost'].includes(u.hostname)){blocked.push(u.origin);return r.abort();}if(u.pathname.endsWith('/day-tracking/end'))ends.push(r.request().postDataJSON());return r.continue();});
 page=await context.newPage();page.setDefaultTimeout(15000);await page.clock.setFixedTime(new Date('2026-11-30T16:00:00Z'));page.on('pageerror',e=>errors.push(e.message));
 await h.reset();await goto();await startChoice();
 await page.screenshot({path:output+'/start-desktop.png',animations:'disabled'});
 await page.setViewportSize({width:390,height:844});await page.screenshot({path:output+'/start-mobile.png',animations:'disabled'});
 assert.ok(await page.getByRole('button',{name:/Ohne Auto/}).isVisible());
 await page.setViewportSize({width:1280,height:1000});
 await page.getByRole('button',{name:/Ohne Auto/}).click();await page.getByText('Heute: Ohne Auto',{exact:true}).waitFor();
 await page.reload();await page.getByText('Heute: Ohne Auto',{exact:true}).waitFor();assert.equal(await page.getByRole('heading',{name:'KM-Stand nachtragen'}).count(),0);
 await closeToday();await page.getByRole('heading',{name:'Tag beenden',exact:true}).waitFor({state:'hidden'});
 let row=await saved();assert.equal(row.vehicle_usage,'without_car');assert.equal(row.status,'completed');assert.equal(row.km_stand_end,null);assert.equal(row.total_fahrzeit,'0:00:00');
 await page.reload();await page.getByRole('button',{name:'Tag starten',exact:true}).waitFor();assert.equal(await page.getByRole('heading',{name:'KM-Stand nachtragen'}).count(),0);
 checks.push('A: actual start time, no-car, refresh, day end and completed-day refresh persist without fake KM; mobile/desktop rendered');

 await h.reset();await goto();await startChoice();await page.getByRole('button',{name:/Mit Auto/}).click();await page.getByRole('button',{name:/Ich bin schon beim Markt/}).click();await page.getByPlaceholder('z.B. 45320').fill('500');await page.getByRole('button',{name:'Bestätigen',exact:true}).click();await page.getByText('Heute: Mit Auto',{exact:true}).waitFor();
 await closeToday();await page.getByPlaceholder('z.B. 45480').fill('520');await clickSaved('Tag beenden','/day-tracking/end');row=await saved();assert.equal(row.km_stand_start,500);assert.equal(row.km_stand_end,520);checks.push('car flow retains approach choice and requires/saves both odometer readings');

 await h.reset();await goto();await startChoice();await page.getByRole('button',{name:'Später entscheiden',exact:true}).click();await page.getByText('Heute: Autonutzung noch offen',{exact:true}).waitFor();
 await page.reload();await page.getByRole('heading',{name:'Autonutzung ändern',exact:true}).waitFor();await page.getByRole('button',{name:'Schließen',exact:true}).click();
 await closeToday();await page.getByText('Nutzt du heute dein Auto?',{exact:true}).waitFor();await page.getByRole('button',{name:/Ohne Auto/}).click();await page.getByRole('heading',{name:'Tag beenden',exact:true}).waitFor({state:'hidden'});assert.equal((await saved()).vehicle_usage,'without_car');checks.push('undecided reminds on refresh and asks for explicit decision at close');

 await h.reset();await goto();await startChoice();await page.getByRole('button',{name:/Ohne Auto/}).click();await page.getByText('Heute: Ohne Auto',{exact:true}).waitFor();await page.getByRole('button',{name:'Ändern',exact:true}).click();await page.getByRole('button',{name:/Mit Auto/}).click();await page.getByRole('heading',{name:'KM-Stand nachtragen',exact:true}).waitFor();await page.getByRole('button',{name:'Noch nicht beim Auto',exact:true}).click();row=await saved();assert.equal(row.vehicle_usage,'with_car');assert.equal(row.vehicle_start_time,'13:00');
 await page.reload();await page.getByRole('heading',{name:'KM-Stand nachtragen',exact:true}).waitFor();await page.getByRole('button',{name:'Noch nicht beim Auto',exact:true}).click();await closeToday();await page.getByPlaceholder('z.B. 45320').fill('1000');await page.getByRole('button',{name:'Weiter',exact:true}).click();await page.getByPlaceholder('z.B. 45480').fill('1010');await clickSaved('Tag beenden','/day-tracking/end');assert.equal((await saved()).km_stand_end,1010);checks.push('late switch to car anchors actual usage, deferred reminder repeats, missing start is collected on close');

 await h.reset();await h.db.query(`INSERT INTO fb_zusatz_zeiterfassung(gebietsleiter_id,entry_date,reason,reason_label,zeit_von,zeit_bis,zeit_diff,is_work_time_deduction) VALUES($1,'2026-11-24','dienstreise','Dienstreise','08:00','16:00','8:00:00',false),($1,'2026-11-24','unterbrechung','Unterbrechung','12:00','12:30','0:30:00',true),($1,'2026-11-24','hotel','Hotelübernachtung','16:00','24:00','8:00:00',false)`,[glId]);
 const sources=(await h.db.query('SELECT * FROM fb_zusatz_zeiterfassung ORDER BY id')).rows;
 await goto('&week=1');await page.getByRole('button',{name:'Tag ergänzen',exact:true}).first().click();await page.getByRole('textbox',{name:'Arbeitsbeginn',exact:true}).fill('08:00');await page.getByRole('textbox',{name:'Arbeitsende',exact:true}).fill('16:00');await page.getByRole('button',{name:'Ohne Auto',exact:true}).click();await clickSaved('Tagesdaten bestätigen','/day-tracking/repair');
 await page.getByRole('dialog',{name:/Tag ergänzen/}).waitFor({state:'hidden'});await page.getByText('Reine Arbeitszeit',{exact:true}).first().waitFor();assert.equal(await page.getByText('Tagesdaten fehlen',{exact:true}).count(),0);assert.equal(await page.getByText('Fahrzeit',{exact:true}).count(),0);assert.equal((await saved()).total_arbeitszeit,'7:30:00');assert.deepEqual((await h.db.query('SELECT * FROM fb_zusatz_zeiterfassung ORDER BY id')).rows,sources);
 const scroll=page.locator('div[class*=content]').first();await scroll.evaluate(el=>{el.scrollTop=el.scrollHeight;el.dispatchEvent(new Event('scroll'));});assert.ok(await page.getByRole('button',{name:'Zeiteinträge bestätigen',exact:true}).isEnabled());await page.screenshot({path:output+'/repaired-week.png',fullPage:true,animations:'disabled'});checks.push('historical missing Zusatz day is explicitly reviewed; no-car unlocks weekly check without fabricated travel or source edits');

 const source=await readFile(root+'src/components/admin/ZeiterfassungPage.tsx','utf8');const a=source.indexOf('  const buildTimelineExportRows = ('),b=source.indexOf('  // Export handler',a);const js=ts.transpileModule(source.slice(a,b),{compilerOptions:{target:ts.ScriptTarget.ES2022,module:ts.ModuleKind.None}}).outputText;const build=new Function('getLastActionInfo','carTravelStart',js+';return buildTimelineExportRows;')(()=>({isLastHomeoffice:false}),(time,anchor)=>anchor&&anchor.slice(0,5)>time.slice(0,5)?anchor:time);const exportRows=build([],sources,await saved(),'2026-11-24');assert.ok(exportRows.every(r=>r[6]===''&&r[7]===''&&r[8]===''));assert.equal(exportRows.length,3);checks.push('actual admin Excel row builder exports original activities without phantom driving for explicit no-car');
 assert.deepEqual(errors,[]);assert.deepEqual(h.errors,[]);await writeFile(output+'/result.json',JSON.stringify({ok:true,syntheticOnly:true,checks,errors,blocked,endRequests:ends,productionBusinessRequests:0},null,2));console.log(JSON.stringify({ok:true,checks,output}));
} catch(error){console.error('BROWSER FAILURE',error);await page?.screenshot({path:output+'/failure.png',fullPage:true});console.error(log.slice(-1500));throw error;}
finally {await browser?.close();vite.kill('SIGTERM');await h.close();mock.timers.reset();}

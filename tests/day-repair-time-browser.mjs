import assert from 'node:assert/strict';
import {mock} from 'node:test';
import {createRequire} from 'node:module';
import {spawn} from 'node:child_process';
import {mkdir,writeFile,readFile} from 'node:fs/promises';
import {fileURLToPath} from 'node:url';
import ts from 'typescript';
import {createHomeofficeDayFixture,glId} from './helpers/homeofficeDayFixture.mjs';
const {chromium,webkit}=createRequire(import.meta.url)('/Users/kiliansternath/.cache/codex-runtimes/codex-primary-runtime/dependencies/node/node_modules/playwright');
mock.timers.enable({apis:['Date'],now:new Date('2026-11-30T12:00:00Z')});
const h=await createHomeofficeDayFixture(),token=h.tokenFor(glId);
const root=fileURLToPath(new URL('../../frontend/',import.meta.url));
const output=root+'outputs/day-repair-time-2026-11-30'+(process.argv.includes('--webkit')?'/webkit':'/chromium');await mkdir(output,{recursive:true});
const origin='http://127.0.0.1:5214',config=output+'/vite.config.mjs';
await writeFile(config,'export default '+JSON.stringify({root,envDir:false,define:{'import.meta.env.VITE_API_URL':JSON.stringify(h.base)},server:{host:'127.0.0.1',port:5214,strictPort:true}})+';');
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
 browser=await (process.argv.includes('--webkit')?webkit:chromium).launch({headless:true});
 const context=await browser.newContext({viewport:{width:390,height:844},isMobile:true,hasTouch:true,timezoneId:'Europe/Vienna'});
 await context.route('**/*',r=>{const u=new URL(r.request().url());if(u.hostname==='fonts.googleapis.com')return r.fulfill({status:200,contentType:'text/css',body:''});if(['http:','https:'].includes(u.protocol)&&!['127.0.0.1','localhost'].includes(u.hostname)){blocked.push(u.origin);return r.abort();}if(u.pathname.endsWith('/day-tracking/end'))ends.push(r.request().postDataJSON());return r.continue();});
 page=await context.newPage();page.setDefaultTimeout(15000);await page.clock.setFixedTime(new Date('2026-11-30T16:00:00Z'));page.on('pageerror',e=>errors.push(e.message));

 await h.reset();
 await h.db.query(`INSERT INTO fb_zusatz_zeiterfassung(gebietsleiter_id,entry_date,reason,reason_label,zeit_von,zeit_bis,zeit_diff,is_work_time_deduction) VALUES
 ($1,'2026-11-24','dienstreise','Dienstreise','09:15','16:45','7:30:00',false),
 ($1,'2026-11-25','lager','Lager','08:45','17:15','8:30:00',false)`,[glId]);
 const sources=(await h.db.query('SELECT * FROM fb_zusatz_zeiterfassung ORDER BY id')).rows;
 const repairRequests=[];
 page.on('request',r=>{if(r.url().endsWith('/day-tracking/repair')&&r.method()==='POST')repairRequests.push(r.postDataJSON());});
 await goto('&week=1');await page.getByRole('button',{name:'Tag ergänzen',exact:true}).first().click();
 const start=page.getByRole('textbox',{name:'Arbeitsbeginn',exact:true}),end=page.getByRole('textbox',{name:'Arbeitsende',exact:true});
 await start.pressSequentially('0915',{delay:25});assert.equal(await start.inputValue(),'09:15');
 await end.fill('1645');assert.equal(await end.inputValue(),'16:45');
 assert.equal(await start.getAttribute('inputmode'),'numeric');
 await page.getByRole('button',{name:'Mit Auto',exact:true}).click();
 await page.getByRole('textbox',{name:'Start-KM',exact:true}).fill('1234');await page.getByRole('textbox',{name:'End-KM',exact:true}).fill('1248');
 await start.fill('0960');await page.getByRole('button',{name:'Tagesdaten bestätigen',exact:true}).click();
 await page.getByRole('alert').filter({hasText:'Bitte gültige Arbeitszeiten'}).waitFor();assert.equal(repairRequests.length,0);
 await start.fill('0915');await end.fill('0845');await page.getByRole('button',{name:'Tagesdaten bestätigen',exact:true}).click();
 await page.getByRole('alert').filter({hasText:'Das Arbeitsende muss nach dem Arbeitsbeginn liegen.'}).waitFor();assert.equal(repairRequests.length,0);
 await end.fill('1645');assert.equal(await page.getByRole('alert').count(),0);await page.screenshot({path:output+'/numeric-time-form.png',fullPage:true,animations:'disabled'});
 await clickSaved('Tagesdaten bestätigen','/day-tracking/repair');
 await page.getByRole('dialog',{name:/Tag ergänzen/}).waitFor({state:'hidden'});
 assert.equal(repairRequests[0].day_start_time,'09:15');assert.equal(repairRequests[0].day_end_time,'16:45');
 let row=(await h.db.query("SELECT * FROM fb_day_tracking WHERE tracking_date='2026-11-24'")).rows[0];
 assert.equal(row.day_start_time,'09:15');assert.equal(row.day_end_time,'16:45');assert.equal(row.km_stand_start,1234);assert.equal(row.km_stand_end,1248);
 checks.push('typing HHMM and pasting HHMM visibly insert a colon on a numeric mobile keyboard; invalid times/order never send a request; car repair saves canonical times and entered KM through actual UI/API/PG guards');
 await page.getByRole('button',{name:'Tag ergänzen',exact:true}).first().click();
 await page.getByRole('textbox',{name:'Arbeitsbeginn',exact:true}).fill('0845');await page.getByRole('textbox',{name:'Arbeitsende',exact:true}).fill('1715');
 await page.getByRole('button',{name:'Ohne Auto',exact:true}).click();await clickSaved('Tagesdaten bestätigen','/day-tracking/repair');
 await page.getByRole('dialog',{name:/Tag ergänzen/}).waitFor({state:'hidden'});
 await page.reload();await page.getByText('Lager',{exact:true}).waitFor();
 assert.equal(await page.getByText('Tagesdaten fehlen',{exact:true}).count(),0);
 const scroll=page.locator('div[class*=content]').first();await scroll.evaluate(el=>{el.scrollTop=el.scrollHeight;el.dispatchEvent(new Event('scroll'));});
 assert.ok(await page.getByRole('button',{name:'Zeiteinträge bestätigen',exact:true}).isEnabled());
 assert.deepEqual((await h.db.query('SELECT * FROM fb_zusatz_zeiterfassung ORDER BY id')).rows,sources);
 assert.equal((await h.db.query('SELECT count(*)::int n FROM zeiterfassung_wochen_checks')).rows[0].n,0);
 checks.push('no-car compact-time repair persists across reload; weekly check becomes available, source entries stay unchanged and the week is not auto-confirmed');
 assert.deepEqual(errors,[]);assert.deepEqual(h.errors,[]);
 await writeFile(output+'/result.json',JSON.stringify({ok:true,engine:process.argv.includes('--webkit')?'webkit':'chromium',syntheticOnly:true,checks,errors,blocked,productionBusinessRequests:0},null,2));console.log(JSON.stringify({ok:true,checks,output}));
} catch(error){console.error('BROWSER FAILURE',error);await page?.screenshot({path:output+'/failure.png',fullPage:true});console.error(log.slice(-1500));throw error;}
finally {await browser?.close();vite.kill('SIGTERM');await h.close();mock.timers.reset();}

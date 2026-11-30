import assert from 'node:assert/strict';
import { before,after,test,mock } from 'node:test';
import {readFile} from 'node:fs/promises';
import {PGlite} from '@electric-sql/pglite';
import {createHomeofficeDayFixture,glId,testGlId} from './helpers/homeofficeDayFixture.mjs';
import {customerId} from './helpers/customerAccessHarness.mjs';
let h,token;
const date='2026-11-30';
before(async()=>{mock.timers.enable({apis:['Date'],now:new Date(date+'T12:00:00Z')});h=await createHomeofficeDayFixture();token=h.tokenFor(glId);});
after(async()=>{await h?.close();mock.timers.reset();});
const req=async(path,body,method='POST',auth=token)=>{const r=await fetch(h.base+'/fragebogen/day-tracking/'+path,{method,headers:{'Content-Type':'application/json',...(auth?{Authorization:'Bearer '+auth}:{})},...(body?{body:JSON.stringify(body)}:{})});return {status:r.status,data:await r.json()};};
const start=(usage='without_car',extra={})=>req('start',{gebietsleiter_id:glId,start_time:'07:00',vehicle_usage:usage,...extra});
const end=(extra={})=>req('end',{gebietsleiter_id:glId,end_time:'17:00',...extra});
const get=()=>req('status/'+glId,null,'GET');
const summary=()=>req(glId+'/'+date+'/summary',null,'GET');
const mode=(day,usage,extra={})=>req('vehicle-use',{gebietsleiter_id:glId,date:day.tracking_date,updated_at:day.updated_at,vehicle_usage_version:day.vehicle_usage_version,vehicle_usage:usage,...extra},'PATCH');

test('explicit no-car day survives refresh and closes without readings even with non-Homeoffice work',async()=>{
 await h.reset();const s=await start();assert.equal(s.status,200);assert.equal(s.data.km_stand_start_deferred,false);
 await h.db.query(`INSERT INTO fb_zusatz_zeiterfassung(gebietsleiter_id,entry_date,reason,zeit_von,zeit_bis) VALUES($1,$2,'dienstreise','07:00','17:00')`,[glId,date]);
 assert.equal((await get()).data.vehicle_usage,'without_car');assert.equal((await summary()).data.kmRequired,false);
 const e=await end({kmRequired:true});assert.equal(e.status,200);assert.equal(e.data.km_stand_start,null);assert.equal(e.data.km_stand_end,null);assert.equal(e.data.total_fahrzeit,'0:00:00');assert.equal(e.data.status,'completed');
 assert.equal((await mode(e.data,'with_car')).status,409);assert.equal((await start()).status,400);
});

test('car day requires both readings even for Homeoffice and cannot be bypassed by request flags',async()=>{
 await h.reset();await start('with_car');await h.addHomeoffice(date);
 assert.equal((await summary()).data.kmRequired,true);
 assert.equal((await end({vehicle_usage:'without_car',kmRequired:false})).data.code,'KM_END_REQUIRED');
 assert.equal((await end({km_stand_end:200})).data.code,'KM_START_REQUIRED');
 assert.equal((await end({km_stand_start:201,km_stand_end:200})).data.code,'KM_END_BEFORE_START');
 assert.equal((await end({km_stand_start:100,km_stand_end:200})).status,200);
});

test('late switch to car persists an actual-use anchor, detects stale tabs and preserves readings',async()=>{
 await h.reset();const old=(await start()).data;
 const change=await mode(old,'with_car',{vehicle_start_time:'11:00'});assert.equal(change.status,200);assert.equal(change.data.vehicle_start_time,'11:00');assert.equal(change.data.km_stand_start_deferred,true);assert.equal(change.data.vehicle_usage_confirmed_by,glId);
 assert.equal((await mode(old,'without_car')).status,409);
 assert.equal((await summary()).data.kmRequired,true);assert.equal((await end()).data.code,'KM_END_REQUIRED');
 assert.equal((await req('update-km-start',{gebietsleiter_id:glId,km_stand_start:100},'PATCH')).status,200);
 const current=(await get()).data;assert.equal((await mode(current,'without_car')).status,200);
 const done=await end();assert.equal(done.status,200);assert.equal(done.data.km_stand_start,100);assert.equal(done.data.km_stand_end,null);
});

test('undecided keeps legacy Homeoffice check; reads never classify or create historical records',async()=>{
 await h.reset();await start('undecided');assert.equal((await summary()).data.kmRequired,true);await h.addHomeoffice(date);assert.equal((await summary()).data.kmRequired,false);
 assert.equal((await get()).data.vehicle_usage,'undecided');
 await h.addHomeoffice('2026-11-19');assert.equal((await req(glId+'/2026-11-19/summary',null,'GET')).data.dayTracking,null);
 assert.equal((await h.db.query('SELECT count(*)::int n FROM fb_day_tracking')).rows[0].n,1);
});

test('explicit repair fills only a missing Zusatz day, deduplicates pauses, never edits source entries',async()=>{
 await h.reset();const d='2026-11-24';
 await h.db.query(`INSERT INTO fb_zusatz_zeiterfassung(gebietsleiter_id,entry_date,reason,zeit_von,zeit_bis,is_work_time_deduction) VALUES($1,$2,'dienstreise','08:00','16:00',false),($1,$2,'unterbrechung','12:00','13:00',true),($1,$2,'unterbrechung','12:30','13:30',true),($1,$2,'hotel','16:00','24:00',false)`,[glId,d]);
 const before=(await h.db.query('SELECT * FROM fb_zusatz_zeiterfassung ORDER BY id')).rows;
 const body={gebietsleiter_id:glId,date:d,day_start_time:'08:00',day_end_time:'16:00',vehicle_usage:'without_car'};
 const result=await req('repair',body);assert.equal(result.status,201);assert.equal(result.data.total_arbeitszeit,'6:30:00');assert.equal(result.data.total_fahrzeit,'0:00:00');assert.equal(result.data.km_stand_start,null);
 assert.equal((await req('repair',body)).status,409);
 assert.deepEqual((await h.db.query('SELECT * FROM fb_zusatz_zeiterfassung ORDER BY id')).rows,before);
 assert.equal((await req('repair',{...body,date:'2026-12-01'})).status,400);
 assert.equal((await req('repair',{...body,date:'2026-11-23',vehicle_usage:'with_car'})).status,400);
});

test('all new writes are authenticated, owned, customer-denied and validate state',async()=>{
 await h.reset();const day=(await start()).data;
 for(const auth of [null,h.tokenFor(testGlId),h.tokenFor(customerId)]){
  const status=auth===null?401:403;
  assert.equal((await req('vehicle-use',{gebietsleiter_id:glId,date,updated_at:day.updated_at,vehicle_usage_version:day.vehicle_usage_version,vehicle_usage:'without_car'},'PATCH',auth)).status,status);
  assert.equal((await req('repair',{gebietsleiter_id:glId,date:'2026-11-25',vehicle_usage:'without_car',day_start_time:'07:00',day_end_time:'17:00'},'POST',auth)).status,status);
 }
 assert.equal((await mode(day,'anything')).status,400);
 assert.equal((await mode(day,'with_car',{vehicle_start_time:'06:59'})).status,400);
 assert.equal((await start('anything')).status,400);assert.deepEqual(h.errors,[]);
});

test('exact additive migration preserves all existing business values and timestamps and enforces enum/FK',async()=>{
 const db=new PGlite();try{
 await db.exec(`CREATE TABLE public.users(id uuid PRIMARY KEY); CREATE TABLE public.fb_day_tracking(id int PRIMARY KEY,km_stand_start numeric,km_stand_end numeric,updated_at timestamptz); INSERT INTO fb_day_tracking VALUES(1,123,150,'2026-01-01');`);
 const original=(await db.query('SELECT * FROM fb_day_tracking')).rows;
 await db.exec(await readFile(new URL('../supabase/migrations/20261130094336_day_vehicle_usage.sql',import.meta.url),'utf8'));
 assert.deepEqual((await db.query('SELECT id,km_stand_start,km_stand_end,updated_at FROM fb_day_tracking')).rows,original);
 assert.equal((await db.query('SELECT vehicle_usage FROM fb_day_tracking')).rows[0].vehicle_usage,'undecided');
 await assert.rejects(()=>db.exec("UPDATE fb_day_tracking SET vehicle_usage='maybe'"));
 await assert.rejects(()=>db.exec("UPDATE fb_day_tracking SET vehicle_usage_confirmed_by='00000000-0000-4000-8000-000000000001'"));
 }finally{await db.close();}
});

test('late car use does not turn the no-car morning into driving; previous-day no-car can close',async()=>{
 await h.reset();const old=(await start()).data;await mode(old,'with_car',{vehicle_start_time:'11:00'});
 await h.db.query(`INSERT INTO fb_zeiterfassung_submissions(id,gebietsleiter_id,market_id,created_at,besuchszeit_von,besuchszeit_bis,besuchszeit_diff) VALUES(gen_random_uuid(),$1,'DEMO-1','2026-11-30T08:00:00Z','08:00','09:00','1:00:00'),(gen_random_uuid(),$1,'DEMO-1','2026-11-30T12:00:00Z','12:00','13:00','1:00:00')`,[glId]);
 const result=await end({km_stand_start:100,km_stand_end:120});assert.equal(result.status,200);assert.equal(result.data.total_fahrzeit,'5:00:00');
 await h.reset();await h.db.query(`INSERT INTO fb_day_tracking(gebietsleiter_id,tracking_date,day_start_time,status,vehicle_usage) VALUES($1,'2026-11-25','08:00','active','without_car')`,[glId]);
 assert.equal((await end({tracking_date:'2026-11-25',force_close:true})).data.status,'force_closed');
});

test('repair accepts compact mobile times, persists canonical times, and preserves readings and source entries',async()=>{
 await h.reset();const d='2026-11-24';
 await h.db.query(`INSERT INTO fb_zusatz_zeiterfassung(gebietsleiter_id,entry_date,reason,zeit_von,zeit_bis,is_work_time_deduction) VALUES($1,$2,'dienstreise','09:15','16:45',false)`,[glId,d]);
 const sources=(await h.db.query('SELECT * FROM fb_zusatz_zeiterfassung')).rows;
 const result=await req('repair',{gebietsleiter_id:glId,date:d,day_start_time:'0915',day_end_time:'1645',vehicle_usage:'with_car',km_stand_start:'1234',km_stand_end:'1248'});
 assert.equal(result.status,201);assert.equal(result.data.day_start_time,'09:15');assert.equal(result.data.day_end_time,'16:45');
 assert.equal(result.data.total_arbeitszeit,'7:30:00');assert.equal(result.data.km_stand_start,1234);assert.equal(result.data.km_stand_end,1248);
 assert.deepEqual((await h.db.query('SELECT * FROM fb_zusatz_zeiterfassung')).rows,sources);
});

test('compact repair times retain strict range, completeness and ordering checks without partial writes',async()=>{
 await h.reset();
 for(const [a,b,code] of [['0960','1645','INVALID_DAY_TIMES'],['0915','2460','INVALID_DAY_TIMES'],['091','1645','INVALID_DAY_TIMES'],['09150','1645','INVALID_DAY_TIMES'],['0915','0915','INVALID_DAY_TIME_ORDER'],['1645','0915','INVALID_DAY_TIME_ORDER']]){
  const result=await req('repair',{gebietsleiter_id:glId,date:'2026-11-24',day_start_time:a,day_end_time:b,vehicle_usage:'without_car'});
  assert.equal(result.status,400);assert.equal(result.data.code,code);
 }
 assert.equal((await h.db.query('SELECT count(*)::int n FROM fb_day_tracking')).rows[0].n,0);
});

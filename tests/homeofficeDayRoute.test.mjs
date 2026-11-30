import assert from 'node:assert/strict';
import {before,after,test,mock} from 'node:test';
import {createHomeofficeDayFixture,glId,testGlId,id} from './helpers/homeofficeDayFixture.mjs';
import {customerId,adminId} from './helpers/customerAccessHarness.mjs';

let h,token;
const day='2026-11-27';
before(async()=>{
  mock.timers.enable({apis:['Date'],now:new Date(day+'T12:00:00Z')});
  h=await createHomeofficeDayFixture(); token=h.tokenFor(glId);
});
after(async()=>{await h?.close();mock.timers.reset();});
const req=async(path,body,method='POST',who=token)=>{
  const r=await fetch(h.base+path,{method,headers:{...(who?{Authorization:'Bearer '+who}:{}),'Content-Type':'application/json'},...(body?{body:JSON.stringify(body)}:{})});
  return {status:r.status,data:await r.json()};
};
const start=()=>req('/fragebogen/day-tracking/start',{gebietsleiter_id:glId,start_time:'07:00',skip_fahrzeit:true});
const end=(extra={})=>req('/fragebogen/day-tracking/end',{gebietsleiter_id:glId,end_time:'15:20',...extra});
const summary=(date=day)=>req(`/fragebogen/day-tracking/${glId}/${date}/summary`,null,'GET');
const visit=async(date=day,owner=glId)=>h.db.query(`INSERT INTO fb_zeiterfassung_submissions(id,gebietsleiter_id,market_id,created_at,besuchszeit_von,besuchszeit_bis,besuchszeit_diff) VALUES($1,$2,'DEMO-1',$3,'10:00','10:20','00:20:00')`,[id(901),owner,date+'T10:00:00Z']);

test('start stays deferred through refresh; Homeoffice + break closes without KM and stays completed',async()=>{
  await h.reset();
  const s=await start();assert.equal(s.status,200);assert.equal(s.data.km_stand_start,null);assert.equal(s.data.km_stand_start_deferred,true);
  // Use the actual Zusatz API, not a stubbed Homeoffice decision.
  const z=await req('/fragebogen/zusatz-zeiterfassung',{gebietsleiter_id:glId,entries:[
    {reason:'homeoffice',reasonLabel:'Homeoffice',von:'07:00',bis:'13:00',entryDate:day},
    {reason:'unterbrechung',reasonLabel:'Unterbrechung',von:'13:00',bis:'13:30',entryDate:day},
    {reason:'homeoffice',reasonLabel:'Homeoffice',von:'13:30',bis:'15:20',entryDate:day}
  ]});assert.equal(z.status,200);
  for(let i=0;i<2;i++){
    const status=await req('/fragebogen/day-tracking/status/'+glId,null,'GET');
    assert.equal(status.data.status,'active');assert.equal(status.data.km_stand_start,null);
  }
  assert.equal((await summary()).data.kmRequired,false);
  const result=await end();assert.equal(result.status,200);assert.equal(result.data.status,'completed');
  assert.equal(result.data.km_stand_start,null);assert.equal(result.data.km_stand_end,null);assert.equal(result.data.km_stand_start_deferred,false);
  assert.equal(result.data.total_fahrzeit,'0:00:00');assert.equal(result.data.total_arbeitszeit,'7:50:00');
  assert.equal((await req('/fragebogen/day-tracking/status/'+glId,null,'GET')).data.status,'completed');
  assert.deepEqual(h.errors,[]);
});

test('empty, break-only, unknown and every other activity keep both KM mandatory',async()=>{
  for(const reason of [null,'unterbrechung','pause','lager','fahrt','marktbesuch','sonderaufgabe','schulung','krankenstand','urlaub','unknown']){
    await h.reset();await start();
    if(reason){
      await h.addHomeoffice(day);
      if(['unterbrechung','pause'].includes(reason)) await h.db.query('UPDATE fb_zusatz_zeiterfassung SET reason=$1',[reason]);
      else await h.db.query('INSERT INTO fb_zusatz_zeiterfassung(gebietsleiter_id,entry_date,reason) VALUES($1,$2,$3)',[glId,day,reason]);
    }
    assert.equal((await summary()).data.kmRequired,true,reason);
    assert.equal((await end()).data.code,'KM_END_REQUIRED',reason);
    assert.equal((await end({km_stand_end:'200'})).data.code,'KM_START_REQUIRED',reason);
    assert.equal((await h.db.query('SELECT status FROM fb_day_tracking')).rows[0].status,'active');
  }
});

test('a market added after a Homeoffice preview immediately removes the exemption',async()=>{
  await h.reset();await start();await h.addHomeoffice(day);
  assert.equal((await summary()).data.kmRequired,false);await visit();
  assert.equal((await summary()).data.kmRequired,true);
  assert.equal((await end({kmRequired:false,homeofficeOnly:true})).data.code,'KM_END_REQUIRED');
  assert.equal((await end({km_stand_end:'200'})).data.code,'KM_START_REQUIRED');
  assert.equal((await end({km_stand_start:'201',km_stand_end:'200'})).data.code,'KM_END_BEFORE_START');
  assert.equal((await end({km_stand_start:'100',km_stand_end:'200'})).status,200);
});

test('saved readings remain saved, invalid readings stay invalid, and missing start can be supplied later',async()=>{
  await h.reset();await start();await h.addHomeoffice(day);
  assert.equal((await end({km_stand_end:'bad'})).data.code,'INVALID_KM_END');
  assert.equal((await end({km_stand_start:'bad'})).data.code,'INVALID_KM_START');
  const update=await req('/fragebogen/day-tracking/update-km-start',{gebietsleiter_id:glId,km_stand_start:'57 238'},'PATCH');
  assert.equal(update.data.km_stand_start,57238);assert.equal(update.data.km_stand_start_deferred,false);
  const closed=await end();assert.equal(closed.status,200);assert.equal(closed.data.km_stand_start,57238);assert.equal(closed.data.km_stand_end,null);
});

test('historical and forced closure use that date; legacy Homeoffice without tracking is read-only',async()=>{
  await h.reset();await h.addHomeoffice('2026-11-17');
  const legacy=await summary('2026-11-17');assert.equal(legacy.data.dayTracking,null);assert.equal(legacy.data.kmRequired,false);
  assert.equal((await h.db.query('SELECT count(*)::int n FROM fb_day_tracking')).rows[0].n,0);
  await h.db.query(`INSERT INTO fb_day_tracking(gebietsleiter_id,tracking_date,day_start_time,status,km_stand_start_deferred) VALUES($1,'2026-11-17','07:00','active',true)`,[glId]);
  const closed=await end({tracking_date:'2026-11-17',force_close:true});assert.equal(closed.status,200);assert.equal(closed.data.status,'force_closed');
  assert.equal((await req('/fragebogen/day-tracking/pending-closure/'+glId,null,'GET')).status,404);
  const fixed=await req('/fragebogen/day-tracking/update-times',{gebietsleiter_id:glId,date:'2026-11-17',day_start_time:'07:01',day_end_time:'15:20'},'PATCH');
  assert.equal(fixed.status,200);assert.equal(fixed.data.km_stand_start,null);
});

test('classification is owner/date scoped, covers pagination and Vienna midnight/DST, and fails closed on read errors',async()=>{
  await h.reset();await h.addHomeoffice(day);await visit(day,testGlId);
  assert.equal((await summary()).data.kmRequired,false);
  await h.db.query(`INSERT INTO fb_zusatz_zeiterfassung(gebietsleiter_id,entry_date,reason) SELECT $1,$2,'unterbrechung' FROM generate_series(1,501)`,[glId,day]);
  await h.db.query(`INSERT INTO fb_zusatz_zeiterfassung(id,gebietsleiter_id,entry_date,reason) VALUES('ffffffff-ffff-4fff-8fff-ffffffffffff',$1,$2,'lager')`,[glId,day]);
  assert.equal((await summary()).data.kmRequired,true);
  for(const [date,stamp] of [['2026-11-27','2026-11-26T23:30:00Z'],['2026-03-29','2026-03-28T23:30:00Z'],['2026-10-25','2026-10-24T22:30:00Z']]){
    await h.reset();await h.addHomeoffice(date);await visit(date);
    await h.db.query('UPDATE fb_zeiterfassung_submissions SET created_at=$1',[stamp]);
    assert.equal((await summary(date)).data.kmRequired,true,stamp);
  }
  await h.reset();await start();await h.addHomeoffice(day);h.failReadsFor='fb_zusatz_zeiterfassung';
  assert.equal((await end()).status,500);
  assert.equal((await h.db.query('SELECT status FROM fb_day_tracking')).rows[0].status,'active');
  h.failReadsFor=null;
});

test('anonymous, other GL and customer cannot close a day or read its Homeoffice eligibility',async()=>{
  await h.reset();await start();await h.addHomeoffice(day);
  assert.equal((await req('/fragebogen/day-tracking/end',{gebietsleiter_id:glId,end_time:'15:20'},'POST',null)).status,401);
  for(const who of [h.tokenFor(testGlId),h.tokenFor(customerId)]){
    assert.equal((await req('/fragebogen/day-tracking/end',{gebietsleiter_id:glId,end_time:'15:20'},'POST',who)).status,403);
    assert.equal((await req(`/fragebogen/day-tracking/${glId}/${day}/summary`,null,'GET',who)).status,403);
  }
  assert.equal((await req(`/fragebogen/day-tracking/${glId}/${day}/summary`,null,'GET',h.tokenFor(adminId))).data.kmRequired,false);
});

import assert from 'node:assert/strict';
import {test} from 'node:test';
import {readFile} from 'node:fs/promises';
import {PGlite} from '@electric-sql/pglite';
const beforeGuards=await readFile(new URL('./fixtures/dayKmGuardsBeforeVehicle.sql',import.meta.url),'utf8');
const migration=await readFile(new URL('../supabase/migrations/20261130100721_day_vehicle_km_constraints.sql',import.meta.url),'utf8');
async function database(){
 const db=new PGlite();
 await db.exec(`CREATE TABLE public.fb_day_tracking(id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,created_at timestamptz DEFAULT '2026-11-09',day_start_time time,day_end_time time,km_stand_start numeric,km_stand_end numeric,km_stand_start_deferred bool NOT NULL DEFAULT false,status text DEFAULT 'active',vehicle_usage text NOT NULL DEFAULT 'undecided');`);
 await db.exec(beforeGuards);return db;
}

test('original DB guards reproduce both no-car write failures; migration fixes both without rewriting existing rows',async()=>{
 const db=await database();try{
 await assert.rejects(()=>db.exec("INSERT INTO fb_day_tracking(day_start_time,vehicle_usage) VALUES('08:15','without_car')"),/active_missing_start_km/);
 await assert.rejects(()=>db.exec("INSERT INTO fb_day_tracking(day_start_time,day_end_time,status,vehicle_usage) VALUES('08:15','16:45','completed','without_car')"),/completed_requires_km/);
 await db.exec("INSERT INTO fb_day_tracking(day_start_time,day_end_time,km_stand_start,km_stand_end,status,vehicle_usage) VALUES('08:15','16:45',123,145,'completed','with_car')");
 const before=(await db.query('SELECT * FROM fb_day_tracking')).rows;
 await db.exec(migration);
 assert.deepEqual((await db.query('SELECT * FROM fb_day_tracking')).rows,before);
 await db.exec("INSERT INTO fb_day_tracking(day_start_time,vehicle_usage) VALUES('08:15','without_car'); INSERT INTO fb_day_tracking(day_start_time,day_end_time,status,vehicle_usage) VALUES('08:15','16:45','completed','without_car')");
 }finally{await db.close();}
});

test('new DB guards keep times and KM mandatory for car/undecided days; numeric and status guards stay active',async()=>{
 const db=await database();try{
 await db.exec(migration);
 for(const mode of ['with_car','undecided']){
  await assert.rejects(()=>db.exec(`INSERT INTO fb_day_tracking(day_start_time,vehicle_usage) VALUES('08:15','${mode}')`),/active_missing_start_km/);
  await db.exec(`INSERT INTO fb_day_tracking(day_start_time,vehicle_usage,km_stand_start_deferred) VALUES('08:15','${mode}',true)`);
  await assert.rejects(()=>db.exec(`INSERT INTO fb_day_tracking(day_start_time,day_end_time,status,vehicle_usage,km_stand_start_deferred) VALUES('08:15','16:45','completed','${mode}',true)`),/completed_requires_km/);
 }
 await assert.rejects(()=>db.exec("INSERT INTO fb_day_tracking(day_start_time,status,vehicle_usage) VALUES('08:15','completed','without_car')"),/completed_requires_km/);
 await assert.rejects(()=>db.exec("INSERT INTO fb_day_tracking(day_start_time,day_end_time,status,vehicle_usage,km_stand_start,km_stand_end) VALUES('08:15','16:45','completed','without_car',200,100)"),/km_values_valid/);
 await assert.rejects(()=>db.exec("INSERT INTO fb_day_tracking(status,vehicle_usage) VALUES('invalid','without_car')"),/status_check/);
 }finally{await db.close();}
});

import express from 'express';
import { readFile } from 'node:fs/promises';
import cors from 'cors';
import { createCustomerAccessHarness, glId, testGlId, id } from './customerAccessHarness.mjs';
export { glId, testGlId, id };

export async function createHomeofficeDayFixture() {
  const h = await createCustomerAccessHarness({ actualAdminPages: true });
  await h.db.exec(`
    ALTER TABLE fb_day_tracking ALTER COLUMN created_at SET DEFAULT now();
    ALTER TABLE fb_day_tracking ALTER COLUMN km_stand_start_deferred SET DEFAULT false;
    UPDATE fb_day_tracking SET km_stand_start_deferred=false WHERE km_stand_start_deferred IS NULL;
    ALTER TABLE fb_day_tracking ALTER COLUMN km_stand_start_deferred SET NOT NULL;
    ALTER TABLE fb_day_tracking ALTER COLUMN updated_at SET DEFAULT now();
    CREATE FUNCTION day_fixture_touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.updated_at=clock_timestamp(); RETURN NEW; END $$;
    CREATE TRIGGER day_fixture_touch BEFORE UPDATE ON fb_day_tracking FOR EACH ROW EXECUTE FUNCTION day_fixture_touch();
    CREATE UNIQUE INDEX day_owner_date ON fb_day_tracking(gebietsleiter_id,tracking_date);
    ALTER TABLE fb_zusatz_zeiterfassung ALTER COLUMN created_at SET DEFAULT now();
    ALTER TABLE fb_zusatz_zeiterfassung ALTER COLUMN updated_at SET DEFAULT now();
    CREATE TABLE zeiterfassung_wochen_checks(id uuid PRIMARY KEY DEFAULT gen_random_uuid(),gebietsleiter_id uuid,week_start_date date,confirmed_at timestamptz DEFAULT now(),UNIQUE(gebietsleiter_id,week_start_date));
  `);
  await h.db.exec(`ALTER TABLE fb_zeiterfassung_submissions ADD COLUMN fragebogen_id uuid;
    ALTER TABLE fb_zeiterfassung_submissions ADD COLUMN response_id uuid;
    ALTER TABLE fb_zeiterfassung_submissions ADD COLUMN food_prozent int;`);
  await h.db.query('INSERT INTO auth.users VALUES($1)',[testGlId]);
  await h.db.query("INSERT INTO users(id,role,gebietsleiter_id) VALUES($1,'gl',$2)",[testGlId,testGlId]);
  h.accounts.set(testGlId,{...h.accounts.get(glId),id:testGlId,email:'other-gl@example.test'});
  await h.db.exec(await readFile(new URL('../fixtures/dayKmGuardsBeforeVehicle.sql', import.meta.url), 'utf8'));
  await h.db.exec(await readFile(new URL('../../supabase/migrations/20261130100721_day_vehicle_km_constraints.sql', import.meta.url), 'utf8'));
  const guardedFetch = globalThis.fetch;
  const writable = new Set(['fb_day_tracking','fb_zusatz_zeiterfassung','fb_zeiterfassung_submissions','zeiterfassung_wochen_checks']);
  const identifier = value => {
    if (!/^[a-z_][a-z0-9_]*$/.test(value)) throw Error('Invalid fixture identifier');
    return '"' + value + '"';
  };
  const normalize = rows => rows.map(row => Object.fromEntries(Object.entries(row).map(([key,value]) => [key,
    value instanceof Date ? /date$/.test(key) ? value.toISOString().slice(0,10) : value.toISOString() : value])));
  h.writes = [];
  h.failReadsFor = null;
  globalThis.fetch = async (input, init) => {
    const url = new URL(typeof input === 'string' ? input : input.url || String(input));
    const table = url.pathname.split('/').at(-1);
    const method = init?.method || 'GET';
    if (url.origin !== h.dataOrigin || !url.pathname.startsWith('/rest/v1/')) return guardedFetch(input, init);
    if (method === 'GET' && h.failReadsFor === table) return new Response(JSON.stringify({message:'Synthetic activity read failure'}),{status:503});
    if (!['POST','PATCH'].includes(method)) return guardedFetch(input, init);
    if (!writable.has(table)) throw Error('Unexpected isolated business write: ' + table);
    h.writes.push({table,method,query:Object.fromEntries(url.searchParams)});
    try {
      const body = JSON.parse(init.body);
      const results = [];
      for (const row of Array.isArray(body) ? body : [body]) {
        const keys = Object.keys(row), args = Object.values(row);
        let sql;
        if (method === 'POST') {
          sql = `INSERT INTO ${identifier(table)} (${keys.map(identifier).join(',')}) VALUES (${keys.map((_,i)=>'$'+(i+1)).join(',')})`;
          if (url.searchParams.has('on_conflict')) {
            const conflict = url.searchParams.get('on_conflict').split(',').map(identifier).join(',');
            sql += ` ON CONFLICT (${conflict}) DO UPDATE SET ${keys.map(k=>identifier(k)+'=excluded.'+identifier(k)).join(',')}`;
          }
        } else {
          const filters = [];
          for (const [key,value] of url.searchParams) {
            if (key === 'select') continue;
            if (!value.startsWith('eq.')) throw Error('Unsupported fixture write filter');
            args.push(value.slice(3));
            filters.push(identifier(key)+'=$'+args.length);
          }
          if (!filters.length) throw Error('Unscoped fixture write');
          sql = `UPDATE ${identifier(table)} SET ${keys.map((k,i)=>identifier(k)+'=$'+(i+1)).join(',')} WHERE ${filters.join(' AND ')}`;
        }
        results.push(...(await h.db.query(sql+' RETURNING *',args)).rows);
      }
      const rows = normalize(results);
      const single = new Headers(init.headers).get('Accept')?.includes('application/vnd.pgrst.object');
      return new Response(JSON.stringify(single ? rows[0] ?? null : rows),{status:200,headers:{'Content-Type':'application/json'}});
    } catch (error) {
      h.errors.push(error.message);
      return new Response(JSON.stringify({message:error.message}),{status:400});
    }
  };
  const [{authenticateToken,blockCustomerBusinessRoutes},{default:fragebogen},{default:wochenCheck},{default:auth}] = await Promise.all([
    import('../../src/middleware/auth.ts'),import('../../src/routes/fragebogen.ts'),import('../../src/routes/wochenCheck.ts'),import('../../src/routes/auth.ts')
  ]);
  const app = express();
  app.use(cors({origin:true})); app.use(express.json());
  app.use('/api/auth',auth);
  app.use('/api',authenticateToken,blockCustomerBusinessRoutes);
  app.use('/api/fragebogen',fragebogen);
  app.use('/api/wochen-check',wochenCheck);
  app.get('/api/gebietsleiter/:id/onboarding/:key',(_req,res)=>res.json({hasRead:true}));
  app.get('/api/gebietsleiter/:id',async(req,res)=>res.json((await h.db.query('SELECT * FROM gebietsleiter WHERE id=$1',[req.params.id])).rows[0]));
  app.get('/api/*',(_req,res)=>res.json([]));
  const server = app.listen(0,'127.0.0.1');
  await new Promise(resolve=>server.once('listening',resolve));
  const base = `http://127.0.0.1:${server.address().port}/api`;
  const close = h.close;
  return Object.assign(h,{
    base,
    async reset() { await h.db.exec('TRUNCATE fb_day_tracking,fb_zusatz_zeiterfassung,fb_zeiterfassung_submissions,zeiterfassung_wochen_checks'); h.writes.length=0; h.errors.length=0; h.failReadsFor=null; },
    async addHomeoffice(date, owner=glId) {
      await h.db.query(`INSERT INTO fb_zusatz_zeiterfassung(gebietsleiter_id,entry_date,reason,reason_label,zeit_von,zeit_bis,zeit_diff,is_work_time_deduction)
        VALUES($1,$2,'homeoffice','Homeoffice','07:00:00','13:00:00','6:00:00',false),($1,$2,'unterbrechung','Unterbrechung','13:00:00','13:30:00','0:30:00',true),($1,$2,'homeoffice','Homeoffice','13:30:00','15:20:00','1:50:00',false)`,[owner,date]);
    },
    async close() { await new Promise(resolve=>server.close(resolve)); await close(); }
  });
}

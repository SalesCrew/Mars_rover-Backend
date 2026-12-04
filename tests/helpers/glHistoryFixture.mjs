import http from 'node:http';
import express from 'express';
import { readFile } from 'node:fs/promises';
import { createHomeofficeDayFixture, glId, testGlId, id } from './homeofficeDayFixture.mjs';
import { adminPageRest } from './adminPageFixture.mjs';
export { glId, testGlId, id };

// Synthetic questionnaire history in a local PGlite database, never a prod copy.
// Reads go through a PostgREST stand-in that behaves like Supabase where it matters:
// long request URLs are accepted, the full query is echoed in Content-Location and
// every read is capped at 1000 rows. Node's real fetch parses those responses, so a
// single read with hundreds of run IDs fails exactly like production
// (UND_ERR_HEADERS_OVERFLOW, response headers above 16 KB).
export async function createGlHistoryFixture() {
  const h = await createHomeofficeDayFixture();
  await h.db.exec(`
    ALTER TABLE fb_response_answers ADD COLUMN IF NOT EXISTS module_id uuid;
    ALTER TABLE fb_response_answers ADD COLUMN IF NOT EXISTS answer_kind text;
    ALTER TABLE fb_response_answers ADD COLUMN IF NOT EXISTS answer_text text;
    ALTER TABLE fb_response_answers ADD COLUMN IF NOT EXISTS answer_numeric numeric;
    ALTER TABLE fb_response_answers ADD COLUMN IF NOT EXISTS answer_boolean bool;
    ALTER TABLE fb_response_answers ADD COLUMN IF NOT EXISTS created_at timestamptz DEFAULT now();
    ALTER TABLE fb_response_answers ADD COLUMN IF NOT EXISTS updated_at timestamptz DEFAULT now();
    ALTER TABLE fb_zeiterfassung_submissions ALTER COLUMN created_at SET DEFAULT now();
    -- production types used by the deferral SQL function
    ALTER TABLE fb_zeiterfassung_submissions ALTER COLUMN besuchszeit_von TYPE time USING NULLIF(besuchszeit_von,'')::time;
    ALTER TABLE fb_zeiterfassung_submissions ALTER COLUMN besuchszeit_bis TYPE time USING NULLIF(besuchszeit_bis,'')::time;
  `);
  await h.db.exec(await readFile(new URL('../../supabase/migrations/20261201162045_perfect_store_deferred_visits.sql', import.meta.url), 'utf8'));

  const rest = express();
  rest.use((req, res, next) => { res.setHeader('Content-Location', req.originalUrl.replace(/^\/rest\/v1/, '')); next(); });
  rest.get('/rest/v1/:table', await adminPageRest(h.db, { errors: h.errors, calls: h.calls, rowCap: 1000 }));
  const server = http.createServer({ maxHeaderSize: 256 * 1024 }, rest).listen(0, '127.0.0.1');
  await new Promise((resolve, reject) => { server.once('listening', resolve); server.once('error', reject); });
  const readOrigin = `http://127.0.0.1:${server.address().port}`;

  const rpc = {
    save_deferred_questionnaire: 'p_response_id=>$1::uuid,p_gl_id=>$2::uuid,p_answers=>$3::jsonb,p_expected=>$4::jsonb,p_complete=>$5::boolean',
    defer_visit_questionnaire: 'p_visit_id=>$1::uuid,p_fragebogen_id=>$2::uuid,p_gl_id=>$3::uuid',
  };
  const order = {
    save_deferred_questionnaire: ['p_response_id', 'p_gl_id', 'p_answers', 'p_expected', 'p_complete'],
    defer_visit_questionnaire: ['p_visit_id', 'p_fragebogen_id', 'p_gl_id'],
  };
  const json = (body, status = 200) => new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });
  h.reads = [];
  h.rpcCalls = [];
  const previousFetch = globalThis.fetch;
  globalThis.fetch = async (input, init) => {
    const url = new URL(typeof input === 'string' ? input : input.url || String(input));
    const method = (init?.method || 'GET').toUpperCase();
    if (url.origin !== h.dataOrigin || !url.pathname.startsWith('/rest/v1/')) return previousFetch(input, init);
    const name = url.pathname.split('/').at(-1);
    if (url.pathname.startsWith('/rest/v1/rpc/')) {
      if (!rpc[name]) throw Error('Unexpected isolated rpc: ' + name);
      const body = JSON.parse(init.body);
      h.rpcCalls.push(name);
      try {
        const args = order[name].map(key => ['p_answers', 'p_expected'].includes(key) ? JSON.stringify(body[key]) : body[key]);
        const { rows } = await h.db.query(`SELECT public.${name}(${rpc[name]}) AS result`, args);
        return json(rows[0].result);
      } catch (error) {
        return json({ message: error.message, code: error.code }, error.code === '42501' ? 403 : error.code === '40001' ? 409 : 400);
      }
    }
    if (method === 'GET') {
      if (h.failReadsFor === name) return json({ message: 'Synthetic read failure' }, 503);
      h.reads.push({ table: name, urlChars: (url.pathname + url.search).length });
      return previousFetch(readOrigin + url.pathname + url.search, init);
    }
    return previousFetch(input, init);
  };

  // One active Perfect Store questionnaire for the synthetic market, 4 required yes/no questions.
  const fragebogenId = id(7001), moduleId = id(7002), questionIds = [id(7011), id(7012), id(7013), id(7014)];
  h.ps = { fragebogenId, moduleId, questionIds, marketId: 'DEMO-1' };
  h.seedQuestionnaire = async () => {
    await h.db.query(`INSERT INTO fb_fragebogen(id,name,description,start_date,end_date,status) VALUES($1,'Perfect Store Q4 (synthetisch)','Testfragebogen',current_date-60,current_date+60,'active')`, [fragebogenId]);
    await h.db.query(`INSERT INTO fb_fragebogen_markets(fragebogen_id,market_id) VALUES($1,'DEMO-1')`, [fragebogenId]);
    // Earlier quarters' runs live in other markets: a completed run in DEMO-1 would
    // (correctly) block deferring a new run there.
    await h.db.query(`INSERT INTO markets(id,name,chain,address,city) SELECT 'SYN-H'||n,'Synthetischer Markt '||n,'Billa+','Teststraße '||n,'Wien'
      FROM generate_series(1,5) n ON CONFLICT (id) DO NOTHING`);
    await h.db.query(`INSERT INTO fb_modules(id,name,description) VALUES($1,'Perfect Store Distribution','Synthetisches Modul')`, [moduleId]);
    await h.db.query(`INSERT INTO fb_fragebogen_modules(fragebogen_id,module_id,order_index) VALUES($1,$2,0)`, [fragebogenId, moduleId]);
    for (const [i, qid] of questionIds.entries()) {
      await h.db.query(`INSERT INTO fb_questions(id,type,question_text,distributionsziel) VALUES($1,'yesno',$2,true)`, [qid, `Produkt ${i + 1} platziert?`]);
      await h.db.query(`INSERT INTO fb_module_questions(module_id,question_id,local_id,order_index,required) VALUES($1,$2,$3,$4,true)`, [moduleId, qid, 'q' + (i + 1), i + 1]);
    }
  };
  // count completed runs for the GL, one per hour back from now; each with 4 answers (yes,yes,no,yes).
  h.seedRuns = async (count, owner = glId) => {
    await h.db.query(`INSERT INTO fb_responses(id,fragebogen_id,gebietsleiter_id,market_id,status,started_at,completed_at)
      SELECT gen_random_uuid(),$1,$2,'SYN-H'||(1+n%5),'completed',now()-(n||' hours')::interval,now()-(n||' hours')::interval+interval '10 minutes'
      FROM generate_series(1,$3::int) n`, [fragebogenId, owner, count]);
    await h.db.query(`INSERT INTO fb_response_answers(id,response_id,question_id,module_id,question_type,answer_kind,answer_boolean,answered_at)
      SELECT gen_random_uuid(),r.id,q.id,$1,'yesno','boolean',q.ord<>3,r.started_at+(q.ord||' minutes')::interval
      FROM fb_responses r CROSS JOIN unnest($2::uuid[]) WITH ORDINALITY AS q(id,ord)
      WHERE r.gebietsleiter_id=$3 AND NOT EXISTS(SELECT 1 FROM fb_response_answers a WHERE a.response_id=r.id)`, [moduleId, questionIds, owner]);
  };
  // A recorded visit today whose questionnaire was saved for later through the real SQL function.
  h.seedDeferredVisit = async (owner = glId) => {
    const { rows: [visit] } = await h.db.query(`INSERT INTO fb_zeiterfassung_submissions(id,market_id,gebietsleiter_id,besuchszeit_von,besuchszeit_bis,besuchszeit_diff,created_at)
      VALUES(gen_random_uuid(),'DEMO-1',$1,'09:00','09:05','0:05:00',now()) RETURNING id`, [owner]);
    const { rows: [deferred] } = await h.db.query('SELECT public.defer_visit_questionnaire($1,$2,$3) AS id', [visit.id, fragebogenId, owner]);
    return { visitId: visit.id, responseId: deferred.id };
  };
  h.resetHistory = async () => {
    await h.db.exec('TRUNCATE fb_response_visit_context,fb_response_answers,fb_responses,fb_module_questions,fb_fragebogen_modules,fb_fragebogen_markets,fb_questions,fb_modules,fb_fragebogen,fb_zeiterfassung_submissions CASCADE');
    h.reads.length = 0; h.rpcCalls.length = 0; h.errors.length = 0; h.failReadsFor = null;
  };
  const close = h.close;
  h.close = async () => { globalThis.fetch = previousFetch; await new Promise(resolve => server.close(resolve)); await close(); };
  return h;
}

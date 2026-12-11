import express from 'express';
import cors from 'cors';
import { PGlite } from '@electric-sql/pglite';
import { readFile } from 'node:fs/promises';
import { createProdSchema } from './prodSchemaClone.mjs';
import { createPostgrestStandIn, PG_TYPE_PARSERS } from './postgrestStandIn.mjs';

// Jahresabschluss test environment. Everything is local and disposable:
// - PGlite with the production table structure (no production rows),
// - the year archive migration,
// - a PostgREST and Auth stand-in on 127.0.0.1,
// - the real backend routers mounted in the same order as src/index.ts.
// All data is generated below. Any request to a non-loopback host throws.

export const uid = n => `a0000000-0000-4000-8000-${String(n).padStart(12, '0')}`;
// As in production, a GL's user id is also its gebietsleiter id.
export const adminId = uid(1), customerId = uid(2), glId = uid(3), otherGlId = uid(4);
export const glUserId = glId, otherGlUserId = otherGlId;
export const fragebogenId = uid(60);
export const ARCHIVE_YEAR = 2026;
export const ARCHIVE_END = '2026-11-30';
// Sign-in for browser tests: these synthetic accounts accept TEST_PASSWORD only.
export const TEST_PASSWORD = 'Isolated-Archive-Test-2026!';
const EMAILS = { [uid(1)]: 'admin@example.test', [uid(2)]: 'customer@example.test', [uid(3)]: 'gl@example.test' };
export const CUSTOMER_PERMISSIONS = Object.fromEntries(
  ['dashboard', 'vorbesteller', 'vorverkauf', 'produktersatz', 'nara-incentive', 'zeiterfassung']
    .map(page => [page, { view: true, export: true }])
);

const listen = async (app, port = 0) => {
  const server = app.listen(port, '127.0.0.1');
  await new Promise((resolve, reject) => { server.once('listening', resolve); server.once('error', reject); });
  return { server, origin: `http://127.0.0.1:${server.address().port}` };
};

// Dates of the synthetic data. "in" rows belong to the archive 01.01.2026–30.11.2026.
// Timestamps sit on the Vienna day boundaries (UTC+1 in winter).
export const SEED = {
  waves: [
    { id: uid(100), name: 'Welle Q1 2026', start: '2026-01-05', end: '2026-03-31', status: 'past', in: true },
    { id: uid(101), name: 'Welle bis Stichtag', start: '2026-11-01', end: '2026-11-30', status: 'past', in: true },
    { id: uid(102), name: 'Gelöschte Welle 2026', start: '2026-05-01', end: '2026-05-31', status: 'past', in: true, deleted: true },
    { id: uid(103), name: 'Welle Anfang Dezember', start: '2026-12-01', end: '2026-12-07', status: 'past', in: false },
    { id: uid(104), name: 'Laufende Welle', start: '2026-12-01', end: '2027-01-31', status: 'active', in: false },
    { id: uid(105), name: 'Welle Dezember 2025', start: '2025-12-01', end: '2025-12-31', status: 'past', in: false },
  ],
  // created_at instants; `in` = Vienna day within the archive.
  vorverkauf: [
    { id: uid(200), at: '2025-12-31T22:30:00Z', reason: 'OOS', in: false },          // 31.12.2025 23:30 Vienna
    { id: uid(201), at: '2025-12-31T23:30:00Z', reason: 'OOS', in: true },           // 01.01.2026 00:30 Vienna
    { id: uid(202), at: '2026-07-15T10:00:00Z', reason: 'Platzierung', in: true },
    { id: uid(203), at: '2026-11-30T22:59:59Z', reason: 'Listungslücke', in: true }, // 30.11. 23:59:59 Vienna
    { id: uid(204), at: '2026-11-30T23:00:00Z', reason: 'OOS', in: false },          // 01.12. 00:00 Vienna
    { id: uid(205), at: '2026-03-10T09:00:00Z', reason: 'Produkttausch', in: true },
    { id: uid(206), at: '2026-12-05T09:00:00Z', reason: 'Produkttausch', in: false },
  ],
  nara: [
    { id: uid(300), at: '2026-02-01T08:00:00Z', in: true },
    { id: uid(301), at: '2026-11-30T22:59:59Z', in: true },
    { id: uid(302), at: '2026-11-30T23:00:00Z', in: false },
    { id: uid(303), at: '2026-12-09T08:00:00Z', in: false },
  ],
  responses: [
    { id: uid(400), started: '2026-11-30T20:00:00Z', completed: '2026-11-30T22:30:00Z', in: true },
    { id: uid(401), started: '2026-11-30T22:00:00Z', completed: '2026-11-30T23:10:00Z', in: false }, // completed 01.12. Vienna
    { id: uid(402), started: '2026-04-01T08:00:00Z', completed: null, in: true },                   // in progress, started in archive
    { id: uid(403), started: '2026-12-02T08:00:00Z', completed: '2026-12-02T09:00:00Z', in: false },
  ],
  visits: [
    { id: uid(500), at: '2026-06-01T07:00:00Z', in: true },
    { id: uid(501), at: '2026-11-30T22:15:00Z', in: true },
    { id: uid(502), at: '2026-11-30T23:15:00Z', in: false },
    { id: uid(503), at: '2026-12-10T07:00:00Z', in: false },
  ],
  zusatz: [
    { id: uid(600), date: '2026-11-30', in: true },
    { id: uid(601), date: '2026-12-01', in: false },
    { id: uid(602), date: '2026-01-01', in: true },
    { id: uid(603), date: '2025-12-31', in: false },
  ],
};

// Day tracking: more than 1000 archived days so the admin list must page.
export function dayTrackingSeed() {
  const rows = [];
  const add = (gl, date) => rows.push({ gl, date, in: date >= '2026-01-01' && date <= ARCHIVE_END });
  for (let d = new Date('2025-12-20T00:00:00Z'); d <= new Date('2026-12-10T00:00:00Z'); d.setUTCDate(d.getUTCDate() + 1)) {
    const date = d.toISOString().slice(0, 10);
    for (let g = 0; g < 4; g++) add(uid(700 + g), date);
  }
  return rows;
}

export async function createYearArchiveHarness({ port = 0, rowCap = 1000 } = {}) {
  if (process.env.SUPABASE_URL && !/^http:\/\/127\.0\.0\.1(?::|\/)/.test(process.env.SUPABASE_URL)) {
    throw Error('Refusing non-isolated Supabase configuration');
  }
  const db = new PGlite({ parsers: PG_TYPE_PARSERS });
  await db.exec(`CREATE ROLE anon; CREATE ROLE authenticated; CREATE ROLE service_role BYPASSRLS;
    CREATE SCHEMA auth; CREATE TABLE auth.users(id uuid PRIMARY KEY);`);
  const tables = await createProdSchema(db);
  await db.exec(await readFile(new URL('../../supabase/migrations/20261211100000_year_archive.sql', import.meta.url), 'utf8'));

  const accounts = new Map(), tokens = new Map();
  let seq = 1;
  const addUser = async (id, role, first, last, glRef = null) => {
    await db.query('INSERT INTO auth.users VALUES($1)', [id]);
    await db.query('INSERT INTO users(id, role, first_name, last_name, gebietsleiter_id) VALUES($1,$2,$3,$4,$5)', [id, role, first, last, glRef]);
    accounts.set(id, { id, email: EMAILS[id] || `${role}-${id.slice(-4)}@example.test`, role: 'authenticated', aud: 'authenticated', app_metadata: {}, user_metadata: {} });
  };
  await db.query(`INSERT INTO gebietsleiter(id, name, address, postal_code, city, phone, email, password_hash)
    VALUES ($1,'Robin Muster','Teststraße 1','1010','Wien','000','gl@example.test','x'),
           ($2,'Kim Beispiel','Teststraße 2','1020','Wien','000','gl2@example.test','x')`, [glId, otherGlId]);
  for (let g = 0; g < 4; g++) {
    await db.query(`INSERT INTO gebietsleiter(id, name, address, postal_code, city, phone, email, password_hash)
      VALUES ($1,$2,'Teststraße','1010','Wien','000',$3,'x')`, [uid(700 + g), `Tages-GL ${g + 1}`, `day${g}@example.test`]);
  }
  await addUser(adminId, 'admin', 'Alex', 'Admin');
  await addUser(customerId, 'customer', 'Bettina', 'Kundin');
  await addUser(glUserId, 'gl', 'Robin', 'Muster', glId);
  await addUser(otherGlUserId, 'gl', 'Kim', 'Beispiel', otherGlId);
  for (let g = 0; g < 4; g++) await addUser(uid(700 + g), 'gl', 'Tages', `GL ${g + 1}`, uid(700 + g));
  await db.query('INSERT INTO customer_access(user_id, email, is_active, permissions) VALUES($1,$2,true,$3)',
    [customerId, 'customer@example.test', JSON.stringify(CUSTOMER_PERMISSIONS)]);

  await db.query(`INSERT INTO markets(id, internal_id, name, chain, city, address, postal_code, gebietsleiter_id) VALUES
    ('M-1','I-1','Musterfiliale','BILLA','Wien','Beispielgasse 1','1010',$1),('M-2','I-2','Testmarkt','SPAR','Graz','Probeweg 2','8010',$1),
    ('M-3','I-3','Probefiliale','BILLA','Linz','Musterweg 3','4020',$1),('M-4','I-4','Beispielmarkt','SPAR','Salzburg','Testplatz 4','5020',$1)`, [glId]);

  for (const w of SEED.waves) {
    await db.query(`INSERT INTO wellen(id, name, start_date, end_date, status, goal_type, goal_value, is_deleted, created_by)
      VALUES ($1,$2,$3,$4,$5,'value',1000,$6,$7)`, [w.id, w.name, w.start, w.end, w.status, Boolean(w.deleted), adminId]);
    await db.query(`INSERT INTO wellen_markets(welle_id, market_id) VALUES ($1,'M-1')`, [w.id]);
    const displayId = uid(Number(w.id.slice(-3)) + 8000);
    await db.query(`INSERT INTO wellen_displays(id, welle_id, name, target_number, item_value, display_order) VALUES ($1,$2,'Testdisplay',10,50,0)`, [displayId, w.id]);
    for (let i = 0; i < 3; i++) {
      await db.query(`INSERT INTO wellen_submissions(welle_id, gebietsleiter_id, market_id, item_type, item_id, quantity, value_per_unit, created_at)
        VALUES ($1,$2,'M-1','display',$3,$4,50,$5)`, [w.id, glId, displayId, i + 1, w.end + 'T09:00:00Z']);
    }
    await db.query(`INSERT INTO wellen_photos(welle_id, gebietsleiter_id, market_id, photo_url) VALUES ($1,$2,'M-1','synthetic/photo.png')`, [w.id, glId]);
  }
  for (const v of SEED.vorverkauf) {
    await db.query(`INSERT INTO vorverkauf_entries(id, gebietsleiter_id, market_id, reason, status, created_at) VALUES ($1,$2,'M-1',$3,'pending',$4)`,
      [v.id, glId, v.reason, v.at]);
  }
  for (const n of SEED.nara) {
    await db.query('INSERT INTO nara_incentive_submissions(id, gebietsleiter_id, market_id, created_at) VALUES ($1,$2,$3,$4)', [n.id, glId, 'M-1', n.at]);
  }
  await db.query(`INSERT INTO fb_fragebogen(id, name, start_date, end_date, status) VALUES ($1,'Testfragebogen','2025-01-01','2027-12-31','active')`, [fragebogenId]);
  for (const [i, r] of SEED.responses.entries()) {
    await db.query(`INSERT INTO fb_responses(id, fragebogen_id, gebietsleiter_id, market_id, status, started_at, completed_at) VALUES ($1,$2,$3,$4,$5,$6,$7)`,
      [r.id, fragebogenId, glUserId, 'M-' + (i + 1), r.completed ? 'completed' : 'in_progress', r.started, r.completed]);
  }
  for (const z of SEED.visits) {
    await db.query(`INSERT INTO fb_zeiterfassung_submissions(id, gebietsleiter_id, market_id, created_at, besuchszeit_von, besuchszeit_bis, besuchszeit_diff)
      VALUES ($1,$2,'M-1',$3,'08:00','09:00','01:00')`, [z.id, glId, z.at]);
  }
  for (const z of SEED.zusatz) {
    await db.query(`INSERT INTO fb_zusatz_zeiterfassung(id, gebietsleiter_id, entry_date, reason, reason_label, zeit_von, zeit_bis)
      VALUES ($1,$2,$3,'buero','Büro','08:00','10:00')`, [z.id, glId, z.date]);
  }
  const days = dayTrackingSeed();
  for (let i = 0; i < days.length; i += 500) {
    const chunk = days.slice(i, i + 500);
    const values = chunk.map((_, j) => `($${j * 2 + 1}, $${j * 2 + 2}, '08:00', '16:00', 'completed', 'without_car', '2026-01-01T00:00:00Z')`).join(',');
    await db.query(`INSERT INTO fb_day_tracking(gebietsleiter_id, tracking_date, day_start_time, day_end_time, status, vehicle_usage, created_at) VALUES ${values}`,
      chunk.flatMap(d => [d.gl, d.date]));
  }

  const tokenFor = id => {
    const body = Buffer.from(JSON.stringify({ sub: id, role: 'authenticated', exp: Math.floor(Date.now() / 1000) + 3600 })).toString('base64url');
    const token = Buffer.from('{"alg":"HS256","typ":"JWT"}').toString('base64url') + '.' + body + '.isolated-' + seq++;
    tokens.set(token, id);
    return token;
  };

  const writes = [], errors = [], reads = [];
  const rest = express();
  rest.use(express.json({ limit: '5mb' }));
  rest.get('/auth/v1/user', (req, res) => {
    const id = tokens.get(req.headers.authorization?.replace(/^Bearer /, ''));
    if (!id) return res.status(401).json({ msg: 'Invalid token' });
    res.json(accounts.get(id));
  });
  rest.post('/auth/v1/token', (req, res) => {
    const id = req.body.refresh_token?.startsWith('refresh-') ? req.body.refresh_token.slice(8)
      : req.body.password === TEST_PASSWORD ? [...accounts.values()].find(a => a.email === req.body.email)?.id : undefined;
    if (!id || !accounts.has(id)) return res.status(400).json({ error: 'invalid_grant' });
    res.json({ access_token: tokenFor(id), refresh_token: 'refresh-' + id, expires_in: 3600, token_type: 'bearer', user: accounts.get(id) });
  });
  rest.post('/auth/v1/logout', (_req, res) => res.status(204).end());
  // Only the archive table may change; every business table stays read-only here.
  rest.use(await createPostgrestStandIn(db, {
    rowCap,
    writable: new Set(['data_archives']),
    onWrite: w => writes.push(w),
    beforeRead: (table, req) => { reads.push({ table, query: { ...req.query } }); return null; },
    errors,
  }));
  const dataApi = await listen(rest);

  process.env.SUPABASE_URL = dataApi.origin;
  process.env.SUPABASE_SERVICE_KEY = 'sb_secret_year_archive_isolated_fixture';
  const originalFetch = globalThis.fetch;
  globalThis.fetch = (input, init) => {
    const url = new URL(typeof input === 'string' ? input : input.url || String(input));
    if (!['127.0.0.1', 'localhost'].includes(url.hostname)) throw Error('External network blocked: ' + url.origin);
    return originalFetch(input, init);
  };

  const route = name => import('../../src/routes/' + name + '.ts').then(m => m.default);
  const [{ authenticateToken, requireAdminRead }, { authorizeCustomerPage }, { default: authRouter }] = await Promise.all([
    import('../../src/middleware/auth.ts'), import('../../src/middleware/customerPageAccess.ts'), import('../../src/routes/auth.ts'),
  ]);
  const app = express();
  app.use(cors({ origin: true, exposedHeaders: ['Content-Disposition'] }));
  app.use(express.json({ limit: '50mb' }));
  app.use('/api/auth', authRouter);
  app.use('/api', authenticateToken);
  app.use('/api/customer', await route('customer'));
  app.use('/api', authorizeCustomerPage);
  app.use('/api/markets', await route('marketAdminComments'));
  app.use('/api/markets', await route('markets'));
  app.use('/api/gebietsleiter', await route('gebietsleiter'));
  app.use('/api/products', await route('products'));
  app.use('/api/wellen', await route('wellen'));
  app.use('/api/vorverkauf', await route('vorverkauf'));
  app.use('/api/activities', requireAdminRead, await route('activities'));
  app.use('/api/export', requireAdminRead, await route('export'));
  app.use('/api/fragebogen', await route('fragebogen'));
  app.use('/api/nara-incentive', await route('naraIncentive'));
  app.use('/api/data-archives', await route('dataArchives'));
  app.use('/api/wochen-check', await route('wochenCheck'));
  const api = await listen(app, port);

  // Fingerprint of every business table: row count plus an order-independent hash of all rows.
  const fingerprint = async () => {
    const out = {};
    for (const t of tables) {
      const r = (await db.query(`SELECT count(*)::int AS n, coalesce(md5(string_agg(md5(x::text), '' ORDER BY md5(x::text))), '') AS h FROM ${'"' + t + '"'} x`)).rows[0];
      out[t] = `${r.n}:${r.h}`;
    }
    return out;
  };

  return {
    db, tables, writes, errors, reads, tokenFor, fingerprint,
    base: api.origin + '/api',
    origin: api.origin,
    dataOrigin: dataApi.origin,
    async close() {
      globalThis.fetch = originalFetch;
      await Promise.all([new Promise(r => api.server.close(r)), new Promise(r => dataApi.server.close(r))]);
      await db.close();
    },
  };
}

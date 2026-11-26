import {
  createCustomerAccessHarness,
  glId,
  testGlId,
  id,
} from './customerAccessHarness.mjs';
export { glId, testGlId, id };

export async function createVisitHistoryFixture() {
  const h = await createCustomerAccessHarness({
    actualAdminPages: true,
    rowCap: 1000,
  });
  await h.db
    .exec(`ALTER TABLE fb_zeiterfassung_submissions ADD COLUMN IF NOT EXISTS fragebogen_id uuid;
    ALTER TABLE fb_zeiterfassung_submissions ADD COLUMN IF NOT EXISTS food_prozent int;
    ALTER TABLE fb_zeiterfassung_submissions ADD COLUMN IF NOT EXISTS response_id uuid;`);
  const guardedFetch = globalThis.fetch;
  h.pages = [];
  h.failAtOffset = null;
  globalThis.fetch = (input, init) => {
    const url = new URL(
      typeof input === 'string' ? input : input.url || String(input)
    );
    if (
      url.origin === h.dataOrigin &&
      url.pathname === '/rest/v1/fb_zeiterfassung_submissions'
    ) {
      const page = Object.fromEntries(url.searchParams);
      h.pages.push(page);
      if (h.failAtOffset !== null && Number(page.offset || 0) >= h.failAtOffset)
        return Promise.resolve(
          new Response(JSON.stringify({ message: 'Synthetic page failure' }), {
            status: 503,
            headers: { 'Content-Type': 'application/json' },
          })
        );
    }
    return guardedFetch(input, init);
  };
  h.seed = async (count = 1501) => {
    await h.db.exec(
      'TRUNCATE fb_zeiterfassung_submissions,fb_zusatz_zeiterfassung,fb_day_tracking'
    );
    await h.db.query(
      `INSERT INTO fb_zeiterfassung_submissions
      (id,market_id,gebietsleiter_id,besuchszeit_von,besuchszeit_bis,besuchszeit_diff,fahrzeit_diff,created_at)
      SELECT ('d0000000-0000-4000-8000-'||lpad(n::text,12,'0'))::uuid,'DEMO-1',$1,
        '08:00:00','08:20:00','00:20:00','00:00:00',
        CASE WHEN n<=1000 THEN '2026-11-25 08:00Z'::timestamptz ELSE '2026-11-24 08:00Z'::timestamptz END
      FROM generate_series(1,$2::int) n`,
      [glId, count]
    );
    await h.db.query(
      `INSERT INTO fb_zeiterfassung_submissions
      (id,market_id,gebietsleiter_id,created_at) SELECT
      ('e0000000-0000-4000-8000-'||lpad(n::text,12,'0'))::uuid,'DEMO-1',$1,'2026-11-26 08:00Z'
      FROM generate_series(1,25) n`,
      [testGlId]
    );
    for (const [day, end, work] of [
      ['2026-11-25', '16:30:00', '08:00:00'],
      ['2026-11-24', '14:00:00', '06:00:00'],
    ]) {
      await h.db.query(
        `INSERT INTO fb_day_tracking(id,gebietsleiter_id,tracking_date,day_start_time,day_end_time,status,total_arbeitszeit,skipped_first_fahrzeit)
        VALUES($1,$2,$3,'08:00:00',$4,'completed',$5,false)`,
        [day.endsWith('25') ? id(9301) : id(9302), glId, day, end, work]
      );
      if (day.endsWith('25')) await h.db.query(
        `INSERT INTO fb_zusatz_zeiterfassung(id,gebietsleiter_id,entry_date,reason,reason_label,zeit_von,zeit_bis,zeit_diff,is_work_time_deduction,created_at)
        VALUES($1,$2,$3,'unterbrechung','Unterbrechung','12:00:00','12:30:00','00:30:00',true,$4)`,
        [
          day.endsWith('25') ? id(9401) : id(9402),
          glId,
          day,
          day + 'T12:00:00Z',
        ]
      );
    }
    h.pages.length = 0;
    h.failAtOffset = null;
  };
  return h;
}

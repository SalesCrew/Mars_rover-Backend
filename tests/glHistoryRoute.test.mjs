import assert from 'node:assert/strict';
import { before, after, beforeEach, test } from 'node:test';
import { createGlHistoryFixture, glId, testGlId } from './helpers/glHistoryFixture.mjs';

// Synthetic data in a local PGlite database only. Production had GLs with 432-594
// questionnaire runs whose Historie failed with UND_ERR_HEADERS_OVERFLOW.
let h;
before(async () => { h = await createGlHistoryFixture(); });
after(async () => { await h?.close(); });
beforeEach(async () => { await h.resetHistory(); await h.seedQuestionnaire(); });

const history = async (owner = glId, actor = glId, requester = owner) => {
  const token = actor ? h.tokenFor(actor) : null;
  const r = await fetch(`${h.base}/fragebogen/responses/gl-history/${owner}?requester_gebietsleiter_id=${requester}`,
    { headers: token ? { Authorization: 'Bearer ' + token } : {} });
  return { status: r.status, data: await r.json() };
};

test('fixture mirrors Supabase: one read with all IDs of 450 runs overflows the 16 KB header limit', async () => {
  await h.seedRuns(450);
  const ids = (await h.db.query('SELECT id FROM fb_responses')).rows.map(r => r.id);
  await assert.rejects(
    fetch(`${h.dataOrigin}/rest/v1/fb_response_answers?select=id&response_id=in.(${ids.join(',')})`),
    error => error.cause?.code === 'UND_ERR_HEADERS_OVERFLOW'
  );
});

test('a GL with 450 runs and a deferred Perfect Store visit gets the full Historie with every answer', async () => {
  await h.seedRuns(450);
  const deferred = await h.seedDeferredVisit();
  const r = await history();
  assert.equal(r.status, 200, JSON.stringify(r.data));
  assert.equal(r.data.length, 451);
  const completed = r.data.filter(run => run.status === 'completed');
  assert.equal(completed.length, 450);
  for (const run of completed) {
    assert.equal(run.answers.length, 4, 'every completed run keeps all 4 answers, also beyond the 1000-row cap');
    assert.deepEqual(run.answers.map(a => a.answered_at), [...run.answers.map(a => a.answered_at)].sort());
    assert.deepEqual([run.distributionYes, run.distributionTotal, run.distributionScore], [3, 4, 75]);
    assert.equal(run.modules[0].questions.length, 4);
  }
  assert.equal(completed.reduce((n, run) => n + run.answers.length, 0), 1800);
  const open = r.data.find(run => run.id === deferred.responseId);
  assert.equal(open.status, 'in_progress');
  assert.deepEqual(open.answers, []);
  assert.deepEqual(r.data.map(run => run.started_at), [...r.data.map(run => run.started_at)].sort().reverse(), 'newest first, as before');
  assert.ok(Math.max(...h.reads.map(read => read.urlChars)) < 8000, 'no read URL grows with the number of runs');
  assert.deepEqual(h.errors, []);
});

test('below the header limit (300 runs, 1200 answers) the newest runs no longer lose their answers to the 1000-row cap', async () => {
  await h.seedRuns(300);
  const r = await history();
  assert.equal(r.status, 200);
  assert.equal(r.data.length, 300);
  const newest = r.data.slice(0, 50);
  assert.deepEqual(newest.map(run => run.answers.length), Array(50).fill(4));
  assert.deepEqual(newest.map(run => run.distributionScore), Array(50).fill(75));
  assert.equal(r.data.reduce((n, run) => n + run.answers.length, 0), 1200);
});

test('a failed answer read returns an error instead of a silently incomplete Historie', async () => {
  await h.seedRuns(120);
  h.failReadsFor = 'fb_response_answers';
  const r = await history();
  assert.equal(r.status, 500);
  assert.equal(Array.isArray(r.data), false);
});

test('a small Historie keeps the same response shape', async () => {
  await h.seedRuns(3);
  const r = await history();
  assert.equal(r.status, 200);
  assert.equal(r.data.length, 3);
  for (const run of r.data) {
    assert.deepEqual(Object.keys(run).sort(), ['answers', 'completed_at', 'distributionScore', 'distributionTotal', 'distributionYes', 'fragebogen', 'fragebogen_id',
      'gebietsleiter_id', 'id', 'market', 'market_id', 'modules', 'started_at', 'status'].sort());
    assert.equal(run.fragebogen.name, 'Perfect Store Q4 (synthetisch)');
    assert.match(run.market.name, /^Synthetischer Markt/);
    assert.deepEqual(Object.keys(run.answers[0]).sort(), ['answer_boolean', 'answer_file_url', 'answer_json', 'answer_kind', 'answer_numeric', 'answer_text', 'answered_at',
      'created_at', 'id', 'module_id', 'question_id', 'question_type', 'response_id', 'updated_at'].sort());
  }
});

test('only the GL itself can read its Historie', async () => {
  await h.seedRuns(2);
  assert.equal((await history(glId, null)).status, 401);
  assert.equal((await history(glId, testGlId)).status, 403);
  assert.equal((await history(glId, glId, testGlId)).status, 403);
});

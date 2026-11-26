import assert from 'node:assert/strict';
import { before, after, test } from 'node:test';
import {
  createVisitHistoryFixture,
  glId,
  testGlId,
} from './helpers/visitHistoryFixture.mjs';
import { adminId, customerId } from './helpers/customerAccessHarness.mjs';
let h, token;
before(async () => {
  h = await createVisitHistoryFixture();
  token = h.tokenFor(glId);
});
after(async () => h?.close());
const request = (query = '', who = token, owner = glId) =>
  fetch(h.base + '/fragebogen/zeiterfassung/gl/' + owner + query, {
    headers: who ? { Authorization: 'Bearer ' + who } : {},
  });

test('all own visits are returned beyond 1000 with stable order and unchanged records', async () => {
  await h.seed();
  const before = (
    await h.db.query('SELECT * FROM fb_zeiterfassung_submissions ORDER BY id')
  ).rows;
  const response = await request();
  assert.equal(response.status, 200);
  const rows = await response.json();
  assert.equal(rows.length, 1501);
  assert.equal(new Set(rows.map((r) => r.id)).size, 1501);
  assert.ok(rows.every((r) => r.gebietsleiter_id === glId && r.market.name));
  const expected = (
    await h.db.query(
      'SELECT id FROM fb_zeiterfassung_submissions WHERE gebietsleiter_id=$1 ORDER BY created_at DESC,id DESC',
      [glId]
    )
  ).rows.map((r) => r.id);
  assert.deepEqual(
    rows.map((r) => r.id),
    expected
  );
  assert.deepEqual(
    h.pages.map((p) => Number(p.offset || 0)),
    [0, 1000]
  );
  assert.ok(
    h.pages.every(
      (p) =>
        p.gebietsleiter_id === 'eq.' + glId &&
        p.order === 'created_at.desc,id.desc'
    )
  );
  assert.deepEqual(
    (await h.db.query('SELECT * FROM fb_zeiterfassung_submissions ORDER BY id'))
      .rows,
    before
  );
  assert.deepEqual(h.businessWrites, []);
  assert.deepEqual(h.errors, []);
});

test('empty, exact-page and page-plus-one histories finish without dropping or duplicating visits', async () => {
  for (const count of [0, 999, 1000, 1001, 2000]) {
    await h.seed(count);
    const response = await request();
    assert.equal(response.status, 200);
    const rows = await response.json();
    assert.equal(rows.length, count);
    assert.equal(new Set(rows.map((r) => r.id)).size, count);
    assert.equal(h.pages.length, Math.floor(count / 1000) + 1);
  }
});

test('explicit limit and offset remain scoped and work across the database row cap', async () => {
  await h.seed(2001);
  const expected = (
    await h.db.query(
      'SELECT id FROM fb_zeiterfassung_submissions WHERE gebietsleiter_id=$1 ORDER BY created_at DESC,id DESC',
      [glId]
    )
  ).rows.map((r) => r.id);
  for (const [query, start, length] of [
    ['?limit=12', 0, 12],
    ['?limit=1201&offset=700', 700, 1201],
    ['?offset=1000', 1000, 10],
    ['?limit=5&offset=5000', 5000, 0],
  ]) {
    const response = await request(query);
    assert.equal(response.status, 200);
    assert.deepEqual(
      (await response.json()).map((r) => r.id),
      expected.slice(start, start + length)
    );
  }
});

test('invalid pagination and unauthorized readers are rejected before reading visit data', async () => {
  h.pages.length = 0;
  for (const query of [
    '?limit=0',
    '?limit=-1',
    '?limit=1x',
    '?offset=-1',
    '?offset=abc',
    '?limit=1&limit=2',
  ])
    assert.equal((await request(query)).status, 400);
  assert.equal((await request('', null)).status, 401);
  assert.equal((await request('', token, testGlId)).status, 403);
  assert.equal((await request('', h.tokenFor(customerId))).status, 403);
  assert.deepEqual(h.pages, []);
  const adminResponse = await request('', h.tokenFor(adminId), testGlId);
  assert.equal(adminResponse.status, 200);
  assert.equal((await adminResponse.json()).length, 25);
});

test('a later-page failure returns an error rather than a truncated successful total', async () => {
  await h.seed();
  h.failAtOffset = 1000;
  try {
    const response = await request();
    assert.equal(response.status, 500);
    assert.ok(!Array.isArray(await response.json()));
  } finally {
    h.failAtOffset = null;
  }
  assert.deepEqual(h.businessWrites, []);
});

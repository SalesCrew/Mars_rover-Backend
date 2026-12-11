import assert from 'node:assert/strict';
import { test } from 'node:test';
// The TS module is loaded through tsx as CommonJS; take the exports from its namespace.
const mod = await import('../src/utils/dataArchive.ts');
const {
  viennaMidnightUtc, viennaDate, archiveBounds, isVisibleInScope, addDays, resolveArchiveScope, ArchiveScopeError,
} = mod.ArchiveScopeError ? mod : mod.default;

// Pure helpers of the Jahresabschluss filter; no database or network.
const archive = { id: '11111111-1111-4111-8111-111111111111', label: '2026', period_start: '2026-01-01', period_end: '2026-11-30' };
const summer = { ...archive, id: '22222222-2222-4222-8222-222222222222', period_end: '2026-07-31' };

test('Vienna midnight in winter, in summer and on both DST change days', () => {
  assert.equal(viennaMidnightUtc('2026-01-01'), '2025-12-31T23:00:00.000Z');
  assert.equal(viennaMidnightUtc('2026-08-01'), '2026-07-31T22:00:00.000Z');
  assert.equal(viennaMidnightUtc('2026-03-29'), '2026-03-28T23:00:00.000Z'); // clocks go forward at 02:00
  assert.equal(viennaMidnightUtc('2026-03-30'), '2026-03-29T22:00:00.000Z');
  assert.equal(viennaMidnightUtc('2026-10-25'), '2026-10-24T22:00:00.000Z'); // clocks go back at 03:00
  assert.equal(viennaMidnightUtc('2026-10-26'), '2026-10-25T23:00:00.000Z');
  assert.equal(viennaMidnightUtc('2026-12-01'), '2026-11-30T23:00:00.000Z');
  for (let d = '2026-01-01'; d <= '2027-01-01'; d = addDays(d, 1)) {
    assert.equal(viennaDate(viennaMidnightUtc(d)), d, d);
    assert.equal(viennaDate(new Date(Date.parse(viennaMidnightUtc(d)) - 1)), addDays(d, -1), d);
  }
});

test('archive bounds are half-open and match the SQL day membership', () => {
  assert.deepEqual(archiveBounds(archive, 'date'), { from: '2026-01-01', to: '2026-12-01' });
  assert.deepEqual(archiveBounds(archive, 'timestamp'), { from: '2025-12-31T23:00:00.000Z', to: '2026-11-30T23:00:00.000Z' });
  assert.deepEqual(archiveBounds(summer, 'timestamp'), { from: '2025-12-31T23:00:00.000Z', to: '2026-07-31T22:00:00.000Z' });
});

test('in-memory visibility for current data and for one archive', () => {
  const current = { kind: 'current', archives: [archive] };
  const only = { kind: 'archive', archive, archives: [archive] };
  const cases = [
    ['2025-12-31T22:59:59Z', false], ['2025-12-31T23:00:00Z', true],
    ['2026-11-30T22:59:59Z', true], ['2026-11-30T23:00:00Z', false],
  ];
  for (const [instant, inside] of cases) {
    assert.equal(isVisibleInScope(instant, only, 'timestamp'), inside, instant);
    assert.equal(isVisibleInScope(instant, current, 'timestamp'), !inside, instant);
  }
  assert.equal(isVisibleInScope('2026-11-30', only, 'date'), true);
  assert.equal(isVisibleInScope('2026-12-01', only, 'date'), false);
  assert.equal(isVisibleInScope(null, current, 'timestamp'), true);
  assert.equal(isVisibleInScope(null, only, 'timestamp'), false);
  assert.equal(isVisibleInScope('2026-05-05', { kind: 'all' }, 'date'), true);
});

test('scope resolution: GL is never filtered, explicit ranges include archives, bad ids are refused', async () => {
  const client = { from: () => ({ select: () => ({ is: () => ({ order: async () => ({ data: [archive], error: null }) }) }) }) };
  const req = (role, query = {}) => ({ user: { role }, query });
  assert.deepEqual(await resolveArchiveScope(req('gl'), client), { kind: 'all' });
  await assert.rejects(resolveArchiveScope(req('gl', { archive: archive.id }), client), e => e instanceof ArchiveScopeError && e.status === 403);
  assert.deepEqual(await resolveArchiveScope(req('admin'), client, { explicitRange: true }), { kind: 'all' });
  assert.equal((await resolveArchiveScope(req('admin'), client)).kind, 'current');
  assert.equal((await resolveArchiveScope(req('customer', { archive: archive.id }), client)).kind, 'archive');
  await assert.rejects(resolveArchiveScope(req('admin', { archive: 'x' }), client), e => e.status === 400);
  await assert.rejects(resolveArchiveScope(req('admin', { archive: ['a', 'b'] }), client), e => e.status === 400);
  await assert.rejects(resolveArchiveScope(req('admin', { archive: summer.id }), client), e => e.status === 404);
  // archiveId '' ignores the query parameter (routes that never offer archives).
  assert.equal((await resolveArchiveScope(req('admin', { archive: 'x' }), client, { archiveId: '' })).kind, 'current');
  // Before the migration exists there are no archives at all.
  const missing = { from: () => ({ select: () => ({ is: () => ({ order: async () => ({ data: null, error: { code: 'PGRST205' } }) }) }) }) };
  assert.deepEqual(await resolveArchiveScope(req('admin'), missing), { kind: 'all' });
});

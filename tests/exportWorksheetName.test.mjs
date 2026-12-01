import assert from 'node:assert/strict';
import { test } from 'node:test';
import ExcelJS from 'exceljs';
import names from '../src/utils/exportWorksheetName.ts';
const { exportWorksheetName } = names;

test('tab names satisfy the real ExcelJS validator while preserving valid names', async () => {
  const workbook = new ExcelJS.Workbook();
  const inputs = ['SPAR ISP/ESP Q4', '[Tour]:*?\\', 'History', 'history', "'Tour'", "O'Brien", 'A'.repeat(30) + "'End", '😀'.repeat(20), '\0\n[]:*?/\\ ', '\uD800', " ' ' '"];
  for (const input of inputs) {
    const name = exportWorksheetName(input, workbook.worksheets.map(sheet => sheet.name));
    assert.ok(name.length > 0 && name.length <= 31);
    assert.equal(/[\uD800-\uDFFF]/u.test(name), false, 'No unpaired surrogate is introduced');
    workbook.addWorksheet(name).getCell('A1').value = input;
  }
  const reread = new ExcelJS.Workbook(); await reread.xlsx.load(await workbook.xlsx.writeBuffer());
  assert.equal(reread.worksheets.length, inputs.length);
  assert.equal(exportWorksheetName('SPAR Q4'), 'SPAR Q4');
  assert.equal(exportWorksheetName("O'Brien"), "O'Brien");
});

test('case-insensitive, sanitized and truncated collisions remain unique, including reserved detail tabs', () => {
  assert.equal(exportWorksheetName('Buchungsdetails', ['Buchungsdetails']), 'Buchungsdetails (2)');
  assert.equal(exportWorksheetName('buchungsDETAILS', ['Buchungsdetails', 'buchungsdetails (2)']), 'buchungsDETAILS (3)');
  assert.equal(exportWorksheetName('History'), 'History (2)');
  assert.equal(exportWorksheetName('[]:*?/\\'), 'Export');
  const inputs = ['A/B', 'A:B', 'A B', 'x'.repeat(31) + 'A', 'x'.repeat(31) + 'B', 'x'.repeat(31) + 'C'];
  const used = [];
  for (const input of inputs) { const name = exportWorksheetName(input, used); assert.ok(!used.includes(name)); used.push(name); }
  assert.deepEqual(used.slice(0, 3), ['A B', 'A B (2)', 'A B (3)']);
  assert.deepEqual(used.slice(3), ['x'.repeat(31), 'x'.repeat(27) + ' (2)', 'x'.repeat(27) + ' (3)']);
});

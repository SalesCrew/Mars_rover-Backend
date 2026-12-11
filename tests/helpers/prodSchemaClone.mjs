import { readFile } from 'node:fs/promises';

// Builds the production public schema in a disposable PGlite database from a
// structure-only catalog snapshot (tables, columns, defaults, keys, checks).
// No production rows are involved; tests seed synthetic data only.
const SNAPSHOT = new URL('../fixtures/prod-schema-2026-12-11.json', import.meta.url);

const quote = name => {
  if (!/^[a-z_][a-z0-9_]*$/.test(name)) throw Error('Unexpected identifier in schema snapshot: ' + name);
  return '"' + name + '"';
};

// Defaults that depend on production-only functions are left out; the columns
// still exist with their real types.
const portableDefault = expression => {
  if (!expression) return null;
  if (expression === 'uuid_generate_v4()') return 'gen_random_uuid()';
  if (/normalized_quarter_article_name|\|\|/.test(expression)) return null;
  return expression;
};

export async function loadProdSchemaSnapshot() {
  return JSON.parse(await readFile(SNAPSHOT, 'utf8')).tables;
}

export async function createProdSchema(db, { skipTables = [] } = {}) {
  const tables = (await loadProdSchemaSnapshot()).filter(t => !skipTables.includes(t.table_name));
  const names = new Set(tables.map(t => t.table_name));
  for (const table of tables) {
    const columns = table.columns.map(column => {
      const fallback = portableDefault(column.default);
      return [quote(column.name), column.type, fallback ? 'DEFAULT ' + fallback : '', column.notnull ? 'NOT NULL' : '']
        .filter(Boolean).join(' ');
    });
    await db.exec(`CREATE TABLE ${quote(table.table_name)} (${columns.join(', ')});`);
  }
  const constraints = tables.flatMap(table => (table.constraints || []).map(c => ({ ...c, table: table.table_name })));
  const order = { p: 0, u: 1, c: 2, f: 3 };
  for (const c of constraints.sort((a, b) => order[a.type] - order[b.type])) {
    if (c.type === 'f') {
      const target = c.def.match(/REFERENCES (?:public\.)?"?([a-z_0-9]+)"?/)?.[1];
      if (!target || !names.has(target)) continue; // auth.users etc. live outside public
    }
    await db.exec(`ALTER TABLE ${quote(c.table)} ADD CONSTRAINT ${quote(c.name)} ${c.def};`);
  }
  return tables.map(t => t.table_name);
}

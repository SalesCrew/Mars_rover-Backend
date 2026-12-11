import express from 'express';

// Loopback-only PostgREST stand-in on a PGlite database. Requests from the real
// supabase-js client are translated to SQL, so filters, ordering, counts and
// writes run on actual PostgreSQL types. Embeds resolve through the foreign keys
// of the schema, like PostgREST: a relation without a key fails instead of
// silently succeeding. Synthetic data only; nothing here talks to a network.

const ident = name => {
  if (!/^[a-z_][a-z0-9_]*$/.test(name)) throw httpError(400, 'PGRST100', 'Invalid identifier ' + name);
  return '"' + name + '"';
};
function httpError(status, code, message) {
  return Object.assign(new Error(message), { status, code });
}

// Splits on commas that are not nested in parentheses or quotes.
export function splitTop(text) {
  const out = []; let depth = 0, quoted = false, start = 0;
  for (let i = 0; i < text.length; i++) {
    const ch = text[i];
    if (ch === '"') quoted = !quoted;
    else if (!quoted && ch === '(') depth++;
    else if (!quoted && ch === ')') depth--;
    else if (!quoted && depth === 0 && ch === ',') { out.push(text.slice(start, i).trim()); start = i + 1; }
  }
  out.push(text.slice(start).trim());
  return out.filter(Boolean);
}
const unquote = v => v.replace(/^"(.*)"$/s, '$1');

export const PG_TYPE_PARSERS = {
  1082: v => v, // date
  1083: v => v, // time
  1114: v => v.replace(' ', 'T'),
  1184: v => v.replace(' ', 'T').replace(/([+-]\d\d)$/, '$1:00'), // timestamptz like PostgREST
  1700: v => Number(v), // numeric is a JSON number in PostgREST
  20: v => Number(v),
};

export async function createPostgrestStandIn(db, { rowCap = 1000, writable = null, onWrite = () => {}, beforeRead = () => null, errors = [] } = {}) {
  await db.exec("SET TIME ZONE 'UTC'");
  const columnRows = (await db.query(`SELECT table_name, column_name, CASE WHEN data_type='ARRAY' THEN udt_name ELSE data_type END AS type, udt_name
    FROM information_schema.columns WHERE table_schema='public'`)).rows;
  const columns = new Map();
  for (const r of columnRows) {
    if (!columns.has(r.table_name)) columns.set(r.table_name, new Map());
    const sqlType = r.type.startsWith('_') ? r.type.slice(1) + '[]' : r.type === 'USER-DEFINED' ? r.udt_name : r.type;
    columns.get(r.table_name).set(r.column_name, sqlType);
  }
  const fkRows = (await db.query(`SELECT con.conname AS name, src.relname AS src, tgt.relname AS tgt,
      (SELECT array_agg(a.attname ORDER BY k.ord) FROM unnest(con.conkey) WITH ORDINALITY k(attnum,ord) JOIN pg_attribute a ON a.attrelid=con.conrelid AND a.attnum=k.attnum) AS src_cols,
      (SELECT array_agg(a.attname ORDER BY k.ord) FROM unnest(con.confkey) WITH ORDINALITY k(attnum,ord) JOIN pg_attribute a ON a.attrelid=con.confrelid AND a.attnum=k.attnum) AS tgt_cols
    FROM pg_constraint con JOIN pg_class src ON src.oid=con.conrelid JOIN pg_class tgt ON tgt.oid=con.confrelid
    JOIN pg_namespace n ON n.oid=src.relnamespace WHERE con.contype='f' AND n.nspname='public'`)).rows;

  const colType = (table, col) => {
    const type = columns.get(table)?.get(col);
    if (!type) throw httpError(400, '42703', `column ${table}.${col} does not exist`);
    return type;
  };

  // Relationship between a base table and an embedded target, as PostgREST resolves it.
  const relation = (base, target, hint) => {
    const candidates = [];
    for (const fk of fkRows) {
      if (fk.src === base && fk.tgt === target) candidates.push({ kind: 'one', local: fk.src_cols, remote: fk.tgt_cols, fk });
      if (fk.src === target && fk.tgt === base) candidates.push({ kind: 'many', local: fk.tgt_cols, remote: fk.src_cols, fk });
    }
    const chosen = hint
      ? candidates.filter(c => c.fk.name === hint || c.local.includes(hint) || c.remote.includes(hint))
      : candidates;
    if (chosen.length !== 1)
      throw httpError(400, chosen.length ? 'PGRST201' : 'PGRST200',
        `Could not find ${chosen.length ? 'a unique' : 'a'} relationship between '${base}' and '${target}'${hint ? ' using hint ' + hint : ''}`);
    return chosen[0];
  };

  const parseSelect = (table, text) => splitTop(text || '*').map(item => {
    const embed = item.match(/^(?:([a-z_0-9]+):)?([a-z_0-9]+)(?:!([a-z_0-9]+))?(?:!(inner|left))?\s*\((.*)\)$/s);
    if (embed) {
      let [, alias, target, hint, join, inner] = embed;
      if (hint === 'inner' || hint === 'left') { join = hint; hint = undefined; }
      return { embed: true, alias: alias || target, target, hint, inner: join === 'inner', rel: relation(table, target, hint), select: parseSelect(target, inner) };
    }
    if (item === '*') return { star: true };
    const plain = item.match(/^(?:([a-z_0-9]+):)?([a-z_0-9]+)(?:::([a-z_0-9]+))?$/);
    if (!plain) throw httpError(400, 'PGRST100', 'Unsupported select item ' + item);
    colType(table, plain[2]);
    return { alias: plain[1] || plain[2], column: plain[2], cast: plain[3] };
  });

  // filter value -> SQL condition (params appended)
  const condition = (table, alias, column, expr, params) => {
    let negate = false;
    if (expr.startsWith('not.')) { negate = true; expr = expr.slice(4); }
    const dot = expr.indexOf('.');
    const op = expr.slice(0, dot), raw = expr.slice(dot + 1);
    const type = colType(table, column);
    const col = `${alias}.${ident(column)}`;
    const bind = (value, cast = type) => { params.push(value); return `$${params.length}::${cast}`; };
    let sql;
    switch (op) {
      case 'eq': sql = `${col} = ${bind(unquote(raw))}`; break;
      case 'neq': sql = `${col} <> ${bind(unquote(raw))}`; break;
      case 'gt': sql = `${col} > ${bind(unquote(raw))}`; break;
      case 'gte': sql = `${col} >= ${bind(unquote(raw))}`; break;
      case 'lt': sql = `${col} < ${bind(unquote(raw))}`; break;
      case 'lte': sql = `${col} <= ${bind(unquote(raw))}`; break;
      case 'like': sql = `${col}::text LIKE ${bind(unquote(raw).replace(/\*/g, '%'), 'text')}`; break;
      case 'ilike': sql = `${col}::text ILIKE ${bind(unquote(raw).replace(/\*/g, '%'), 'text')}`; break;
      case 'in': {
        const values = splitTop(raw.replace(/^\((.*)\)$/s, '$1')).map(unquote);
        sql = values.length ? `${col} = ANY(${bind(values, type.endsWith('[]') ? type : type + '[]')})` : 'false';
        break;
      }
      case 'is': {
        const v = raw.toLowerCase();
        sql = v === 'null' ? `${col} IS NULL` : v === 'true' ? `${col} IS TRUE` : v === 'false' ? `${col} IS FALSE` : null;
        if (!sql) throw httpError(400, 'PGRST100', 'Unsupported is value ' + raw);
        break;
      }
      case 'cs': sql = `${col} @> ${bind('{' + raw.replace(/^\{|\}$/g, '') + '}', type)}`; break;
      case 'ov': sql = `${col} && ${bind('{' + raw.replace(/^\{|\}$/g, '') + '}', type)}`; break;
      default: throw httpError(400, 'PGRST100', 'Unsupported operator ' + op);
    }
    return negate ? `NOT (${sql})` : sql;
  };
  const logical = (table, alias, text, joiner, params) => splitTop(text).map(term => {
    const nested = term.match(/^(not\.)?(and|or)\((.*)\)$/s);
    if (nested) {
      const inner = logical(table, alias, nested[3], nested[2].toUpperCase(), params);
      return nested[1] ? `NOT (${inner})` : `(${inner})`;
    }
    const dot = term.indexOf('.');
    return condition(table, alias, term.slice(0, dot), term.slice(dot + 1), params);
  }).join(` ${joiner} `);

  const joinCondition = (rel, baseAlias, targetAlias) =>
    rel.local.map((l, i) => `${targetAlias}.${ident(rel.remote[i])} = ${baseAlias}.${ident(l)}`).join(' AND ');

  // WHERE for a table, including embedded-resource filters and !inner embeds.
  const whereClause = (table, alias, query, select, params, prefix = '') => {
    const parts = [];
    const embeds = select.filter(s => s.embed);
    for (const [key, raw] of Object.entries(query)) {
      if (['select', 'order', 'limit', 'offset', 'on_conflict', 'columns'].includes(key)) continue;
      for (const value of Array.isArray(raw) ? raw : [raw]) {
        if (key === 'or' || key === 'and') {
          if (prefix) continue;
          parts.push('(' + logical(table, alias, String(value).replace(/^\((.*)\)$/s, '$1'), key.toUpperCase(), params) + ')');
          continue;
        }
        if (key.endsWith('.or') || key.endsWith('.and') || key.includes('.order') || key.includes('.limit')) continue;
        if (prefix ? !key.startsWith(prefix) : key.includes('.')) continue;
        const column = prefix ? key.slice(prefix.length) : key;
        if (column.includes('.')) continue;
        parts.push(condition(table, alias, column, String(value), params));
      }
    }
    for (const e of embeds) {
      const childPrefix = prefix + e.alias + '.';
      const hasChildFilter = Object.keys(query).some(k => k.startsWith(childPrefix) && !k.slice(childPrefix.length).includes('.'));
      if (!e.inner && !hasChildFilter) continue;
      if (!e.inner) continue; // left embeds only filter the embedded rows
      const t = 'e' + params.length + '_' + e.target;
      const inner = whereClause(e.target, t, query, e.select, params, childPrefix);
      parts.push(`EXISTS (SELECT 1 FROM ${ident(e.target)} ${t} WHERE ${joinCondition(e.rel, alias, t)}${inner ? ' AND ' + inner : ''})`);
    }
    return parts.join(' AND ');
  };

  const orderClause = (table, alias, order) => {
    if (!order) return '';
    return ' ORDER BY ' + String(order).split(',').map(term => {
      const [column, ...mods] = term.split('.');
      colType(table, column);
      const dir = mods.includes('desc') ? 'DESC' : 'ASC';
      const nulls = mods.includes('nullsfirst') ? ' NULLS FIRST' : mods.includes('nullslast') ? ' NULLS LAST' : '';
      return `${alias}.${ident(column)} ${dir}${nulls}`;
    }).join(', ');
  };

  const project = async (table, rows, select, query, prefix = '') => {
    const out = rows.map(() => ({}));
    for (const item of select) {
      if (item.star) rows.forEach((row, i) => Object.assign(out[i], row));
      else if (!item.embed) rows.forEach((row, i) => { out[i][item.alias] = item.cast === 'text' && row[item.column] != null ? String(row[item.column]) : row[item.column]; });
    }
    for (const e of select.filter(s => s.embed)) {
      const keys = [...new Set(rows.map(r => e.rel.local.map(c => r[c]).join('|')).filter(k => !k.split('|').includes('') && !k.includes('null')))];
      const params = [];
      const childPrefix = prefix + e.alias + '.';
      const where = whereClause(e.target, 't', query, e.select, params, childPrefix);
      let related = [];
      if (rows.length) {
        const keyCol = e.rel.remote[0];
        params.push(rows.map(r => r[e.rel.local[0]]).filter(v => v != null));
        const keyCond = `t.${ident(keyCol)} = ANY($${params.length}::${colType(e.target, keyCol)}[])`;
        const ord = e.rel.kind === 'many' ? orderClause(e.target, 't', query[childPrefix + 'order'] ?? query[e.alias + '.order']) : '';
        related = (await db.query(`SELECT t.* FROM ${ident(e.target)} t WHERE ${keyCond}${where ? ' AND ' + where : ''}${ord}`, params)).rows;
      }
      const projected = await project(e.target, related, e.select, query, childPrefix);
      // the projected copy may drop the key columns; keep a parallel index
      rows.forEach((row, i) => {
        const matches = related.map((r, j) => [r, projected[j]]).filter(([r]) => e.rel.local.every((c, k) => String(r[e.rel.remote[k]]) === String(row[c])));
        out[i][e.alias] = e.rel.kind === 'one' ? (matches[0]?.[1] ?? null) : matches.map(m => m[1]);
      });
      void keys;
    }
    return out;
  };

  const sendError = (res, error) => {
    errors.push(error.message);
    const pg = error.code && /^[0-9A-Z]{5}$/.test(error.code) ? error.code : null;
    const status = error.status || ({ '23505': 409, '23503': 409, '42501': 403, '40001': 409, '22023': 400, 'P0001': 400, '23514': 400, '22P02': 400 }[pg] || 400);
    res.status(status).json({ code: error.code || 'PGRST000', message: error.message, details: error.detail || null, hint: error.hint || null });
  };

  const router = express.Router();
  router.use(express.json({ limit: '10mb' }));

  router.post('/rest/v1/rpc/:fn', async (req, res) => {
    try {
      const fn = req.params.fn;
      const meta = (await db.query(`SELECT p.proretset, p.proargnames, array(SELECT format_type(t, NULL) FROM unnest(p.proargtypes) t) AS types,
          format_type(p.prorettype, NULL) AS rettype FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='public' AND p.proname=$1`, [fn])).rows;
      if (meta.length !== 1) throw httpError(404, 'PGRST202', 'Could not find the function public.' + fn);
      const { proretset, proargnames, types, rettype } = meta[0];
      const args = Object.entries(req.body || {});
      const params = [];
      const named = args.map(([name, value]) => {
        const i = (proargnames || []).indexOf(name);
        if (i < 0) throw httpError(404, 'PGRST202', `Function ${fn} has no argument ${name}`);
        params.push(value !== null && typeof value === 'object' ? JSON.stringify(value) : value);
        return `${ident(name)} => $${params.length}::${types[i]}`;
      });
      onWrite({ method: 'RPC', table: fn, body: req.body });
      const call = `public.${ident(fn)}(${named.join(', ')})`;
      if (proretset || rettype === 'record') {
        res.json((await db.query(`SELECT * FROM ${call}`, params)).rows);
      } else {
        res.json((await db.query(`SELECT ${call} AS result`, params)).rows[0].result);
      }
    } catch (error) { sendError(res, error); }
  });

  router.all('/rest/v1/:table', async (req, res) => {
    const table = req.params.table;
    try {
      if (!columns.has(table)) throw httpError(404, '42P01', `relation "public.${table}" does not exist`);
      const prefer = String(req.headers.prefer || '');
      const single = String(req.headers.accept || '').includes('application/vnd.pgrst.object');
      const select = parseSelect(table, req.query.select);
      const method = req.method;
      if (method === 'GET' || method === 'HEAD') {
        const injected = beforeRead(table, req);
        if (injected) return res.status(injected.status).json(injected.body);
        const params = [];
        const where = whereClause(table, 'b', req.query, select, params);
        const limit = Math.min(Number(req.query.limit ?? rowCap), rowCap);
        const offset = Number(req.query.offset || 0);
        const base = `FROM ${ident(table)} b${where ? ' WHERE ' + where : ''}`;
        const rows = (await db.query(`SELECT b.* ${base}${orderClause(table, 'b', req.query.order)} LIMIT ${limit} OFFSET ${offset}`, params)).rows;
        let total = '*';
        if (/count=(exact|planned|estimated)/.test(prefer)) total = (await db.query(`SELECT count(*)::int AS n ${base}`, params)).rows[0].n;
        res.setHeader('Content-Range', rows.length ? `${offset}-${offset + rows.length - 1}/${total}` : `*/${total}`);
        if (method === 'HEAD') return res.status(200).end();
        const out = await project(table, rows, select, req.query);
        if (single) {
          if (out.length !== 1) return res.status(406).json({ code: 'PGRST116', message: 'JSON object requested, multiple (or no) rows returned', details: `The result contains ${out.length} rows` });
          return res.json(out[0]);
        }
        return res.json(out);
      }
      if (writable && !writable.has(table)) throw httpError(400, 'FIXTURE', 'Unexpected isolated business write: ' + method + ' ' + table);
      onWrite({ method, table, query: { ...req.query }, body: req.body });
      const params = [];
      let sql;
      if (method === 'POST') {
        const body = Array.isArray(req.body) ? req.body : [req.body];
        if (!body.length) return res.status(201).json([]);
        const keys = [...new Set(body.flatMap(Object.keys))];
        keys.forEach(k => colType(table, k));
        const values = body.map(row => '(' + keys.map(k => {
          if (!(k in row)) return 'DEFAULT';
          const v = row[k];
          params.push(v !== null && typeof v === 'object' && !Array.isArray(v) ? JSON.stringify(v) : v);
          return `$${params.length}::${colType(table, k)}`;
        }).join(', ') + ')');
        sql = `INSERT INTO ${ident(table)} (${keys.map(ident).join(', ')}) VALUES ${values.join(', ')}`;
        if (req.query.on_conflict) {
          const conflict = String(req.query.on_conflict).split(',').map(ident).join(', ');
          sql += prefer.includes('ignore-duplicates')
            ? ` ON CONFLICT (${conflict}) DO NOTHING`
            : ` ON CONFLICT (${conflict}) DO UPDATE SET ${keys.map(k => `${ident(k)} = excluded.${ident(k)}`).join(', ')}`;
        }
      } else if (method === 'PATCH') {
        const keys = Object.keys(req.body || {});
        if (!keys.length) throw httpError(400, 'PGRST100', 'Empty update');
        const sets = keys.map(k => {
          const v = req.body[k];
          params.push(v !== null && typeof v === 'object' && !Array.isArray(v) ? JSON.stringify(v) : v);
          return `${ident(k)} = $${params.length}::${colType(table, k)}`;
        });
        const where = whereClause(table, ident(table), req.query, [], params);
        if (!where) throw httpError(400, 'FIXTURE', 'Unscoped update on ' + table);
        sql = `UPDATE ${ident(table)} SET ${sets.join(', ')} WHERE ${where}`;
      } else if (method === 'DELETE') {
        const where = whereClause(table, ident(table), req.query, [], params);
        if (!where) throw httpError(400, 'FIXTURE', 'Unscoped delete on ' + table);
        sql = `DELETE FROM ${ident(table)} WHERE ${where}`;
      } else throw httpError(405, 'PGRST000', 'Unsupported method ' + method);
      const rows = (await db.query(sql + ' RETURNING *', params)).rows;
      if (!prefer.includes('return=representation')) return res.status(method === 'POST' ? 201 : 204).end();
      const out = await project(table, rows, select, req.query);
      if (single) return out.length === 1 ? res.status(method === 'POST' ? 201 : 200).json(out[0])
        : res.status(406).json({ code: 'PGRST116', message: 'JSON object requested, multiple (or no) rows returned' });
      return res.status(method === 'POST' ? 201 : 200).json(out);
    } catch (error) { sendError(res, error); }
  });
  return router;
}

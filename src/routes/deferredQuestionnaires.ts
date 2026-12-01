import express from 'express';
import { createHash } from 'node:crypto';
import { createFreshClient } from '../config/supabase';
import { AuthRequest, getAuthenticatedGlId, requireGL } from '../middleware/auth';

const router = express.Router();
const UUID = /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/i;
const answerKeys = ['id','question_id','module_id','answer_text','answer_numeric','answer_boolean','answer_json','answer_file_url'];
const canonicalAnswers = (rows: any[]) => rows.map(row => Object.fromEntries(answerKeys.map(k => [k, row[k] ?? null]))).sort((a, b) => String(a.id).localeCompare(String(b.id)));
const answerColumns = 'id,question_id,module_id,answer_text,answer_numeric,answer_boolean,answer_json,answer_file_url';
const token = (rows: any[]) => createHash('sha256').update(JSON.stringify(rows)).digest('hex');
const key = (moduleId: string, questionId: string) => `${moduleId}:${questionId}`;
const rawValue = (a: any, type: string) => !a ? null : type === 'yesno' ? a.answer_boolean
  : ['open_numeric', 'slider', 'likert'].includes(type) ? a.answer_numeric
  : ['multiple_choice', 'matrix'].includes(type) ? a.answer_json
  : type === 'photo_upload' ? a.answer_json || a.answer_file_url : a.answer_text;
const empty = (v: any) => v == null || (typeof v === 'string' && !v.trim()) || (Array.isArray(v) && !v.length) || (typeof v === 'object' && !Array.isArray(v) && !Object.keys(v).length);
function condition(rule: any, value: any, type: string) {
  if (empty(value)) return false;
  const expected = String(rule.trigger_answer ?? '').toLowerCase();
  const normalized = String(value).toLowerCase();
  const bool = (v: any) => { const raw = String(v ?? '').trim().toLowerCase(); return ['1','ja'].includes(raw) ? 'true' : ['0','nein'].includes(raw) ? 'false' : raw; };
  const equals = () => {
    if (type === 'matrix') {
      const [row, ...columns] = String(rule.trigger_answer || '').split(':');
      const column = columns.join(':').trim();
      return row?.trim() && column ? String(value[row.trim()] ?? '') === column : false;
    }
    if (type === 'yesno') return bool(value) === bool(rule.trigger_answer);
    if (['open_numeric','slider','likert'].includes(type)) return Number(value) === Number(rule.trigger_answer);
    return Array.isArray(value) ? value.map(String).includes(String(rule.trigger_answer)) : normalized === expected;
  };
  switch (rule.operator || 'equals') {
    case 'equals': return equals();
    case 'not_equals': {
      if (type === 'matrix' && !/^[^:]+:.+/.test(String(rule.trigger_answer || ''))) return false;
      return !equals();
    }
    case 'contains': return Array.isArray(value) ? value.includes(rule.trigger_answer) : normalized.includes(expected);
    case 'greater_than': return Number(value) > Number(rule.trigger_answer);
    case 'less_than': return Number(value) < Number(rule.trigger_answer);
    case 'between': return Number(value) >= Number(rule.trigger_answer) && Number(value) <= Number(rule.trigger_answer_max);
    default: throw new Error('Diese Sichtbarkeitsregel muss vor dem Abschluss geprüft werden.');
  }
}
function normalizeAnswer(input: any, question: any) {
  const type = question.type;
  const row: any = { question_id: question.id, module_id: input.module_id, question_type: type,
    answer_text: null, answer_numeric: null, answer_boolean: null, answer_json: null, answer_file_url: null };
  if (input.clear === true) return { ...row, clear: true };
  if (type === 'yesno') {
    if (typeof input.answer_boolean !== 'boolean') throw new Error('Bitte Ja oder Nein auswählen.');
    return { ...row, answer_kind: 'boolean', answer_boolean: input.answer_boolean };
  }
  if (['open_numeric', 'slider', 'likert'].includes(type)) {
    const n = Number(input.answer_numeric), bounds = question.numeric_constraints || question.slider_config || question.likert_scale || {};
    if (input.answer_numeric == null || !Number.isFinite(n) || (bounds.min != null && n < bounds.min) || (bounds.max != null && n > bounds.max)) throw new Error('Bitte einen gültigen Zahlenwert eingeben.');
    return { ...row, answer_kind: 'numeric', answer_numeric: n };
  }
  if (type === 'multiple_choice') {
    if (!Array.isArray(input.answer_json) || input.answer_json.some((v: any) => !(question.options || []).some((o: any) => o.id === v))) throw new Error('Ungültige Antwortauswahl.');
    return { ...row, answer_kind: 'json', answer_json: [...new Set(input.answer_json)] };
  }
  if (type === 'matrix') {
    const value = input.answer_json;
    if (!value || Array.isArray(value) || typeof value !== 'object' || Object.entries(value).some(([r, c]) => !(question.matrix_config?.rows || []).some((x: any) => x.id === r) || !(question.matrix_config?.columns || []).some((x: any) => x.id === c))) throw new Error('Ungültige Matrixantwort.');
    return { ...row, answer_kind: 'json', answer_json: value };
  }
  if (type === 'photo_upload') {
    const values = input.answer_json || (input.answer_file_url ? [input.answer_file_url] : []);
    if (!Array.isArray(values) || values.length > 30 || values.some((v: any) => typeof v !== 'string' || !v || /^(javascript|data|file):/i.test(v))) throw new Error('Ungültige Fotoantwort.');
    return { ...row, answer_kind: 'json', answer_json: values, answer_file_url: values[0] || null };
  }
  if (typeof input.answer_text !== 'string' || input.answer_text.length > 20000) throw new Error('Ungültige Textantwort.');
  if (type === 'single_choice' && !(question.options || []).some((o: any) => o.id === input.answer_text)) throw new Error('Ungültige Antwortauswahl.');
  return { ...row, answer_kind: 'text', answer_text: input.answer_text };
}
export function validateDeferredAnswers(snapshot: any, stored: any[], inputs: any[], complete: boolean) {
  if (!Array.isArray(inputs) || inputs.length > 1000) throw new Error('Ungültige Antworten.');
  const definitions = new Map<string, any>();
  for (const m of snapshot.modules || []) for (const q of m.questions || []) definitions.set(key(m.id, q.question.id), q.question);
  const seen = new Set<string>();
  const normalized = inputs.map(a => {
    const k = key(a.module_id, a.question_id), q = definitions.get(k);
    if (!q || seen.has(k)) throw new Error('Frage gehört nicht zu diesem Nachtrag oder wurde doppelt übermittelt.');
    seen.add(k); return normalizeAnswer(a, q);
  });
  const proposed = new Map(stored.map(a => [key(a.module_id, a.question_id), a]));
  for (const a of normalized) a.clear ? proposed.delete(key(a.module_id, a.question_id)) : proposed.set(key(a.module_id, a.question_id), a);
  if (complete) for (const m of snapshot.modules || []) for (const q of m.questions || []) {
    const rules = (m.rules || []).filter((r: any) => (r.target_local_ids || []).includes(q.local_id));
    const matches = (r: any) => {
      const trigger = m.questions.find((x: any) => x.local_id === r.trigger_local_id);
      return trigger ? condition(r, rawValue(proposed.get(key(m.id, trigger.id)), trigger.question.type), trigger.question.type) : false;
    };
    const visible = !rules.some((r: any) => r.action === 'hide' && matches(r)) && (!rules.some((r: any) => r.action === 'show') || rules.some((r: any) => r.action === 'show' && matches(r)));
    const value = rawValue(proposed.get(key(m.id, q.id)), q.question.type);
    if (visible && q.required && (empty(value) || (q.question.type === 'matrix' && (q.question.matrix_config?.rows || []).some((r: any) => !value?.[r.id])))) throw new Error(`Bitte die Pflichtfrage „${q.question.question_text}“ beantworten.`);
  }
  return normalized;
}
async function loadOwnedContext(client: any, responseId: string, glId: string) {
  const { data: ctx, error } = await client.from('fb_response_visit_context').select('*').eq('response_id', responseId).eq('gebietsleiter_id', glId).maybeSingle();
  if (error) throw error;
  if (!ctx) return null;
  const [response, visit, answers] = await Promise.all([
    client.from('fb_responses').select('*').eq('id', responseId).eq('gebietsleiter_id', glId).maybeSingle(),
    client.from('fb_zeiterfassung_submissions').select('id,market_id,gebietsleiter_id,created_at,besuchszeit_von,besuchszeit_bis').eq('id', ctx.visit_id).eq('gebietsleiter_id', glId).maybeSingle(),
    readRows(client, 'fb_response_answers', 'response_id', [responseId], answerColumns).then(data => ({ data, error: null }))
  ]);
  for (const r of [response, visit, answers]) if (r.error) throw r.error;
  if (!visit.data || !response.data || response.data.zeiterfassung_submission_id !== ctx.visit_id || response.data.market_id !== ctx.market_id || visit.data.market_id !== ctx.market_id) return null;
  return { ctx, response: response.data, visit: visit.data, answers: canonicalAnswers(answers.data || []) };
}
const sendError = (res: any, error: any) => {
  const status = error.code === '42501' ? 403 : error.code === '40001' ? 409 : error.code === '22023' || error instanceof TypeError ? 422 : 500;
  return res.status(status).json({ error: status === 500 ? 'Nachtrag konnte nicht geladen oder gespeichert werden.' : error.message });
};

router.post('/responses/defer', requireGL, async (req: AuthRequest, res) => {
  const { visit_id, fragebogen_id } = req.body || {};
  if (!UUID.test(visit_id || '') || !UUID.test(fragebogen_id || '')) return res.status(400).json({ error: 'Marktbesuch und Fragebogen fehlen.' });
  try {
    const { data, error } = await createFreshClient().rpc('defer_visit_questionnaire', { p_visit_id: visit_id, p_fragebogen_id: fragebogen_id, p_gl_id: getAuthenticatedGlId(req.user) });
    if (error) throw error;
    res.json({ response_id: data });
  } catch (error) { sendError(res, error); }
});

router.post('/responses/abort-visit', requireGL, async (req: AuthRequest, res) => {
  const { visit_id, market_id, response_ids } = req.body || {};
  if ((visit_id !== null && !UUID.test(visit_id || '')) || typeof market_id !== 'string' || !market_id || market_id.length > 200
    || !Array.isArray(response_ids) || response_ids.length > 50 || response_ids.some(id => !UUID.test(id))) return res.status(400).json({ error: 'Ungültiger Einsatz.' });
  try {
    const { data, error } = await createFreshClient().rpc('abort_questionnaire_visit', { p_visit_id: visit_id,
      p_gl_id: getAuthenticatedGlId(req.user), p_market_id: market_id, p_response_ids: response_ids });
    if (error) throw error;
    res.json(data);
  } catch (error) { sendError(res, error); }
});

async function readRows(client: any, table: string, column: string, ids: string[], fields: string, owner?: string) {
  const rows: any[] = [];
  for (let i = 0; i < ids.length; i += 100) {
    for (let offset = 0; ; offset += 500) {
      let query = client.from(table).select(fields).in(column, ids.slice(i, i + 100)).order('id').range(offset, offset + 499);
      if (owner) query = query.eq('gebietsleiter_id', owner);
      const { data, error } = await query;
      if (error) throw error;
      rows.push(...(data || []));
      if (!data || data.length < 500) break;
    }
  }
  return rows;
}
router.get('/responses/deferred', requireGL, async (req: AuthRequest, res) => {
  if (req.query.market_id !== undefined && (typeof req.query.market_id !== 'string' || req.query.market_id.length > 200)) return res.status(400).json({ error: 'Ungültiger Marktfilter.' });
  try {
    const client = createFreshClient(), glId = getAuthenticatedGlId(req.user)!;
    const contexts: any[] = [];
    for (let offset = 0; ; offset += 500) {
      let query = client.from('fb_response_visit_context').select('*').eq('gebietsleiter_id', glId);
      if (typeof req.query.market_id === 'string') query = query.eq('market_id', req.query.market_id);
      const { data, error } = await query.order('response_id').range(offset, offset + 499);
      if (error) throw error;
      contexts.push(...(data || []));
      if (!data || data.length < 500) break;
    }
    contexts.sort((a, b) => String(b.opened_at).localeCompare(String(a.opened_at)) || String(a.response_id).localeCompare(String(b.response_id)));
    const responseIds = contexts.map((ctx: any) => ctx.response_id);
    const [responses, visits, answers] = await Promise.all([
      readRows(client, 'fb_responses', 'id', responseIds, '*', glId),
      readRows(client, 'fb_zeiterfassung_submissions', 'id', [...new Set<string>(contexts.map((ctx: any) => ctx.visit_id))], 'id,market_id,gebietsleiter_id,created_at,besuchszeit_von,besuchszeit_bis', glId),
      readRows(client, 'fb_response_answers', 'response_id', responseIds, 'response_id,' + answerColumns)
    ]);
    const responseMap = new Map(responses.map(r => [r.id, r])), visitMap = new Map(visits.map(v => [v.id, v]));
    const rows = [];
    for (const ctx of contexts) {
      const response = responseMap.get(ctx.response_id), visit = visitMap.get(ctx.visit_id);
      if (!visit || !response || response.zeiterfassung_submission_id !== ctx.visit_id || response.market_id !== ctx.market_id || visit.market_id !== ctx.market_id) continue;
      const ownAnswers = canonicalAnswers(answers.filter(a => a.response_id === response.id));
      rows.push({ ...response, fragebogen: ctx.snapshot, market: ctx.snapshot.market, modules: ctx.snapshot.modules, answers: ownAnswers,
        deferred: { visitId: visit.id, visitDate: new Intl.DateTimeFormat('en-CA', { timeZone: 'Europe/Vienna', year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date(visit.created_at)), openedAt: ctx.opened_at, answerToken: token(ownAnswers), canResume: response.status === 'in_progress' } });
    }
    res.json(rows);
  } catch (error) { sendError(res, error); }
});

router.put('/responses/deferred/:id', requireGL, async (req: AuthRequest, res) => {
  if (!UUID.test(req.params.id)) return res.status(400).json({ error: 'Ungültiger Nachtrag.' });
  try {
    const client = createFreshClient(), glId = getAuthenticatedGlId(req.user)!;
    const context = await loadOwnedContext(client, req.params.id, glId);
    if (!context) return res.status(404).json({ error: 'Kein eigener Nachtrag mit nachgewiesenem Marktbesuch gefunden.' });
    if (typeof req.body.complete !== 'boolean' || req.body.answer_token !== token(context.answers)) return res.status(409).json({ error: 'Die Antworten wurden inzwischen geändert. Bitte neu laden.' });
    let answers;
    try { answers = validateDeferredAnswers(context.ctx.snapshot, context.answers, req.body.answers, req.body.complete); }
    catch (error: any) { return res.status(422).json({ error: error.message }); }
    const { data, error } = await client.rpc('save_deferred_questionnaire', { p_response_id: req.params.id, p_gl_id: glId, p_answers: answers, p_expected: context.answers, p_complete: req.body.complete });
    if (error) throw error;
    res.json({ ...data, answer_token: token(canonicalAnswers(data.answers || [])) });
  } catch (error) { sendError(res, error); }
});

// A deferred run must use the frozen questions, mandatory-answer checks and
// conflict token above, including when an older client calls the legacy API.
router.put(['/responses/:id', '/responses/:id/complete'], async (req: AuthRequest, res, next) => {
  if (req.user?.role !== 'gl' || !UUID.test(req.params.id)) return next();
  try {
    const { data, error } = await createFreshClient().from('fb_response_visit_context')
      .select('response_id').eq('response_id', req.params.id)
      .eq('gebietsleiter_id', getAuthenticatedGlId(req.user)!).maybeSingle();
    if (error) throw error;
    if (data) return res.status(409).json({ error: 'Dieser Fragebogen wurde für später gespeichert. Bitte unter Historie → Fragebogen fortsetzen.' });
    next();
  } catch (error) { sendError(res, error); }
});
export default router;

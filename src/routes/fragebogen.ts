import { hasAdminReadAccess, requireAdminRead, AuthRequest, getAuthenticatedGlId, requireAdmin, requireOwnedRowOrAdmin, requireSelfOrAdmin } from '../middleware/auth';
import express, { Router, Request, Response } from 'express';
import { dayRequiresKm, isVehicleUsage } from '../utils/dayVehicle';
import dayVehicleRouter from './dayVehicle';
import deferredQuestionnairesRouter from './deferredQuestionnaires';
import ExcelJS from 'exceljs';
import { createFreshClient } from '../config/supabase';
import { sendCodedError, sendInternalError } from '../utils/httpErrors';
import { applyArchiveScope, isVisibleInScope, resolveArchiveScope, sendArchiveScopeError } from '../utils/dataArchive';
import { normalizeMarketChain, matchesMarketChainFilter } from '../utils/marketChainNormalization';
import {
  distributionReportingQuarter,
  distributionViennaDateKey,
  isInDistributionExportDateRange,
  normalizeDistributionExportDateRange
} from '../utils/distributionExportDates';
import {
  scoreFragebogenDistributionAnswers,
  toFragebogenDistributionScore
} from '../utils/fragebogenDistribution';

const router: Router = express.Router();
router.use(dayVehicleRouter);
router.use(deferredQuestionnairesRouter);
const sanitizeLoggedPath = (value: string): string =>
  value
    .replace(/[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}/gi, ':uuid')
    .replace(/\/\d{6,}(?=\/|$)/g, '/:number');

// Request logging
router.use((req, res, next) => {
  console.log(`📋 Fragebogen Route: ${req.method} ${sanitizeLoggedPath(req.path)}`);
  next();
});

// Keep Fragebogen status transitions deterministic in Vienna local date.
const getViennaDateString = (): string => {
  const formatter = new Intl.DateTimeFormat('en-CA', {
    timeZone: 'Europe/Vienna',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit'
  });
  return formatter.format(new Date()); // YYYY-MM-DD
};

const refreshFragebogenStatuses = async (freshClient: ReturnType<typeof createFreshClient>, req: AuthRequest): Promise<void> => {
  // Viewing a page as a customer must never change business data.
  if (req.user?.role === 'customer') return;
  const viennaDate = getViennaDateString();

  const { error: inactiveError } = await freshClient
    .from('fb_fragebogen')
    .update({ status: 'inactive' })
    .eq('archived', false)
    .neq('status', 'inactive')
    .lt('end_date', viennaDate);
  if (inactiveError) throw inactiveError;

  const { error: activeError } = await freshClient
    .from('fb_fragebogen')
    .update({ status: 'active' })
    .eq('archived', false)
    .eq('status', 'scheduled')
    .lte('start_date', viennaDate)
    .gte('end_date', viennaDate);
  if (activeError) throw activeError;
};

const currentFragebogenStatus = (row: any): string => {
  const today = getViennaDateString();
  if (row.archived !== false) return row.status;
  if (row.end_date && row.end_date < today) return 'inactive';
  if (row.status === 'scheduled' && row.start_date <= today && row.end_date >= today) return 'active';
  return row.status;
};

const runDistributionPythonExporter = async (payload: unknown): Promise<Buffer> => {
  const baseUrl = String(process.env.PERFECTSTORE_EXPORT_BACKEND_URL || '').trim();
  if (!baseUrl) {
    throw new Error('PERFECTSTORE_EXPORT_BACKEND_URL ist nicht konfiguriert.');
  }

  const timeoutMs = Number(process.env.PERFECTSTORE_EXPORT_TIMEOUT_MS || 120_000);
  const controller = new AbortController();
  const timeoutHandle = setTimeout(() => controller.abort(), timeoutMs);
  const requestBody = JSON.stringify(payload);

  const postWithRedirectHandling = async (url: string, depth: number = 0): Promise<globalThis.Response> => {
    const response = await fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: requestBody,
      signal: controller.signal,
      redirect: 'manual'
    });

    if (
      [301, 302, 303, 307, 308].includes(response.status) &&
      depth < 3
    ) {
      const location = response.headers.get('location');
      if (location) {
        const nextUrl = new URL(location, url).toString();
        return postWithRedirectHandling(nextUrl, depth + 1);
      }
    }

    return response;
  };

  try {
    const response = await postWithRedirectHandling(`${baseUrl.replace(/\/+$/, '')}/distribution-export.xlsx`);

    if (!response.ok) {
      const errorBody = await response.text();
      throw new Error(errorBody || `Export-Service Fehler (${response.status})`);
    }

    const buffer = Buffer.from(await response.arrayBuffer());
    return buffer;
  } catch (error: any) {
    if (error?.name === 'AbortError') {
      throw new Error(`Export-Service Timeout (${timeoutMs}ms).`);
    }
    throw new Error(`Export-Service Aufruf fehlgeschlagen: ${error?.message || error}`);
  } finally {
    clearTimeout(timeoutHandle);
  }
};

type FragebogenPhotoFilters = {
  fragebogenId?: string;
  glId?: string;
  marketId?: string;
  startDate?: string;
  endDate?: string;
};

type FragebogenPhotoItem = {
  id: string;
  source: 'fotofragen';
  fragebogenId: string;
  fragebogenName: string;
  questionId: string;
  glId: string;
  glName: string;
  marketId: string;
  marketName: string;
  marketChain: string;
  marketAddressLine: string;
  marketPostalCode: string;
  marketCity: string;
  marketAddress: string;
  photoUrl: string;
  photoPath?: string;
  tags: string[];
  comment: string | null;
  createdAt: string;
};

const FRAGEBOGEN_RESPONSE_IMAGES_BUCKET = 'fragebogen-response-images';
const FRAGEBOGEN_RESPONSE_PHOTO_SIGNED_URL_SECONDS = 60 * 60;
const FRAGEBOGEN_IMAGE_MAX_BYTES = 8 * 1024 * 1024;
const FRAGEBOGEN_ALLOWED_IMAGE_MIME_TYPES = new Set(['image/jpeg', 'image/png', 'image/webp']);
const FOTOFRAGEN_RESPONSE_PAGE_SIZE = 1000;
const FOTOFRAGEN_RESPONSE_CHUNK_SIZE = 60;
const FOTOFRAGEN_LOOKUP_CHUNK_SIZE = 250;
const DISTRIBUTION_RESPONSE_PAGE_SIZE = 1000;
const DISTRIBUTION_ANSWER_PAGE_SIZE = 1000;
const DISTRIBUTION_LOOKUP_CHUNK_SIZE = 250;
const FRAGEBOGEN_STATUS_PAGE_SIZE = 1000;
const FRAGEBOGEN_STATUS_LOOKUP_CHUNK_SIZE = 250;
// PostgREST echoes the whole query in Content-Location and Node rejects response
// headers above 16 KB, so a GL's run IDs are read 100 at a time.
const GL_HISTORY_RESPONSE_CHUNK_SIZE = 100;
const FB_QUESTION_SELECT = 'id, type, question_text, instruction, is_template, options, likert_scale, matrix_config, numeric_constraints, slider_config, images, distributionsziel, qualitaetsziel, archived, is_deleted, deleted_at, created_by, created_at, updated_at';
const FB_MODULE_SELECT = 'id, name, description, archived, is_deleted, deleted_at, created_by, created_at, updated_at';
const FB_MODULE_RULE_SELECT = 'id, module_id, trigger_local_id, trigger_answer, operator, trigger_answer_max, action, target_local_ids, created_at, updated_at';
const FB_FRAGEBOGEN_SELECT = 'id, name, description, start_date, end_date, status, archived, is_deleted, deleted_at, created_by, created_at, updated_at';
const FB_RESPONSE_SELECT = 'id, fragebogen_id, gebietsleiter_id, market_id, zeiterfassung_submission_id, status, started_at, completed_at';
const FB_DAY_TRACKING_SELECT = 'id, gebietsleiter_id, tracking_date, day_start_time, day_end_time, skipped_first_fahrzeit, km_stand_start, km_stand_start_deferred, km_stand_end, vehicle_usage, vehicle_usage_version, vehicle_start_time, vehicle_usage_confirmed_at, vehicle_usage_confirmed_by, total_fahrzeit, total_besuchszeit, total_unterbrechung, total_arbeitszeit, markets_visited, status, created_at, updated_at';
const FB_ZEITERFASSUNG_SELECT = 'id, gebietsleiter_id, market_id, market_start_time, market_end_time, besuchszeit_von, besuchszeit_bis, besuchszeit_diff, fahrzeit_von, fahrzeit_bis, fahrzeit_diff, calculated_fahrzeit, visit_order, kommentar, created_at';
const FB_ZUSATZ_ZEITERFASSUNG_SELECT = 'id, gebietsleiter_id, market_id, entry_date, reason, reason_label, zeit_von, zeit_bis, zeit_diff, kommentar, schulung_ort, is_work_time_deduction, created_at, updated_at';
const WELLEN_SUBMISSION_FRAGEBOGEN_SELECT = 'id, welle_id, gebietsleiter_id, market_id, item_type, item_id, quantity, value_per_unit, photo_url, created_at, wellen:welle_id ( goal_type )';
const VORVERKAUF_ENTRY_FRAGEBOGEN_SELECT = 'id, gebietsleiter_id, market_id, reason, notes, status, created_at';

const getFragebogenUserOwnerId = (req: AuthRequest, requestedId?: string): string | undefined =>
  hasAdminReadAccess(req) ? requestedId : req.user?.id;
const FB_QUESTIONS_USAGE_SELECT = 'id, type, question_text, is_template, distributionsziel, qualitaetsziel, archived, created_at, module_usage_count, answer_count';
const FB_MODULES_OVERVIEW_SELECT = 'id, name, description, archived, created_at, updated_at, question_count, rules_count, fragebogen_usage_count';
const FB_FRAGEBOGEN_OVERVIEW_SELECT = 'id, name, description, start_date, end_date, status, archived, created_at, updated_at, module_count, market_count, response_count, completed_response_count';

function chunkIds<T>(items: T[], chunkSize: number): T[][] {
  if (chunkSize <= 0) return [items];
  const chunks: T[][] = [];
  for (let i = 0; i < items.length; i += chunkSize) {
    chunks.push(items.slice(i, i + chunkSize));
  }
  return chunks;
}

type FragebogenStatusMarketRow = {
  id: string;
  internal_id: string | null;
  name: string | null;
  chain: string | null;
  address: string | null;
  postal_code: string | null;
  city: string | null;
  gebietsleiter_id?: string | null;
  gebietsleiter_name?: string | null;
  is_active?: boolean | null;
};

type FragebogenStatusAssignmentRow = {
  fragebogen_id: string;
  market_id: string;
};

type FragebogenStatusResponseRow = {
  id: string;
  fragebogen_id: string;
  market_id: string;
  gebietsleiter_id: string;
  status: string;
  completed_at: string | null;
  user?: { id: string; first_name: string | null; last_name: string | null } | null;
};

async function fetchPagedMarketsForGl(
  freshClient: ReturnType<typeof createFreshClient>,
  glId: string
): Promise<FragebogenStatusMarketRow[]> {
  const rows: FragebogenStatusMarketRow[] = [];

  for (let offset = 0; ; offset += FRAGEBOGEN_STATUS_PAGE_SIZE) {
    const { data, error } = await freshClient
      .from('markets')
      .select('id, internal_id, name, chain, address, postal_code, city, gebietsleiter_id, gebietsleiter_name, is_active')
      .eq('gebietsleiter_id', glId)
      .or('is_active.is.null,is_active.eq.true')
      .order('chain', { ascending: true })
      .order('name', { ascending: true })
      .range(offset, offset + FRAGEBOGEN_STATUS_PAGE_SIZE - 1);

    if (error) throw error;

    const pageRows = (data || []) as FragebogenStatusMarketRow[];
    rows.push(...pageRows);
    if (pageRows.length < FRAGEBOGEN_STATUS_PAGE_SIZE) break;
  }

  return rows;
}

async function fetchPagedFragebogenMarketAssignments(
  freshClient: ReturnType<typeof createFreshClient>,
  filters: { fragebogenIds?: string[]; fragebogenId?: string; marketIds: string[] }
): Promise<FragebogenStatusAssignmentRow[]> {
  const marketIds = Array.from(new Set((filters.marketIds || []).filter(Boolean)));
  if (marketIds.length === 0) return [];

  const fragebogenIds = Array.from(new Set((filters.fragebogenIds || []).filter(Boolean)));
  if (!filters.fragebogenId && fragebogenIds.length === 0) return [];

  const rows: FragebogenStatusAssignmentRow[] = [];
  const marketChunks = chunkIds(marketIds, FRAGEBOGEN_STATUS_LOOKUP_CHUNK_SIZE);
  const fragebogenChunks = filters.fragebogenId
    ? [[filters.fragebogenId]]
    : chunkIds(fragebogenIds, FRAGEBOGEN_STATUS_LOOKUP_CHUNK_SIZE);

  for (const fragebogenChunk of fragebogenChunks) {
    for (const marketChunk of marketChunks) {
      for (let offset = 0; ; offset += FRAGEBOGEN_STATUS_PAGE_SIZE) {
        const { data, error } = await freshClient
          .from('fb_fragebogen_markets')
          .select('fragebogen_id, market_id')
          .in('fragebogen_id', fragebogenChunk)
          .in('market_id', marketChunk)
          .order('fragebogen_id', { ascending: true })
          .order('market_id', { ascending: true })
          .range(offset, offset + FRAGEBOGEN_STATUS_PAGE_SIZE - 1);

        if (error) throw error;

        const pageRows = (data || []) as FragebogenStatusAssignmentRow[];
        rows.push(...pageRows);
        if (pageRows.length < FRAGEBOGEN_STATUS_PAGE_SIZE) break;
      }
    }
  }

  return rows;
}

async function fetchPagedCompletedFragebogenResponses(
  freshClient: ReturnType<typeof createFreshClient>,
  filters: { fragebogenIds?: string[]; fragebogenId?: string; marketIds: string[]; glId?: string }
): Promise<FragebogenStatusResponseRow[]> {
  const marketIds = Array.from(new Set((filters.marketIds || []).filter(Boolean)));
  if (marketIds.length === 0) return [];

  const fragebogenIds = Array.from(new Set((filters.fragebogenIds || []).filter(Boolean)));
  if (!filters.fragebogenId && fragebogenIds.length === 0) return [];

  const rows: FragebogenStatusResponseRow[] = [];
  const marketChunks = chunkIds(marketIds, FRAGEBOGEN_STATUS_LOOKUP_CHUNK_SIZE);
  const fragebogenChunks = filters.fragebogenId
    ? [[filters.fragebogenId]]
    : chunkIds(fragebogenIds, FRAGEBOGEN_STATUS_LOOKUP_CHUNK_SIZE);
  const selectColumns = 'id, fragebogen_id, market_id, gebietsleiter_id, status, completed_at';

  for (const fragebogenChunk of fragebogenChunks) {
    for (const marketChunk of marketChunks) {
      for (let offset = 0; ; offset += FRAGEBOGEN_STATUS_PAGE_SIZE) {
        let query = freshClient
          .from('fb_responses')
          .select(selectColumns)
          .in('fragebogen_id', fragebogenChunk)
          .in('market_id', marketChunk)
          .eq('status', 'completed')
          .order('completed_at', { ascending: false })
          .range(offset, offset + FRAGEBOGEN_STATUS_PAGE_SIZE - 1);

        if (filters.glId) {
          query = query.eq('gebietsleiter_id', filters.glId);
        }

        const { data, error } = await query;
        if (error) throw error;

        const pageRows = (data || []) as FragebogenStatusResponseRow[];
        rows.push(...pageRows);
        if (pageRows.length < FRAGEBOGEN_STATUS_PAGE_SIZE) break;
      }
    }
  }

  return rows;
}

async function fetchDistributionQuestionIdsByFragebogen(
  freshClient: ReturnType<typeof createFreshClient>,
  fragebogenIds: string[]
): Promise<Map<string, Set<string>>> {
  const uniqueFragebogenIds = Array.from(new Set(fragebogenIds.filter(Boolean)));
  const result = new Map<string, Set<string>>();
  if (uniqueFragebogenIds.length === 0) return result;

  const fragebogenModules: any[] = [];
  for (const fragebogenChunk of chunkIds(uniqueFragebogenIds, FRAGEBOGEN_STATUS_LOOKUP_CHUNK_SIZE)) {
    for (let offset = 0; ; offset += FRAGEBOGEN_STATUS_PAGE_SIZE) {
      const { data, error } = await freshClient
        .from('fb_fragebogen_modules')
        .select('fragebogen_id, module_id, module:fb_modules!module_id (name)')
        .in('fragebogen_id', fragebogenChunk)
        .order('fragebogen_id', { ascending: true })
        .order('module_id', { ascending: true })
        .range(offset, offset + FRAGEBOGEN_STATUS_PAGE_SIZE - 1);

      if (error) throw error;
      const pageRows = data || [];
      fragebogenModules.push(...pageRows);
      if (pageRows.length < FRAGEBOGEN_STATUS_PAGE_SIZE) break;
    }
  }

  const fragebogenIdsByModuleId = new Map<string, Set<string>>();
  const moduleNameById = new Map<string, string>();
  for (const row of fragebogenModules) {
    const linkedFragebogenIds = fragebogenIdsByModuleId.get(row.module_id) || new Set<string>();
    linkedFragebogenIds.add(row.fragebogen_id);
    fragebogenIdsByModuleId.set(row.module_id, linkedFragebogenIds);

    const module = Array.isArray(row.module) ? row.module[0] : row.module;
    moduleNameById.set(row.module_id, String(module?.name || ''));
  }

  const moduleIds = Array.from(fragebogenIdsByModuleId.keys());
  for (const moduleChunk of chunkIds(moduleIds, FRAGEBOGEN_STATUS_LOOKUP_CHUNK_SIZE)) {
    for (let offset = 0; ; offset += FRAGEBOGEN_STATUS_PAGE_SIZE) {
      const { data, error } = await freshClient
        .from('fb_module_questions')
        .select(`
          module_id,
          question_id,
          order_index,
          question:fb_questions!question_id (type, distributionsziel)
        `)
        .in('module_id', moduleChunk)
        .order('module_id', { ascending: true })
        .order('order_index', { ascending: true })
        .range(offset, offset + FRAGEBOGEN_STATUS_PAGE_SIZE - 1);

      if (error) throw error;
      const pageRows = data || [];

      for (const row of pageRows) {
        const question = Array.isArray(row.question) ? row.question[0] : row.question;
        if (!question || question.type !== 'yesno') continue;

        const orderIndex = Number(row.order_index || 0);
        const isDistributionTarget = question.distributionsziel === true
          || (isPerfectStoreModuleName(moduleNameById.get(row.module_id)) && orderIndex >= 1 && orderIndex <= 10);
        if (!isDistributionTarget) continue;

        for (const fragebogenId of fragebogenIdsByModuleId.get(row.module_id) || []) {
          const questionIds = result.get(fragebogenId) || new Set<string>();
          questionIds.add(row.question_id);
          result.set(fragebogenId, questionIds);
        }
      }

      if (pageRows.length < FRAGEBOGEN_STATUS_PAGE_SIZE) break;
    }
  }

  return result;
}

async function fetchPagedFragebogenResponses(
  freshClient: ReturnType<typeof createFreshClient>,
  filters: FragebogenPhotoFilters
): Promise<Array<{ id: string; fragebogen_id: string; gebietsleiter_id: string; market_id: string }>> {
  const rows: Array<{ id: string; fragebogen_id: string; gebietsleiter_id: string; market_id: string }> = [];

  for (let offset = 0; ; offset += FOTOFRAGEN_RESPONSE_PAGE_SIZE) {
    let responsesQuery = freshClient
      .from('fb_responses')
      .select('id,fragebogen_id,gebietsleiter_id,market_id')
      .order('started_at', { ascending: false })
      .range(offset, offset + FOTOFRAGEN_RESPONSE_PAGE_SIZE - 1);

    if (filters.fragebogenId) responsesQuery = responsesQuery.eq('fragebogen_id', filters.fragebogenId);
    if (filters.glId) responsesQuery = responsesQuery.eq('gebietsleiter_id', filters.glId);
    if (filters.marketId) responsesQuery = responsesQuery.eq('market_id', filters.marketId);

    const { data, error } = await responsesQuery;
    if (error) throw error;

    const pageRows = (data || []) as Array<{ id: string; fragebogen_id: string; gebietsleiter_id: string; market_id: string }>;
    rows.push(...pageRows);
    if (pageRows.length < FOTOFRAGEN_RESPONSE_PAGE_SIZE) break;
  }

  return rows;
}

async function fetchRowsByIdChunks(
  freshClient: ReturnType<typeof createFreshClient>,
  table: string,
  selectCols: string,
  ids: string[]
): Promise<any[]> {
  const rows: any[] = [];
  const uniqueIds = Array.from(new Set(ids.filter(Boolean)));

  for (const idChunk of chunkIds(uniqueIds, FOTOFRAGEN_LOOKUP_CHUNK_SIZE)) {
    const { data, error } = await freshClient
      .from(table)
      .select(selectCols)
      .in('id', idChunk);
    if (error) throw error;
    rows.push(...(data || []));
  }

  return rows;
}

type DistributionResponseRow = {
  id: string;
  fragebogen_id: string;
  market_id: string;
  gebietsleiter_id: string;
  status: string;
  completed_at: string | null;
};

type DistributionAnswerRow = {
  response_id: string;
  question_id: string;
  answer_boolean: boolean | null;
  answered_at: string | null;
};

async function fetchPagedDistributionResponses(
  freshClient: ReturnType<typeof createFreshClient>,
  fragebogenIds: string[]
): Promise<DistributionResponseRow[]> {
  const rows: DistributionResponseRow[] = [];

  for (const fragebogenChunk of chunkIds(fragebogenIds, DISTRIBUTION_LOOKUP_CHUNK_SIZE)) {
    for (let offset = 0; ; offset += DISTRIBUTION_RESPONSE_PAGE_SIZE) {
      const { data, error } = await freshClient
        .from('fb_responses')
        .select('id,fragebogen_id,market_id,gebietsleiter_id,status,completed_at')
        .in('fragebogen_id', fragebogenChunk)
        .eq('status', 'completed')
        .order('completed_at', { ascending: false })
        .range(offset, offset + DISTRIBUTION_RESPONSE_PAGE_SIZE - 1);
      if (error) throw error;

      const pageRows = (data || []) as DistributionResponseRow[];
      rows.push(...pageRows);
      if (pageRows.length < DISTRIBUTION_RESPONSE_PAGE_SIZE) break;
    }
  }

  return rows;
}

async function fetchPagedDistributionAnswers(
  freshClient: ReturnType<typeof createFreshClient>,
  responseIds: string[],
  questionIds: string[]
): Promise<DistributionAnswerRow[]> {
  const rows: DistributionAnswerRow[] = [];

  for (const responseChunk of chunkIds(responseIds, DISTRIBUTION_LOOKUP_CHUNK_SIZE)) {
    for (const questionChunk of chunkIds(questionIds, DISTRIBUTION_LOOKUP_CHUNK_SIZE)) {
      for (let offset = 0; ; offset += DISTRIBUTION_ANSWER_PAGE_SIZE) {
        const { data, error } = await freshClient
          .from('fb_response_answers')
          .select('response_id,question_id,answer_boolean,answered_at')
          .in('response_id', responseChunk)
          .in('question_id', questionChunk)
          .range(offset, offset + DISTRIBUTION_ANSWER_PAGE_SIZE - 1);
        if (error) throw error;

        const pageRows = (data || []) as DistributionAnswerRow[];
        rows.push(...pageRows.filter((a) => a.answer_boolean !== null));
        if (pageRows.length < DISTRIBUTION_ANSWER_PAGE_SIZE) break;
      }
    }
  }

  return rows;
}

type DistributionTargetFilter = 'all' | 'distribution' | 'quality';
type DistributionQuestionTargetFlags = { distributionsziel: boolean; qualitaetsziel: boolean };
type DistributionQuestionAnalysis = DistributionQuestionTargetFlags & {
  key: string;
  label: string;
  sourceQuestionIds: string[];
};
type DistributionQuarterCompression = {
  enabled: boolean;
  year: number;
  quarter: 1 | 2 | 3 | 4;
};

function normalizeDistributionTargetFilter(value: unknown): DistributionTargetFilter {
  const raw = String(value || 'all').trim().toLowerCase();
  if (raw === 'distribution' || raw === 'quality') return raw;
  return 'all';
}

function normalizeDistributionQuestionLabel(value: unknown): string {
  return String(value || '')
    .normalize('NFKC')
    .toLocaleLowerCase('de-AT')
    .replace(/[^\p{L}\p{N}]+/gu, ' ')
    .trim();
}

function normalizeDistributionQuarterCompression(value: unknown): DistributionQuarterCompression {
  const raw = (value && typeof value === 'object') ? value as Record<string, unknown> : {};
  const enabled = raw.enabled === true;
  const year = Number(raw.year);
  const quarter = Number(raw.quarter);

  if (
    !enabled ||
    !Number.isInteger(year) ||
    year < 2000 ||
    year > 2100 ||
    ![1, 2, 3, 4].includes(quarter)
  ) {
    return {
      enabled: false,
      year: new Date().getFullYear(),
      quarter: 1
    };
  }

  return {
    enabled: true,
    year,
    quarter: quarter as 1 | 2 | 3 | 4
  };
}

function getDistributionQuarterMonthRange(quarter: 1 | 2 | 3 | 4): { startMonth: number; endMonth: number } {
  const startMonth = (quarter - 1) * 3;
  return { startMonth, endMonth: startMonth + 2 };
}

function getDistributionQuarterParts(date: Date): { quarterKey: string; quarterLabel: string } {
  const quarter = Math.floor(date.getMonth() / 3) + 1;
  const year = date.getFullYear();
  return {
    quarterKey: `${year}-Q${quarter}`,
    quarterLabel: `Q${quarter} ${year}`
  };
}

function formatDistributionDateKey(date: Date): string {
  return `${date.getFullYear()}-${String(date.getMonth() + 1).padStart(2, '0')}-${String(date.getDate()).padStart(2, '0')}`;
}

function formatDistributionDateLabel(date: Date): string {
  return `${String(date.getDate()).padStart(2, '0')}.${String(date.getMonth() + 1).padStart(2, '0')}.${date.getFullYear()}`;
}

function getStableDistributionOffset(seed: string, modulo: number): number {
  if (modulo <= 1) return 0;
  let hash = 2166136261;
  for (let index = 0; index < seed.length; index += 1) {
    hash ^= seed.charCodeAt(index);
    hash = Math.imul(hash, 16777619);
  }
  return Math.abs(hash >>> 0) % modulo;
}

function applyDistributionQuarterCompression(
  date: Date,
  responseId: string,
  compression: DistributionQuarterCompression
): Date {
  if (!compression.enabled) return date;

  const { startMonth, endMonth } = getDistributionQuarterMonthRange(compression.quarter);
  const dateYear = date.getFullYear();
  const dateMonth = date.getMonth();

  if (dateYear === compression.year && dateMonth >= startMonth && dateMonth <= endMonth) {
    return date;
  }

  const quarterStartUtc = Date.UTC(compression.year, startMonth, 1);
  const quarterEndExclusiveUtc = Date.UTC(compression.year, endMonth + 1, 1);
  const dayCount = Math.max(1, Math.round((quarterEndExclusiveUtc - quarterStartUtc) / 86400000));
  const dayOffset = getStableDistributionOffset(responseId, dayCount);

  return new Date(Date.UTC(
    compression.year,
    startMonth,
    1 + dayOffset,
    date.getUTCHours(),
    date.getUTCMinutes(),
    date.getUTCSeconds(),
    date.getUTCMilliseconds()
  ));
}

function isPerfectStoreModuleName(value: unknown): boolean {
  return String(value || '').toLowerCase().includes('perfect store');
}

function getIsoWeekParts(date: Date): { weekYear: number; week: number } {
  const target = new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate()));
  const day = target.getUTCDay() || 7;
  target.setUTCDate(target.getUTCDate() + 4 - day);
  const weekYear = target.getUTCFullYear();
  const yearStart = new Date(Date.UTC(weekYear, 0, 1));
  const week = Math.ceil((((target.getTime() - yearStart.getTime()) / 86400000) + 1) / 7);
  return { weekYear, week };
}

function sanitizePhotoNameSegment(value: string, maxLength: number = 80): string {
  return String(value || '')
    .trim()
    .replace(/[^a-zA-Z0-9äöüÄÖÜß\-_. ]/g, '_')
    .replace(/\s+/g, ' ')
    .slice(0, maxLength);
}

function inferPhotoExtension(photoUrl: string, contentType?: string | null): string {
  try {
    const pathname = new URL(photoUrl).pathname;
    const ext = pathname.split('.').pop()?.toLowerCase()?.replace(/[^a-z0-9]/g, '');
    if (ext) return ext;
  } catch {
    // ignore malformed URLs and fallback to content-type
  }

  const ct = String(contentType || '').toLowerCase();
  if (ct.includes('png')) return 'png';
  if (ct.includes('webp')) return 'webp';
  if (ct.includes('gif')) return 'gif';
  if (ct.includes('bmp')) return 'bmp';
  if (ct.includes('heic')) return 'heic';
  if (ct.includes('heif')) return 'heif';
  return 'jpg';
}

function extractStoragePathFromValue(value: string, bucketName: string): string | null {
  const trimmed = String(value || '').trim();
  if (!trimmed) return null;

  const marker = `/${bucketName}/`;
  const markerIndex = trimmed.indexOf(marker);
  if (markerIndex >= 0) {
    return decodeURIComponent(trimmed.slice(markerIndex + marker.length).split('?')[0]);
  }

  if (/^https?:\/\//i.test(trimmed)) {
    return null;
  }

  return trimmed.replace(/^\/+/, '');
}

async function createSignedFragebogenPhotoUrl(
  freshClient: ReturnType<typeof createFreshClient>,
  value: string
): Promise<{ url: string; path?: string }> {
  const photoPath = extractStoragePathFromValue(value, FRAGEBOGEN_RESPONSE_IMAGES_BUCKET);
  if (!photoPath) {
    return { url: value };
  }

  const { data, error } = await freshClient.storage
    .from(FRAGEBOGEN_RESPONSE_IMAGES_BUCKET)
    .createSignedUrl(photoPath, FRAGEBOGEN_RESPONSE_PHOTO_SIGNED_URL_SECONDS);

  if (error || !data?.signedUrl) {
    console.warn('Could not sign Fragebogen response photo URL');
    return { url: value, path: photoPath };
  }

  return { url: data.signedUrl, path: photoPath };
}

function extractFragebogenPhotoResponseId(photoPath: string): string | null {
  const parts = String(photoPath || '').split('/').filter(Boolean);
  const responseIndex = parts.findIndex((part) => part === 'response');
  if (responseIndex < 0 || responseIndex + 1 >= parts.length) {
    return null;
  }
  return parts[responseIndex + 1] || null;
}

function extractPhotoUrlsFromAnswer(answer: any): string[] {
  const urlsFromJson = Array.isArray(answer?.answer_json)
    ? answer.answer_json
        .filter((entry: unknown) => typeof entry === 'string')
        .map((entry: string) => entry.trim())
        .filter(Boolean)
    : [];

  if (urlsFromJson.length > 0) return urlsFromJson;

  if (typeof answer?.answer_file_url === 'string' && answer.answer_file_url.trim().length > 0) {
    return [answer.answer_file_url.trim()];
  }

  return [];
}

function buildFragebogenPhotoFileName(photo: FragebogenPhotoItem, sequence: number, extension: string): string {
  const safeExt = sanitizePhotoNameSegment(extension || 'jpg') || 'jpg';
  const baseName = buildFragebogenPhotoBaseName(photo);
  const sequencePart = sequence > 1 ? `_${sequence}` : '';
  return `${baseName}${sequencePart}.${safeExt}`;
}

function buildFragebogenPhotoBaseName(photo: FragebogenPhotoItem): string {
  const glPart = getPhotoGlNameSegment(photo.glName);
  const marketPart = sanitizePhotoNameSegment(photo.marketName || photo.marketAddressLine || 'Unbekannt', 45);
  const postalCodePart = sanitizePhotoNameSegment(photo.marketPostalCode || '', 12);
  const streetPart = sanitizePhotoNameSegment(photo.marketAddressLine || photo.marketAddress || '', 45);

  return [glPart, marketPart, postalCodePart, streetPart]
    .filter(Boolean)
    .join('_') || 'Foto';
}

function getPhotoGlNameSegment(glName: string): string {
  const parts = String(glName || '').trim().split(/\s+/).filter(Boolean);
  const lastName = parts.length > 1 ? parts[parts.length - 1] : parts[0];
  return sanitizePhotoNameSegment(lastName || 'Unbekannt', 32);
}

async function fetchFragebogenPhotoItems(
  freshClient: ReturnType<typeof createFreshClient>,
  filters: FragebogenPhotoFilters
): Promise<FragebogenPhotoItem[]> {
  const responses = await fetchPagedFragebogenResponses(freshClient, filters);
  if (!responses || responses.length === 0) return [];

  const responseMap = new Map((responses || []).map((r: any) => [r.id, r]));
  const responseIds = Array.from(responseMap.keys());

  const answers: any[] = [];
  for (const responseChunk of chunkIds(responseIds, FOTOFRAGEN_RESPONSE_CHUNK_SIZE)) {
    let answersQuery = freshClient
      .from('fb_response_answers')
      .select('id,response_id,question_id,answer_file_url,answer_json,answered_at')
      .eq('question_type', 'photo_upload')
      .in('response_id', responseChunk);

    if (filters.startDate) answersQuery = answersQuery.gte('answered_at', `${filters.startDate}T00:00:00`);
    if (filters.endDate) answersQuery = answersQuery.lte('answered_at', `${filters.endDate}T23:59:59`);

    const { data: chunkAnswers, error: answersError } = await answersQuery.order('answered_at', { ascending: false });
    if (answersError) throw answersError;

    answers.push(...((chunkAnswers || []).filter((a: any) => extractPhotoUrlsFromAnswer(a).length > 0)));
  }

  if (answers.length === 0) return [];

  const fragebogenIds = Array.from(new Set(responses.map((r: any) => r.fragebogen_id).filter(Boolean)));
  const glIds = Array.from(new Set(responses.map((r: any) => r.gebietsleiter_id).filter(Boolean)));
  const marketIds = Array.from(new Set(responses.map((r: any) => r.market_id).filter(Boolean)));

  const [frageboegen, users, markets] = await Promise.all([
    fragebogenIds.length > 0
      ? fetchRowsByIdChunks(freshClient, 'fb_fragebogen', 'id,name', fragebogenIds)
      : Promise.resolve([] as any[]),
    glIds.length > 0
      ? fetchRowsByIdChunks(freshClient, 'users', 'id,first_name,last_name', glIds)
      : Promise.resolve([] as any[]),
    marketIds.length > 0
      ? fetchRowsByIdChunks(freshClient, 'markets', 'id,name,chain,address,postal_code,city', marketIds)
      : Promise.resolve([] as any[])
  ]);

  const fragebogenMap = new Map((frageboegen || []).map((f: any) => [f.id, f]));
  const userMap = new Map((users || []).map((u: any) => [u.id, `${u.first_name || ''} ${u.last_name || ''}`.trim()]));
  const marketMap = new Map((markets || []).map((m: any) => [m.id, m]));

  const rows: FragebogenPhotoItem[] = answers
    .flatMap((answer: any) => {
      const response = responseMap.get(answer.response_id);
      if (!response) return [];

      const photoUrls = extractPhotoUrlsFromAnswer(answer);
      if (photoUrls.length === 0) return [];

      const market = marketMap.get(response.market_id) || {};
      const glName = userMap.get(response.gebietsleiter_id) || 'Unbekannt';
      const fragebogenName = fragebogenMap.get(response.fragebogen_id)?.name || '';
      const marketAddressLine = String((market as any).address || '');
      const marketPostalCode = String((market as any).postal_code || '');
      const marketCity = String((market as any).city || '');
      const marketAddress = [marketAddressLine, [marketPostalCode, marketCity].filter(Boolean).join(' ')].filter(Boolean).join(', ');

      return photoUrls.map((photoUrl: string, index: number) => ({
        id: `${answer.id}:${index}`,
        source: 'fotofragen',
        fragebogenId: response.fragebogen_id,
        fragebogenName,
        questionId: answer.question_id,
        glId: response.gebietsleiter_id,
        glName,
        marketId: response.market_id,
        marketName: String((market as any).name || ''),
        marketChain: String((market as any).chain || ''),
        marketAddressLine,
        marketPostalCode,
        marketCity,
        marketAddress,
        photoUrl,
        photoPath: extractStoragePathFromValue(photoUrl, FRAGEBOGEN_RESPONSE_IMAGES_BUCKET) || undefined,
        tags: [],
        comment: null,
        createdAt: answer.answered_at || ''
      } as FragebogenPhotoItem));
    })
    .filter((row) => typeof row.photoUrl === 'string' && row.photoUrl.trim().length > 0) as FragebogenPhotoItem[];

  rows.sort((a, b) => {
    const tA = new Date(a.createdAt).getTime();
    const tB = new Date(b.createdAt).getTime();
    return tB - tA;
  });

  return Promise.all(rows.map(async (row) => {
    const signed = await createSignedFragebogenPhotoUrl(freshClient, row.photoUrl);
    return {
      ...row,
      photoUrl: signed.url,
      photoPath: signed.path || row.photoPath
    };
  }));
}

async function createZipArchiver() {
  // Keep ESM dynamic import at runtime even though backend compiles to CommonJS.
  const archiverModule = await (new Function('specifier', 'return import(specifier)') as (specifier: string) => Promise<any>)('archiver');
  const ZipArchive = (archiverModule as any).ZipArchive;
  return new ZipArchive({ zlib: { level: 9 } });
}

// ============================================================================
// QUESTIONS API - /api/fragebogen/questions
// ============================================================================

/**
 * POST /api/fragebogen/questions/upload-image
 * Upload an image for a question to Supabase storage
 */
router.post('/questions/upload-image', requireAdmin, async (req: Request, res: Response) => {
  try {
    const { image, filename } = req.body;
    if (!image) return res.status(400).json({ error: 'No image provided' });

    let base64Data = image;
    let contentType = 'image/jpeg';
    if (image.startsWith('data:')) {
      const matches = image.match(/^data:([^;]+);base64,(.+)$/);
      if (matches) { contentType = matches[1]; base64Data = matches[2]; }
    }
    contentType = String(contentType || '').toLowerCase().trim();
    if (!FRAGEBOGEN_ALLOWED_IMAGE_MIME_TYPES.has(contentType)) {
      return res.status(400).json({ error: 'Unsupported image type' });
    }

    const buffer = Buffer.from(base64Data, 'base64');
    if (!buffer.length || buffer.length > FRAGEBOGEN_IMAGE_MAX_BYTES) {
      return res.status(400).json({ error: 'Image is empty or too large' });
    }
    const ext = contentType.split('/')[1] || 'jpg';
    const finalFilename = filename || `${Date.now()}-${Math.random().toString(36).substring(2, 8)}.${ext}`;
    const filePath = `questions/${finalFilename}`;

    const storageClient = createFreshClient();
    const { data, error } = await storageClient.storage
      .from('question-images')
      .upload(filePath, buffer, { contentType, upsert: true });

    if (error) { console.error('Question image upload error'); return sendInternalError(res); }

    const { data: urlData } = storageClient.storage.from('question-images').getPublicUrl(data.path);
    console.log('Question image uploaded');
    res.json({ success: true, url: urlData.publicUrl });
  } catch (error: any) {
    console.error('Error uploading question image');
    sendInternalError(res);
  }
});

/**
 * POST /api/fragebogen/responses/upload-photo
 * Upload a GL response photo for a photo_upload question
 */
router.post('/responses/upload-photo', async (req: AuthRequest, res: Response) => {
  try {
    const {
      image,
      fragebogen_id,
      market_id,
      gebietsleiter_id,
      response_id,
      question_id,
      filename
    } = req.body || {};
    const effectiveGlId = getFragebogenUserOwnerId(req, gebietsleiter_id);

    if (!image || typeof image !== 'string') {
      return res.status(400).json({ error: 'image (base64) is required' });
    }
    if (!fragebogen_id || !market_id || !effectiveGlId || !response_id || !question_id) {
      return res.status(400).json({
        error: 'fragebogen_id, market_id, gebietsleiter_id, response_id, and question_id are required'
      });
    }

    const freshClient = createFreshClient();

    // Ensure response exists and belongs to the given identifiers.
    const { data: responseRow, error: responseError } = await freshClient
      .from('fb_responses')
      .select('id, fragebogen_id, gebietsleiter_id, market_id')
      .eq('id', response_id)
      .maybeSingle();
    if (responseError) throw responseError;
    if (!responseRow) {
      return res.status(404).json({ error: 'Response not found' });
    }
    if (
      responseRow.fragebogen_id !== fragebogen_id ||
      responseRow.gebietsleiter_id !== effectiveGlId ||
      responseRow.market_id !== market_id
    ) {
      return res.status(400).json({ error: 'response_id does not match provided fragebogen/market/gebietsleiter context' });
    }

    // Ensure question exists and is photo_upload
    const { data: questionRow, error: questionError } = await freshClient
      .from('fb_questions')
      .select('id, type')
      .eq('id', question_id)
      .maybeSingle();
    if (questionError) throw questionError;
    if (!questionRow) {
      return res.status(404).json({ error: 'Question not found' });
    }
    if (questionRow.type !== 'photo_upload') {
      return res.status(400).json({ error: 'question_id is not a photo_upload question' });
    }

    let base64Data = image;
    let contentType = 'image/jpeg';
    if (image.startsWith('data:')) {
      const matches = image.match(/^data:([^;]+);base64,(.+)$/);
      if (!matches || !matches[2]) {
        return res.status(400).json({ error: 'Invalid data URL image format' });
      }
      contentType = matches[1] || contentType;
      base64Data = matches[2];
    }
    contentType = String(contentType || '').toLowerCase().trim();

    if (!FRAGEBOGEN_ALLOWED_IMAGE_MIME_TYPES.has(contentType)) {
      return res.status(400).json({ error: 'Only image uploads are allowed' });
    }

    const sanitizeSegment = (value: string) => String(value).replace(/[^a-zA-Z0-9_-]/g, '_');
    const extFromMime = contentType.split('/')[1]?.toLowerCase() || 'jpg';
    const extCandidate = String(filename || '')
      .split('.')
      .pop()
      ?.toLowerCase()
      ?.replace(/[^a-z0-9]/g, '');
    const ext = extCandidate || extFromMime || 'jpg';

    const now = Date.now();
    const rand = Math.random().toString(36).slice(2, 8);
    const safeFragebogenId = sanitizeSegment(fragebogen_id);
    const safeMarketId = sanitizeSegment(market_id);
    const safeGebietsleiterId = sanitizeSegment(effectiveGlId);
    const safeResponseId = sanitizeSegment(response_id);
    const safeQuestionId = sanitizeSegment(question_id);

    const filePath =
      `fragebogen/${safeFragebogenId}/market/${safeMarketId}/gl/${safeGebietsleiterId}` +
      `/response/${safeResponseId}/question/${safeQuestionId}/${now}_${rand}.${ext}`;

    const buffer = Buffer.from(base64Data, 'base64');
    if (!buffer || buffer.length === 0 || buffer.length > FRAGEBOGEN_IMAGE_MAX_BYTES) {
      return res.status(400).json({ error: 'Invalid image payload' });
    }

    const { error: uploadError } = await freshClient.storage
      .from(FRAGEBOGEN_RESPONSE_IMAGES_BUCKET)
      .upload(filePath, buffer, {
        contentType,
        cacheControl: '3600',
        upsert: false
      });
    if (uploadError) {
      console.error('Error uploading response photo');
      return sendInternalError(res);
    }

    const signedPhoto = await createSignedFragebogenPhotoUrl(freshClient, filePath);

    res.status(201).json({
      url: filePath,
      path: filePath,
      preview_url: signedPhoto.url,
      content_type: contentType,
      size: buffer.length
    });
  } catch (error: any) {
    console.error('Error in response photo upload');
    sendInternalError(res);
  }
});

/**
 * POST /api/fragebogen/responses/photo-url
 * Resolve a stored response photo path to a short-lived signed URL.
 */
router.post('/responses/photo-url', async (req: AuthRequest, res: Response) => {
  try {
    const { value } = req.body || {};
    if (!value || typeof value !== 'string') {
      return res.status(400).json({ error: 'value is required' });
    }

    const photoPath = extractStoragePathFromValue(value, FRAGEBOGEN_RESPONSE_IMAGES_BUCKET);
    if (!photoPath) {
      return res.json({ url: value });
    }

    const responseId = extractFragebogenPhotoResponseId(photoPath);
    if (!responseId) {
      return res.status(400).json({ error: 'Invalid photo path' });
    }

    const freshClient = createFreshClient();
    if (!hasAdminReadAccess(req)) {
      const { data: responseRow, error: responseError } = await freshClient
        .from('fb_responses')
        .select('id, gebietsleiter_id')
        .eq('id', responseId)
        .maybeSingle();

      if (responseError) throw responseError;
      if (!responseRow) {
        return res.status(404).json({ error: 'Response not found' });
      }
      if (String(responseRow.gebietsleiter_id || '') !== req.user?.id) {
        return res.status(403).json({ error: 'Access denied' });
      }
    }

    const signed = await createSignedFragebogenPhotoUrl(freshClient, photoPath);
    res.json({ url: signed.url, path: signed.path || photoPath });
  } catch (error: any) {
    console.error('Error signing response photo URL');
    sendInternalError(res);
  }
});

/**
 * GET /api/fragebogen/photos
 * Admin listing endpoint for Fotoantworten aus Fotofragen.
 */
router.get('/photos', requireAdminRead, async (req: Request, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const {
      fragebogen_id,
      gl_id,
      market_id,
      start_date,
      end_date,
      limit: limitParam,
      offset: offsetParam
    } = req.query;

    const limit = Math.max(1, Math.min(1000, Number(limitParam) || 200));
    const offset = Math.max(0, Number(offsetParam) || 0);

    const allPhotos = await fetchFragebogenPhotoItems(freshClient, {
      fragebogenId: typeof fragebogen_id === 'string' ? fragebogen_id : undefined,
      glId: typeof gl_id === 'string' ? gl_id : undefined,
      marketId: typeof market_id === 'string' ? market_id : undefined,
      startDate: typeof start_date === 'string' ? start_date : undefined,
      endDate: typeof end_date === 'string' ? end_date : undefined
    });

    const photos = allPhotos.slice(offset, offset + limit);
    res.json({ photos, total: allPhotos.length });
  } catch (error: any) {
    console.error('Error fetching Fotofragen photos');
    sendInternalError(res);
  }
});

/**
 * GET /api/fragebogen/photos/export.zip
 * Admin ZIP export endpoint for Fotoantworten.
 */
router.get('/photos/export.zip', requireAdminRead, async (req: Request, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { fragebogen_id, gl_id, market_id, start_date, end_date, zip_name } = req.query;

    const photos = await fetchFragebogenPhotoItems(freshClient, {
      fragebogenId: typeof fragebogen_id === 'string' ? fragebogen_id : undefined,
      glId: typeof gl_id === 'string' ? gl_id : undefined,
      marketId: typeof market_id === 'string' ? market_id : undefined,
      startDate: typeof start_date === 'string' ? start_date : undefined,
      endDate: typeof end_date === 'string' ? end_date : undefined
    });

    if (photos.length === 0) {
      return res.status(404).json({ error: 'Keine Fotofragen-Fotos für die aktuellen Filter gefunden.' });
    }

    const defaultName = `fotofragen_photos_${new Date().toISOString().slice(0, 10)}`;
    const requestedBaseName = typeof zip_name === 'string' ? zip_name : defaultName;
    const safeZipBaseName = sanitizePhotoNameSegment(requestedBaseName) || defaultName;

    res.setHeader('Content-Type', 'application/zip');
    res.setHeader('Content-Disposition', `attachment; filename="${safeZipBaseName}.zip"`);

    const archive = await createZipArchiver();
    archive.on('warning', (warning: unknown) => {
      console.warn('Fotofragen ZIP warning');
    });
    archive.on('error', (archiveError: unknown) => {
      console.error('Fotofragen ZIP error');
      if (!res.headersSent) {
        res.status(500).json({ error: 'ZIP konnte nicht erstellt werden.' });
      } else {
        res.end();
      }
    });

    archive.pipe(res);

    const duplicateCounts: Record<string, number> = {};
    let appendedFiles = 0;

    for (const photo of photos) {
      try {
        const imageResponse = await fetch(photo.photoUrl);
        if (!imageResponse.ok) {
          console.warn(`Skipping Fotofragen photo ${photo.id}: fetch failed (${imageResponse.status})`);
          continue;
        }
        const contentType = imageResponse.headers.get('content-type');
        const extension = inferPhotoExtension(photo.photoUrl, contentType);
        const fileBuffer = Buffer.from(await imageResponse.arrayBuffer());
        if (fileBuffer.length === 0) continue;

        const baseKey = buildFragebogenPhotoBaseName(photo);
        const sequence = (duplicateCounts[baseKey] || 0) + 1;
        duplicateCounts[baseKey] = sequence;

        const fileName = buildFragebogenPhotoFileName(photo, sequence, extension);
        archive.append(fileBuffer, { name: `Fotofragen/${fileName}` });
        appendedFiles += 1;
      } catch (photoError: any) {
        console.warn('Skipping Fotofragen photo during export');
      }
    }

    if (appendedFiles === 0) {
      archive.append('Keine Fotos konnten aus den hinterlegten URLs geladen werden.', {
        name: 'README.txt'
      });
    }

    await archive.finalize();
  } catch (error: any) {
    console.error('Error exporting Fotofragen photos ZIP');
    if (!res.headersSent) {
      sendInternalError(res);
    }
  }
});

/**
 * GET /api/fragebogen/questions
 * List all questions with optional filtering
 */
router.get('/questions', async (req: Request, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { type, is_template, archived, search } = req.query;
    
    let query = freshClient
      .from('fb_questions')
      .select(FB_QUESTION_SELECT)
      .order('created_at', { ascending: false });
    
    // Apply filters
    if (type) {
      query = query.eq('type', type);
    }
    
    if (is_template !== undefined) {
      query = query.eq('is_template', is_template === 'true');
    }
    
    if (archived !== undefined) {
      query = query.eq('archived', archived === 'true');
    } else {
      // Default: don't show archived
      query = query.eq('archived', false);
    }
    
    if (search) {
      query = query.ilike('question_text', `%${search}%`);
    }
    
    const { data, error } = await query;
    
    if (error) throw error;
    
    res.json(data);
  } catch (error: any) {
    console.error('Error fetching questions:');
    sendInternalError(res);
  }
});

/**
 * GET /api/fragebogen/questions/:id
 * Get a single question by ID
 */
router.get('/questions/:id', async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    
    const { data, error } = await freshClient
      .from('fb_questions')
      .select(FB_QUESTION_SELECT)
      .eq('id', id)
      .single();
    
    if (error) throw error;
    
    if (!data) {
      return res.status(404).json({ error: 'Question not found' });
    }
    
    res.json(data);
  } catch (error: any) {
    console.error('Error fetching question:');
    sendInternalError(res);
  }
});

/**
 * POST /api/fragebogen/questions
 * Create a new question. Ensures options and matrix entries have stable IDs.
 */
router.post('/questions', requireAdmin, async (req: Request, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const {
      type,
      question_text,
      instruction,
      is_template,
      options,
      likert_scale,
      matrix_config,
      numeric_constraints,
      slider_config,
      distributionsziel,
      qualitaetsziel,
      created_by
    } = req.body;
    
    if (!type || !question_text) {
      return res.status(400).json({ error: 'type and question_text are required' });
    }
    
    if ((type === 'single_choice' || type === 'multiple_choice') && (!options || !Array.isArray(options))) {
      return res.status(400).json({ error: 'options array is required for choice questions' });
    }
    if (type === 'likert' && !likert_scale) {
      return res.status(400).json({ error: 'likert_scale is required for likert questions' });
    }
    if (type === 'matrix' && !matrix_config) {
      return res.status(400).json({ error: 'matrix_config is required for matrix questions' });
    }

    // Ensure options carry stable IDs — accept both string[] (legacy) and {id,label}[]
    let normalisedOptions: any[] | null = null;
    if (options && Array.isArray(options)) {
      normalisedOptions = options.map((opt: any, idx: number) => {
        if (typeof opt === 'string') {
          return { id: `opt_${idx}_${Date.now().toString(36)}`, label: opt };
        }
        if (!opt.id) {
          return { ...opt, id: `opt_${idx}_${Date.now().toString(36)}` };
        }
        return opt;
      });
    }

    // Ensure matrix rows and columns carry stable IDs
    let normalisedMatrix: any = matrix_config || null;
    if (normalisedMatrix) {
      normalisedMatrix = {
        rows: (normalisedMatrix.rows || []).map((r: any, idx: number) => {
          if (typeof r === 'string') return { id: `row_${idx}_${Date.now().toString(36)}`, label: r };
          if (!r.id) return { ...r, id: `row_${idx}_${Date.now().toString(36)}` };
          return r;
        }),
        columns: (normalisedMatrix.columns || []).map((c: any, idx: number) => {
          if (typeof c === 'string') return { id: `col_${idx}_${Date.now().toString(36)}`, label: c };
          if (!c.id) return { ...c, id: `col_${idx}_${Date.now().toString(36)}` };
          return c;
        }),
      };
    }
    
    const { data, error } = await freshClient
      .from('fb_questions')
      .insert({
        type,
        question_text,
        instruction: instruction || null,
        is_template: is_template || false,
        options: normalisedOptions,
        likert_scale: likert_scale || null,
        matrix_config: normalisedMatrix,
        numeric_constraints: numeric_constraints || null,
        slider_config: slider_config || null,
        images: req.body.images || [],
        distributionsziel: distributionsziel === true,
        qualitaetsziel: qualitaetsziel === true,
        created_by: created_by || null
      })
      .select(FB_QUESTION_SELECT)
      .single();
    
    if (error) throw error;
    
    console.log(`✅ Created question: ${data.id}`);
    res.status(201).json(data);
  } catch (error: any) {
    console.error('Error creating question:');
    sendInternalError(res);
  }
});

/**
 * PUT /api/fragebogen/questions/:id
 * Update an existing question. Preserves existing option/matrix IDs; assigns new
 * stable IDs to any item that arrives without one.
 */
router.put('/questions/:id', requireAdmin, async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    const updates = { ...req.body };
    const replaceImages = updates.replace_images === true;
    
    delete updates.id;
    delete updates.created_at;
    delete updates.created_by;
    delete updates.replace_images;

    // Image replacement must always be explicit. This prevents a partial module
    // payload from turning a missing images field into [] and erasing references.
    if ('images' in updates) {
      if (!replaceImages) {
        delete updates.images;
      } else if (!Array.isArray(updates.images) || updates.images.some((url: unknown) => typeof url !== 'string')) {
        return res.status(400).json({ error: 'images must be an array of URLs' });
      }
    }

    // Normalise options if present
    if (updates.options && Array.isArray(updates.options)) {
      updates.options = updates.options.map((opt: any, idx: number) => {
        if (typeof opt === 'string') return { id: `opt_${idx}_${Date.now().toString(36)}`, label: opt };
        if (!opt.id) return { ...opt, id: `opt_${idx}_${Date.now().toString(36)}` };
        return opt;
      });
    }

    // Normalise matrix_config if present
    if (updates.matrix_config) {
      updates.matrix_config = {
        rows: (updates.matrix_config.rows || []).map((r: any, idx: number) => {
          if (typeof r === 'string') return { id: `row_${idx}_${Date.now().toString(36)}`, label: r };
          if (!r.id) return { ...r, id: `row_${idx}_${Date.now().toString(36)}` };
          return r;
        }),
        columns: (updates.matrix_config.columns || []).map((c: any, idx: number) => {
          if (typeof c === 'string') return { id: `col_${idx}_${Date.now().toString(36)}`, label: c };
          if (!c.id) return { ...c, id: `col_${idx}_${Date.now().toString(36)}` };
          return c;
        }),
      };
    }
    
    const { data, error } = await freshClient
      .from('fb_questions')
      .update(updates)
      .eq('id', id)
      .select(FB_QUESTION_SELECT)
      .single();
    
    if (error) throw error;
    
    if (!data) {
      return res.status(404).json({ error: 'Question not found' });
    }
    
    console.log(`✅ Updated question: ${id}`);
    res.json(data);
  } catch (error: any) {
    console.error('Error updating question:');
    sendInternalError(res);
  }
});

/**
 * DELETE /api/fragebogen/questions/:id
 * Soft delete (archive) a question
 */
router.delete('/questions/:id', requireAdmin, async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    const nowIso = new Date().toISOString();
    
    const { data, error } = await freshClient
      .from('fb_questions')
      .update({ archived: true, is_deleted: true, deleted_at: nowIso })
      .eq('id', id)
      .select(FB_QUESTION_SELECT)
      .single();
    
    if (error) throw error;
    
    if (!data) {
      return res.status(404).json({ error: 'Question not found' });
    }
    
    console.log(`✅ Archived question: ${id}`);
    res.json({ success: true, data });
  } catch (error: any) {
    console.error('Error archiving question:');
    sendInternalError(res);
  }
});

/**
 * GET /api/fragebogen/questions/stats/:id
 * Get usage statistics for a question
 */
router.get('/questions/stats/:id', requireAdminRead, async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    
    // Get question with usage stats from view
    const { data, error } = await freshClient
      .from('fb_questions_usage')
      .select(FB_QUESTIONS_USAGE_SELECT)
      .eq('id', id)
      .single();
    
    if (error) throw error;
    
    if (!data) {
      return res.status(404).json({ error: 'Question not found' });
    }
    
    res.json(data);
  } catch (error: any) {
    console.error('Error fetching question stats:');
    sendInternalError(res);
  }
});

/**
 * GET /api/fragebogen/questions/:id/module-count
 * Get the number of modules that use this question
 * Used for copy-on-write logic - if a question is used by multiple modules,
 * editing it should create a new question instead of modifying the shared one
 */
router.get('/questions/:id/module-count', requireAdminRead, async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    
    // Count how many modules use this question
    const { count, error } = await freshClient
      .from('fb_module_questions')
      .select('id', { count: 'exact', head: true })
      .eq('question_id', id);
    
    if (error) throw error;
    
    res.json({ questionId: id, moduleCount: count || 0 });
  } catch (error: any) {
    console.error('Error fetching question module count:');
    sendInternalError(res);
  }
});

// ============================================================================
// MODULES API - /api/fragebogen/modules
// ============================================================================

/**
 * GET /api/fragebogen/modules
 * List all modules
 */
router.get('/modules', async (req: Request, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { archived, search } = req.query;
    
    let query = freshClient
      .from('fb_modules_overview')
      .select(FB_MODULES_OVERVIEW_SELECT)
      .order('created_at', { ascending: false });
    
    if (archived !== undefined) {
      query = query.eq('archived', archived === 'true');
    } else {
      query = query.eq('archived', false);
    }
    
    if (search) {
      query = query.ilike('name', `%${search}%`);
    }
    
    const { data, error } = await query;
    
    if (error) throw error;
    
    res.json(data);
  } catch (error: any) {
    console.error('Error fetching modules:');
    sendInternalError(res);
  }
});

/**
 * GET /api/fragebogen/modules/:id
 * Get a module with its questions and rules
 */
router.get('/modules/:id', async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    
    // Get module
    const { data: module, error: moduleError } = await freshClient
      .from('fb_modules')
      .select(FB_MODULE_SELECT)
      .eq('id', id)
      .single();
    
    if (moduleError) throw moduleError;
    
    if (!module) {
      return res.status(404).json({ error: 'Module not found' });
    }
    
    // Get questions with their details
    const { data: moduleQuestions, error: questionsError } = await freshClient
      .from('fb_module_questions')
      .select(`
        id,
        order_index,
        required,
        local_id,
        question:fb_questions (${FB_QUESTION_SELECT})
      `)
      .eq('module_id', id)
      .order('order_index', { ascending: true });
    
    if (questionsError) throw questionsError;
    
    // Get rules
    const { data: rules, error: rulesError } = await freshClient
      .from('fb_module_rules')
      .select(FB_MODULE_RULE_SELECT)
      .eq('module_id', id);
    
    if (rulesError) throw rulesError;
    
    res.json({
      ...module,
      questions: moduleQuestions || [],
      rules: rules || []
    });
  } catch (error: any) {
    console.error('Error fetching module:');
    sendInternalError(res);
  }
});

/**
 * POST /api/fragebogen/modules
 * Create a new module with questions and rules
 */
const detectRuleConflict = (rules: any[]): string | null => {
  if (!Array.isArray(rules) || rules.length === 0) return null;

  const toFiniteNumber = (value: any): number | null => {
    const n = Number(value);
    return Number.isFinite(n) ? n : null;
  };

  const buildNumericDomain = (rule: any):
    | { kind: 'point'; value: number }
    | { kind: 'interval'; min?: number; minInclusive: boolean; max?: number; maxInclusive: boolean }
    | null => {
    const operator = String(rule?.operator || 'equals');
    const base = toFiniteNumber(rule?.trigger_answer);
    if (base === null) return null;

    if (operator === 'equals') {
      return { kind: 'point', value: base };
    }
    if (operator === 'greater_than') {
      return { kind: 'interval', min: base, minInclusive: false, max: undefined, maxInclusive: false };
    }
    if (operator === 'less_than') {
      return { kind: 'interval', min: undefined, minInclusive: false, max: base, maxInclusive: false };
    }
    if (operator === 'between') {
      const max = toFiniteNumber(rule?.trigger_answer_max);
      if (max === null) return null;
      const min = Math.min(base, max);
      const top = Math.max(base, max);
      return { kind: 'interval', min, minInclusive: true, max: top, maxInclusive: true };
    }
    return null;
  };

  const pointInInterval = (
    point: number,
    interval: { min?: number; minInclusive: boolean; max?: number; maxInclusive: boolean }
  ): boolean => {
    if (interval.min !== undefined) {
      if (point < interval.min) return false;
      if (point === interval.min && !interval.minInclusive) return false;
    }
    if (interval.max !== undefined) {
      if (point > interval.max) return false;
      if (point === interval.max && !interval.maxInclusive) return false;
    }
    return true;
  };

  const intervalsOverlap = (
    a: { min?: number; minInclusive: boolean; max?: number; maxInclusive: boolean },
    b: { min?: number; minInclusive: boolean; max?: number; maxInclusive: boolean }
  ): boolean => {
    if (a.max !== undefined && b.min !== undefined) {
      if (a.max < b.min) return false;
      if (a.max === b.min && (!a.maxInclusive || !b.minInclusive)) return false;
    }
    if (b.max !== undefined && a.min !== undefined) {
      if (b.max < a.min) return false;
      if (b.max === a.min && (!b.maxInclusive || !a.minInclusive)) return false;
    }
    return true;
  };

  const ruleDomainsOverlap = (a: any, b: any): boolean => {
    const numericOperators = new Set(['equals', 'greater_than', 'less_than', 'between']);
    const aOp = String(a?.operator || 'equals');
    const bOp = String(b?.operator || 'equals');
    const bothNumericComparable = numericOperators.has(aOp) && numericOperators.has(bOp);

    if (bothNumericComparable) {
      const domainA = buildNumericDomain(a);
      const domainB = buildNumericDomain(b);
      if (domainA && domainB) {
        if (domainA.kind === 'point' && domainB.kind === 'point') {
          return domainA.value === domainB.value;
        }
        if (domainA.kind === 'point' && domainB.kind === 'interval') {
          return pointInInterval(domainA.value, domainB);
        }
        if (domainA.kind === 'interval' && domainB.kind === 'point') {
          return pointInInterval(domainB.value, domainA);
        }
        if (domainA.kind === 'interval' && domainB.kind === 'interval') {
          return intervalsOverlap(domainA, domainB);
        }
        return false;
      }
    }

    // Conservative fallback for unsupported/non-numeric combinations.
    return (
      String(aOp) === String(bOp) &&
      String(a?.trigger_answer || '') === String(b?.trigger_answer || '') &&
      String(a?.trigger_answer_max || '') === String(b?.trigger_answer_max || '')
    );
  };

  for (let i = 0; i < rules.length; i += 1) {
    const a = rules[i] || {};
    const aTargets = Array.isArray(a.target_local_ids) ? a.target_local_ids : [];
    if (!a.trigger_local_id || !a.action || aTargets.length === 0) continue;

    for (let j = i + 1; j < rules.length; j += 1) {
      const b = rules[j] || {};
      const bTargets = Array.isArray(b.target_local_ids) ? b.target_local_ids : [];
      if (!b.trigger_local_id || !b.action || bTargets.length === 0) continue;
      if (String(a.action) === String(b.action)) continue;
      if (String(a.trigger_local_id) !== String(b.trigger_local_id)) continue;

      const overlap = aTargets.filter((targetId: string) => bTargets.includes(targetId));
      if (overlap.length > 0 && ruleDomainsOverlap(a, b)) {
        return `Conflicting rules detected for trigger ${a.trigger_local_id} on targets: ${overlap.join(', ')}`;
      }
    }
  }

  return null;
};

router.post('/modules', requireAdmin, async (req: Request, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { name, description, questions, rules, created_by } = req.body;
    
    if (!name) {
      return res.status(400).json({ error: 'name is required' });
    }

    const createRuleConflict = detectRuleConflict(rules || []);
    if (createRuleConflict) {
      return res.status(400).json({ error: createRuleConflict });
    }
    
    // Create module
    const { data: module, error: moduleError } = await freshClient
      .from('fb_modules')
      .insert({
        name,
        description: description || null,
        created_by: created_by || null
      })
      .select(FB_MODULE_SELECT)
      .single();
    
    if (moduleError) throw moduleError;
    
    // Add questions if provided
    if (questions && Array.isArray(questions) && questions.length > 0) {
      const moduleQuestionsToInsert = questions.map((q: any, index: number) => ({
        module_id: module.id,
        question_id: q.question_id,
        order_index: q.order_index ?? index,
        required: q.required ?? true,
        local_id: q.local_id || `q${index + 1}`
      }));
      
      const { error: insertQuestionsError } = await freshClient
        .from('fb_module_questions')
        .insert(moduleQuestionsToInsert);
      
      if (insertQuestionsError) throw insertQuestionsError;
    }
    
    // Add rules if provided
    if (rules && Array.isArray(rules) && rules.length > 0) {
      const rulesToInsert = rules.map((r: any) => ({
        module_id: module.id,
        trigger_local_id: r.trigger_local_id,
        trigger_answer: r.trigger_answer,
        operator: r.operator || 'equals',
        trigger_answer_max: r.trigger_answer_max || null,
        action: r.action,
        target_local_ids: r.target_local_ids
      }));
      
      const { error: insertRulesError } = await freshClient
        .from('fb_module_rules')
        .insert(rulesToInsert);
      
      if (insertRulesError) throw insertRulesError;
    }
    
    console.log(`✅ Created module: ${module.id}`);
    res.status(201).json(module);
  } catch (error: any) {
    console.error('Error creating module:');
    sendInternalError(res);
  }
});

/**
 * PUT /api/fragebogen/modules/:id
 * Update a module, its questions, and rules
 */
router.put('/modules/:id', requireAdmin, async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    const { name, description, questions, rules } = req.body;

    const updateRuleConflict = detectRuleConflict(rules || []);
    if (updateRuleConflict) {
      return res.status(400).json({ error: updateRuleConflict });
    }
    
    // Update module basic info
    const moduleUpdates: any = {};
    if (name !== undefined) moduleUpdates.name = name;
    if (description !== undefined) moduleUpdates.description = description;
    
    if (Object.keys(moduleUpdates).length > 0) {
      const { error: moduleError } = await freshClient
        .from('fb_modules')
        .update(moduleUpdates)
        .eq('id', id);
      
      if (moduleError) throw moduleError;
    }
    
    // Update questions if provided
    if (questions && Array.isArray(questions)) {
      // Delete existing questions
      const { error: deleteQuestionsError } = await freshClient
        .from('fb_module_questions')
        .delete()
        .eq('module_id', id);
      
      if (deleteQuestionsError) throw deleteQuestionsError;
      
      // Insert new questions
      if (questions.length > 0) {
        const moduleQuestionsToInsert = questions.map((q: any, index: number) => ({
          module_id: id,
          question_id: q.question_id,
          order_index: q.order_index ?? index,
          required: q.required ?? true,
          local_id: q.local_id || `q${index + 1}`
        }));
        
        const { error: insertQuestionsError } = await freshClient
          .from('fb_module_questions')
          .insert(moduleQuestionsToInsert);
        
        if (insertQuestionsError) throw insertQuestionsError;
      }
    }
    
    // Update rules if provided
    if (rules && Array.isArray(rules)) {
      // Delete existing rules
      const { error: deleteRulesError } = await freshClient
        .from('fb_module_rules')
        .delete()
        .eq('module_id', id);
      
      if (deleteRulesError) throw deleteRulesError;
      
      // Insert new rules
      if (rules.length > 0) {
        const rulesToInsert = rules.map((r: any) => ({
          module_id: id,
          trigger_local_id: r.trigger_local_id,
          trigger_answer: r.trigger_answer,
          operator: r.operator || 'equals',
          trigger_answer_max: r.trigger_answer_max || null,
          action: r.action,
          target_local_ids: r.target_local_ids
        }));
        
        const { error: insertRulesError } = await freshClient
          .from('fb_module_rules')
          .insert(rulesToInsert);
        
        if (insertRulesError) throw insertRulesError;
      }
    }
    
    // Fetch updated module
    const { data: updatedModule, error: fetchError } = await freshClient
      .from('fb_modules')
      .select(FB_MODULE_SELECT)
      .eq('id', id)
      .single();
    
    if (fetchError) throw fetchError;
    
    console.log(`✅ Updated module: ${id}`);
    res.json(updatedModule);
  } catch (error: any) {
    console.error('Error updating module:');
    sendInternalError(res);
  }
});

/**
 * POST /api/fragebogen/modules/:id/duplicate
 * Duplicate a module
 */
router.post('/modules/:id/duplicate', requireAdmin, async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    const { new_name } = req.body;
    
    // Get original module
    const { data: original, error: fetchError } = await freshClient
      .from('fb_modules')
      .select(FB_MODULE_SELECT)
      .eq('id', id)
      .single();
    
    if (fetchError) throw fetchError;
    
    if (!original) {
      return res.status(404).json({ error: 'Module not found' });
    }
    
    // Create new module
    const { data: newModule, error: createError } = await freshClient
      .from('fb_modules')
      .insert({
        name: new_name || `Kopie von ${original.name}`,
        description: original.description,
        created_by: original.created_by
      })
      .select(FB_MODULE_SELECT)
      .single();
    
    if (createError) throw createError;
    
    // Get original questions
    const { data: originalQuestions, error: questionsError } = await freshClient
      .from('fb_module_questions')
      .select('id, module_id, question_id, order_index, required, local_id')
      .eq('module_id', id);
    
    if (questionsError) throw questionsError;
    
    // Copy questions
    if (originalQuestions && originalQuestions.length > 0) {
      const newQuestions = originalQuestions.map(q => ({
        module_id: newModule.id,
        question_id: q.question_id,
        order_index: q.order_index,
        required: q.required,
        local_id: q.local_id
      }));
      
      const { error: insertQuestionsError } = await freshClient
        .from('fb_module_questions')
        .insert(newQuestions);
      
      if (insertQuestionsError) throw insertQuestionsError;
    }
    
    // Get original rules
    const { data: originalRules, error: rulesError } = await freshClient
      .from('fb_module_rules')
      .select(FB_MODULE_RULE_SELECT)
      .eq('module_id', id);
    
    if (rulesError) throw rulesError;
    
    // Copy rules
    if (originalRules && originalRules.length > 0) {
      const newRules = originalRules.map(r => ({
        module_id: newModule.id,
        trigger_local_id: r.trigger_local_id,
        trigger_answer: r.trigger_answer,
        operator: r.operator,
        trigger_answer_max: r.trigger_answer_max,
        action: r.action,
        target_local_ids: r.target_local_ids
      }));
      
      const { error: insertRulesError } = await freshClient
        .from('fb_module_rules')
        .insert(newRules);
      
      if (insertRulesError) throw insertRulesError;
    }
    
    console.log(`✅ Duplicated module ${id} -> ${newModule.id}`);
    res.status(201).json(newModule);
  } catch (error: any) {
    console.error('Error duplicating module:');
    sendInternalError(res);
  }
});

/**
 * PUT /api/fragebogen/modules/:id/archive
 * Archive or unarchive a module
 */
router.put('/modules/:id/archive', requireAdmin, async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    const { archived } = req.body;
    const shouldArchive = archived ?? true;
    const nowIso = new Date().toISOString();
    
    const { data, error } = await freshClient
      .from('fb_modules')
      .update({
        archived: shouldArchive,
        is_deleted: shouldArchive,
        deleted_at: shouldArchive ? nowIso : null
      })
      .eq('id', id)
      .select(FB_MODULE_SELECT)
      .single();
    
    if (error) throw error;
    
    if (!data) {
      return res.status(404).json({ error: 'Module not found' });
    }
    
    console.log(`✅ ${shouldArchive ? 'Archived' : 'Unarchived'} module: ${id}`);
    res.json(data);
  } catch (error: any) {
    console.error('Error archiving module:');
    sendInternalError(res);
  }
});

/**
 * DELETE /api/fragebogen/modules/:id
 * Soft delete (archive) a module
 */
router.delete('/modules/:id', requireAdmin, async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    const nowIso = new Date().toISOString();
    
    const { data, error } = await freshClient
      .from('fb_modules')
      .update({ archived: true, is_deleted: true, deleted_at: nowIso })
      .eq('id', id)
      .select(FB_MODULE_SELECT)
      .single();
    
    if (error) throw error;
    
    if (!data) {
      return res.status(404).json({ error: 'Module not found' });
    }
    
    console.log(`✅ Deleted (archived) module: ${id}`);
    res.json({ success: true, data });
  } catch (error: any) {
    console.error('Error deleting module:');
    sendInternalError(res);
  }
});

/**
 * GET /api/fragebogen/modules/:id/usage
 * Get detailed usage information for a module (which fragebögen use it)
 */
router.get('/modules/:id/usage', requireAdminRead, async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    
    // Get all fragebogen that use this module
    const { data: fragebogenModules, error: fmError } = await freshClient
      .from('fb_fragebogen_modules')
      .select('fragebogen_id')
      .eq('module_id', id);
    
    if (fmError) throw fmError;
    
    if (!fragebogenModules || fragebogenModules.length === 0) {
      return res.json({ activeFragebogen: [], inactiveFragebogen: [], totalUsage: 0 });
    }
    
    const fragebogenIds = fragebogenModules.map(fm => fm.fragebogen_id);
    
    // Get fragebogen details
    const { data: fragebogenList, error: fError } = await freshClient
      .from('fb_fragebogen')
      .select('id, name, status, archived')
      .in('id', fragebogenIds);
    
    if (fError) throw fError;
    
    // Separate into active and inactive
    const activeFragebogen = (fragebogenList || []).filter(f => f.status === 'active' && !f.archived);
    const inactiveFragebogen = (fragebogenList || []).filter(f => f.status !== 'active' || f.archived);
    
    res.json({
      activeFragebogen,
      inactiveFragebogen,
      totalUsage: fragebogenList?.length || 0
    });
  } catch (error: any) {
    console.error('Error fetching module usage:');
    sendInternalError(res);
  }
});

/**
 * DELETE /api/fragebogen/modules/:id/permanent
 * Permanently delete a module and optionally its questions.
 * Blocked if any question in this module has existing answers.
 */
router.delete('/modules/:id/permanent', requireAdmin, async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const { deleteQuestions } = req.query;
    const freshClient = createFreshClient();
    
    // Get all question IDs associated with this module
    const { data: moduleQuestions, error: mqError } = await freshClient
      .from('fb_module_questions')
      .select('question_id')
      .eq('module_id', id);
    
    if (mqError) throw mqError;
    
    const questionIds = (moduleQuestions || []).map((mq: any) => mq.question_id);

    // Guard: block deletion if any question in this module has saved answers
    if (questionIds.length > 0) {
      const { count: answerCount, error: acError } = await freshClient
        .from('fb_response_answers')
        .select('id', { count: 'exact', head: true })
        .in('question_id', questionIds);
      if (acError) throw acError;
      if ((answerCount ?? 0) > 0) {
        return res.status(409).json({
          error: 'Cannot permanently delete this module because it contains questions with saved answers. Archive it instead.'
        });
      }
    }
    
    // Delete module rules
    const { error: rulesError } = await freshClient
      .from('fb_module_rules')
      .delete()
      .eq('module_id', id);
    
    if (rulesError) throw rulesError;
    
    // Delete module-question associations
    const { error: mqDeleteError } = await freshClient
      .from('fb_module_questions')
      .delete()
      .eq('module_id', id);
    
    if (mqDeleteError) throw mqDeleteError;
    
    // Remove module from any fragebogen
    const { error: fmError } = await freshClient
      .from('fb_fragebogen_modules')
      .delete()
      .eq('module_id', id);
    
    if (fmError) throw fmError;
    
    // Delete the module itself
    const { error: moduleError } = await freshClient
      .from('fb_modules')
      .delete()
      .eq('id', id);
    
    if (moduleError) throw moduleError;
    
    // If deleteQuestions is true, delete the questions too
    // But only if they are not used by any other module
    if (deleteQuestions === 'true' && questionIds.length > 0) {
      for (const questionId of questionIds) {
        // Check if question is used by other modules
        const { count, error: countError } = await freshClient
          .from('fb_module_questions')
          .select('question_id', { count: 'exact', head: true })
          .eq('question_id', questionId);
        
        if (countError) throw countError;
        
        // Only delete if not used by any other module
        if (count === 0) {
          await freshClient
            .from('fb_questions')
            .delete()
            .eq('id', questionId);
        }
      }
    }
    
    console.log(`✅ Permanently deleted module: ${id}${deleteQuestions === 'true' ? ' (with questions)' : ''}`);
    res.json({ success: true });
  } catch (error: any) {
    console.error('Error permanently deleting module:');
    sendInternalError(res);
  }
});

/**
 * GET /api/fragebogen/modules/stats/:id
 * Get usage statistics for a module
 */
router.get('/modules/stats/:id', requireAdminRead, async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    
    const { data, error } = await freshClient
      .from('fb_modules_overview')
      .select(FB_MODULES_OVERVIEW_SELECT)
      .eq('id', id)
      .single();
    
    if (error) throw error;
    
    if (!data) {
      return res.status(404).json({ error: 'Module not found' });
    }
    
    res.json(data);
  } catch (error: any) {
    console.error('Error fetching module stats:');
    sendInternalError(res);
  }
});

// ============================================================================
// FRAGEBOGEN API - /api/fragebogen/fragebogen
// ============================================================================

/**
 * GET /api/fragebogen/fragebogen
 * List all fragebogen with their module_ids and market_ids
 */
router.get('/fragebogen', async (req: Request, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { status, archived, search } = req.query;
    await refreshFragebogenStatuses(freshClient, req);
    
    // Get basic fragebogen data from overview
    let query = freshClient
      .from('fb_fragebogen_overview')
      .select(FB_FRAGEBOGEN_OVERVIEW_SELECT)
      .order('created_at', { ascending: false });
    
    if (status) {
      query = query.eq('status', status);
    }
    
    if (archived !== undefined) {
      query = query.eq('archived', archived === 'true');
    }
    // Note: If archived is not specified, return ALL fragebogen (both archived and non-archived)
    
    if (search) {
      query = query.ilike('name', `%${search}%`);
    }
    
    const { data: fragebogenList, error: fragebogenError } = await query;
    
    if (fragebogenError) throw fragebogenError;
    
    if (!fragebogenList || fragebogenList.length === 0) {
      return res.json([]);
    }
    
    // Get all fragebogen IDs
    const fragebogenIds = fragebogenList.map(f => f.id);
    
    // Fetch modules for all fragebogen in one query
    const { data: allModules, error: modulesError } = await freshClient
      .from('fb_fragebogen_modules')
      .select('fragebogen_id, module_id, order_index')
      .in('fragebogen_id', fragebogenIds)
      .order('order_index', { ascending: true });
    
    if (modulesError) throw modulesError;
    
    // Fetch markets for all fragebogen using pagination.
    // Supabase/PostgREST applies a default max rows window per request (commonly 1000),
    // so a single select can silently truncate larger result sets.
    const allMarkets: Array<{ fragebogen_id: string; market_id: string }> = [];
    const marketPageSize = 1000;
    let marketOffset = 0;
    let marketPageCount = 0;

    while (true) {
      const { data: marketsPage, error: marketsError } = await freshClient
        .from('fb_fragebogen_markets')
        .select('fragebogen_id, market_id')
        .in('fragebogen_id', fragebogenIds)
        .order('fragebogen_id', { ascending: true })
        .order('market_id', { ascending: true })
        .range(marketOffset, marketOffset + marketPageSize - 1);

      if (marketsError) throw marketsError;
      const rows = marketsPage || [];
      allMarkets.push(...rows);
      marketPageCount += 1;

      if (rows.length < marketPageSize) {
        break;
      }

      marketOffset += marketPageSize;
    }
    
    // Group modules and markets by fragebogen_id
    const modulesByFragebogen: Record<string, string[]> = {};
    const marketsByFragebogen: Record<string, string[]> = {};
    
    (allModules || []).forEach(m => {
      if (!modulesByFragebogen[m.fragebogen_id]) {
        modulesByFragebogen[m.fragebogen_id] = [];
      }
      modulesByFragebogen[m.fragebogen_id].push(m.module_id);
    });
    
    (allMarkets || []).forEach(m => {
      if (!marketsByFragebogen[m.fragebogen_id]) {
        marketsByFragebogen[m.fragebogen_id] = [];
      }
      marketsByFragebogen[m.fragebogen_id].push(m.market_id);
    });
    
    // Combine the data
    const enrichedFragebogen = fragebogenList.map(f => ({
      ...f,
      status: currentFragebogenStatus(f),
      module_ids: modulesByFragebogen[f.id] || [],
      market_ids: marketsByFragebogen[f.id] || []
    }));

    res.json(enrichedFragebogen);
  } catch (error: any) {
    console.error('Error fetching fragebogen:');
    sendInternalError(res);
  }
});

/**
 * GET /api/fragebogen/fragebogen/status/gl/:glId
 * Batched Ampelsystem overview for the logged-in GL.
 */
router.get('/fragebogen/status/gl/:glId', requireSelfOrAdmin(req => req.params.glId), async (req: Request, res: Response) => {
  try {
    const { glId } = req.params;
    const freshClient = createFreshClient();
    await refreshFragebogenStatuses(freshClient, req);

    const [markets, activeFragebogenResult] = await Promise.all([
      fetchPagedMarketsForGl(freshClient, glId),
      freshClient
        .from('fb_fragebogen')
        .select('id, name, description, start_date, end_date, status')
        .eq('status', 'active')
        .eq('archived', false)
        .or('is_deleted.is.null,is_deleted.eq.false')
        .order('start_date', { ascending: true })
        .order('name', { ascending: true })
    ]);

    if (activeFragebogenResult.error) throw activeFragebogenResult.error;

    const fragebogenRows = activeFragebogenResult.data || [];
    const marketIds = markets.map((market) => market.id).filter(Boolean);
    const fragebogenIds = fragebogenRows.map((fragebogen) => fragebogen.id).filter(Boolean);

    const [assignments, completedResponses] = await Promise.all([
      fetchPagedFragebogenMarketAssignments(freshClient, {
        fragebogenIds,
        marketIds
      }),
      fetchPagedCompletedFragebogenResponses(freshClient, {
        fragebogenIds,
        marketIds,
        glId
      })
    ]);

    const assignedFragebogenIds = new Set(assignments.map((assignment) => assignment.fragebogen_id).filter(Boolean));
    const visibleFragebogenRows = fragebogenRows.filter((fragebogen: any) => assignedFragebogenIds.has(fragebogen.id));
    const fragebogenById = new Map(visibleFragebogenRows.map((fragebogen: any) => [fragebogen.id, fragebogen]));
    const completedByMarketAndFragebogen = new Map<string, { responseId: string; completedAt: string | null }>();

    for (const response of completedResponses) {
      const key = `${response.market_id}|${response.fragebogen_id}`;
      const current = completedByMarketAndFragebogen.get(key);
      if (!current || String(response.completed_at || '') > String(current.completedAt || '')) {
        completedByMarketAndFragebogen.set(key, {
          responseId: response.id,
          completedAt: response.completed_at
        });
      }
    }

    const visibleFragebogenIds = visibleFragebogenRows.map((fragebogen: any) => fragebogen.id);
    const distributionQuestionIdsByFragebogen = await fetchDistributionQuestionIdsByFragebogen(
      freshClient,
      visibleFragebogenIds
    );
    const allDistributionQuestionIds = Array.from(new Set(
      Array.from(distributionQuestionIdsByFragebogen.values()).flatMap((questionIds) => Array.from(questionIds))
    ));
    const completedResponseIds = completedResponses.map((response) => response.id).filter(Boolean);
    const distributionAnswers = completedResponseIds.length > 0 && allDistributionQuestionIds.length > 0
      ? await fetchPagedDistributionAnswers(freshClient, completedResponseIds, allDistributionQuestionIds)
      : [];
    const fragebogenIdByResponseId = new Map(
      completedResponses.map((response) => [response.id, response.fragebogen_id])
    );
    const distributionCountsByFragebogen = new Map<string, { yes: number; total: number }>();
    const distributionCountsByResponse = new Map<string, { yes: number; total: number }>();

    for (const answer of distributionAnswers) {
      const fragebogenId = fragebogenIdByResponseId.get(answer.response_id);
      if (!fragebogenId || !distributionQuestionIdsByFragebogen.get(fragebogenId)?.has(answer.question_id)) {
        continue;
      }

      const fragebogenCounts = distributionCountsByFragebogen.get(fragebogenId) || { yes: 0, total: 0 };
      fragebogenCounts.total += 1;
      if (answer.answer_boolean === true) fragebogenCounts.yes += 1;
      distributionCountsByFragebogen.set(fragebogenId, fragebogenCounts);

      const responseCounts = distributionCountsByResponse.get(answer.response_id) || { yes: 0, total: 0 };
      responseCounts.total += 1;
      if (answer.answer_boolean === true) responseCounts.yes += 1;
      distributionCountsByResponse.set(answer.response_id, responseCounts);
    }

    const assignmentsByMarket = new Map<string, FragebogenStatusAssignmentRow[]>();
    for (const assignment of assignments) {
      const rows = assignmentsByMarket.get(assignment.market_id) || [];
      rows.push(assignment);
      assignmentsByMarket.set(assignment.market_id, rows);
    }

    const marketsPayload = markets.map((market) => {
      const rows = (assignmentsByMarket.get(market.id) || [])
        .filter((assignment) => fragebogenById.has(assignment.fragebogen_id))
        .sort((a, b) => {
          const aFragebogen: any = fragebogenById.get(a.fragebogen_id);
          const bFragebogen: any = fragebogenById.get(b.fragebogen_id);
          return String(aFragebogen?.start_date || '').localeCompare(String(bFragebogen?.start_date || ''))
            || String(aFragebogen?.name || '').localeCompare(String(bFragebogen?.name || ''));
        });

      const statuses = rows.map((assignment) => {
        const fragebogen: any = fragebogenById.get(assignment.fragebogen_id);
        const completed = completedByMarketAndFragebogen.get(`${market.id}|${assignment.fragebogen_id}`) || null;
        const distributionScore = completed
          ? toFragebogenDistributionScore(distributionCountsByResponse.get(completed.responseId))
          : toFragebogenDistributionScore();

        return {
          fragebogenId: assignment.fragebogen_id,
          fragebogenName: fragebogen?.name || '',
          completed: Boolean(completed),
          completedAt: completed?.completedAt || null,
          responseId: completed?.responseId || null,
          distributionScore: distributionScore.percentage,
          distributionYes: distributionScore.yes,
          distributionTotal: distributionScore.total
        };
      });

      return {
        id: market.id,
        internalId: market.internal_id || '',
        name: market.name || '',
        chain: market.chain || '',
        address: market.address || '',
        postalCode: market.postal_code || '',
        city: market.city || '',
        statuses
      };
    });

    const completedAssignments = marketsPayload.reduce(
      (sum, market) => sum + market.statuses.filter((status) => status.completed).length,
      0
    );
    const totalAssignments = marketsPayload.reduce((sum, market) => sum + market.statuses.length, 0);

    res.json({
      fragebogen: visibleFragebogenRows.map((fragebogen: any) => {
        const distributionScore = toFragebogenDistributionScore(
          distributionCountsByFragebogen.get(fragebogen.id)
        );
        return {
          id: fragebogen.id,
          name: fragebogen.name,
          description: fragebogen.description,
          startDate: fragebogen.start_date,
          endDate: fragebogen.end_date,
          status: fragebogen.status,
          distributionScore: distributionScore.percentage,
          distributionYes: distributionScore.yes,
          distributionTotal: distributionScore.total
        };
      }),
      markets: marketsPayload,
      summary: {
        totalMarkets: marketsPayload.length,
        totalAssignments,
        completedAssignments,
        openAssignments: Math.max(totalAssignments - completedAssignments, 0)
      }
    });
  } catch (error: any) {
    console.error('Error fetching GL fragebogen status overview:');
    sendInternalError(res);
  }
});

/**
 * GET /api/fragebogen/fragebogen/:id/market-status
 * Admin Ampelsystem market completion list for one Fragebogen.
 */
router.get('/fragebogen/:id/market-status', requireAdminRead, async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    await refreshFragebogenStatuses(freshClient, req);

    const { data: fragebogen, error: fragebogenError } = await freshClient
      .from('fb_fragebogen')
      .select('id, name, description, start_date, end_date, status')
      .eq('id', id)
      .maybeSingle();

    if (fragebogenError) throw fragebogenError;
    if (!fragebogen) {
      return res.status(404).json({ error: 'Fragebogen not found' });
    }

    const assignmentRows: FragebogenStatusAssignmentRow[] = [];
    for (let offset = 0; ; offset += FRAGEBOGEN_STATUS_PAGE_SIZE) {
      const { data, error } = await freshClient
        .from('fb_fragebogen_markets')
        .select('fragebogen_id, market_id')
        .eq('fragebogen_id', id)
        .order('market_id', { ascending: true })
        .range(offset, offset + FRAGEBOGEN_STATUS_PAGE_SIZE - 1);

      if (error) throw error;

      const pageRows = (data || []) as FragebogenStatusAssignmentRow[];
      assignmentRows.push(...pageRows);
      if (pageRows.length < FRAGEBOGEN_STATUS_PAGE_SIZE) break;
    }

    const marketIds = Array.from(new Set(assignmentRows.map((row) => row.market_id).filter(Boolean)));
    const marketRows = marketIds.length > 0
      ? await fetchRowsByIdChunks(
          freshClient,
          'markets',
          'id, internal_id, name, chain, address, postal_code, city, gebietsleiter_id, gebietsleiter_name, is_active',
          marketIds
        ) as FragebogenStatusMarketRow[]
      : [];
    const completedResponses = await fetchPagedCompletedFragebogenResponses(freshClient, {
      fragebogenId: id,
      marketIds
    });

    const marketById = new Map(marketRows.map((market) => [market.id, market]));
    const completedByMarket = new Map<string, { responseId: string; completedAt: string | null; completedBy: string; responseCount: number }>();

    for (const response of completedResponses) {
      const user = response.user;
      const completedBy = [user?.first_name, user?.last_name].filter(Boolean).join(' ').trim();
      const current = completedByMarket.get(response.market_id);

      if (!current) {
        completedByMarket.set(response.market_id, {
          responseId: response.id,
          completedAt: response.completed_at,
          completedBy,
          responseCount: 1
        });
        continue;
      }

      current.responseCount += 1;
      if (String(response.completed_at || '') > String(current.completedAt || '')) {
        current.responseId = response.id;
        current.completedAt = response.completed_at;
        current.completedBy = completedBy;
      }
    }

    const marketsPayload = marketIds
      .map((marketId) => {
        const market = marketById.get(marketId);
        const completed = completedByMarket.get(marketId) || null;

        return {
          id: marketId,
          internalId: market?.internal_id || '',
          name: market?.name || marketId,
          chain: market?.chain || '',
          address: market?.address || '',
          postalCode: market?.postal_code || '',
          city: market?.city || '',
          gebietsleiterId: market?.gebietsleiter_id || '',
          gebietsleiterName: market?.gebietsleiter_name || '',
          isActive: market?.is_active !== false,
          completed: Boolean(completed),
          completedAt: completed?.completedAt || null,
          completedBy: completed?.completedBy || '',
          responseId: completed?.responseId || null,
          responseCount: completed?.responseCount || 0
        };
      })
      .sort((a, b) =>
        String(a.chain || '').localeCompare(String(b.chain || ''))
        || String(a.name || '').localeCompare(String(b.name || ''))
        || String(a.internalId || '').localeCompare(String(b.internalId || ''))
      );

    const completedMarkets = marketsPayload.filter((market) => market.completed).length;

    res.json({
      fragebogen: {
        id: fragebogen.id,
        name: fragebogen.name,
        description: fragebogen.description,
        startDate: fragebogen.start_date,
        endDate: fragebogen.end_date,
        status: fragebogen.status
      },
      markets: marketsPayload,
      summary: {
        totalMarkets: marketsPayload.length,
        completedMarkets,
        openMarkets: Math.max(marketsPayload.length - completedMarkets, 0)
      }
    });
  } catch (error: any) {
    console.error('Error fetching fragebogen market status:');
    sendInternalError(res);
  }
});

/**
 * GET /api/fragebogen/fragebogen/:id
 * Get a fragebogen with its modules and questions
 */
router.get('/fragebogen/:id', async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    await refreshFragebogenStatuses(freshClient, req);
    
    // Get fragebogen
    const { data: fragebogen, error: fragebogenError } = await freshClient
      .from('fb_fragebogen')
      .select(FB_FRAGEBOGEN_SELECT)
      .eq('id', id)
      .single();
    
    if (fragebogenError) throw fragebogenError;
    
    if (!fragebogen) {
      return res.status(404).json({ error: 'Fragebogen not found' });
    }
    
    // Get modules with their order
    const { data: fragebogenModules, error: modulesError } = await freshClient
      .from('fb_fragebogen_modules')
      .select(`
        id,
        order_index,
        module:fb_modules (
          id,
          name,
          description
        )
      `)
      .eq('fragebogen_id', id)
      .order('order_index', { ascending: true });
    
    if (modulesError) throw modulesError;
    
    // Get markets
    const { data: fragebogenMarkets, error: marketsError } = await freshClient
      .from('fb_fragebogen_markets')
      .select('market_id')
      .eq('fragebogen_id', id);
    
    if (marketsError) throw marketsError;
    
    // For each module, get questions and rules
    const modulesWithDetails = await Promise.all(
      (fragebogenModules || []).map(async (fm: any) => {
        const moduleId = fm.module?.id;
        if (!moduleId) return fm;
        
        // Get questions
        const { data: questions } = await freshClient
          .from('fb_module_questions')
          .select(`
            id,
            order_index,
            required,
            local_id,
            question:fb_questions (${FB_QUESTION_SELECT})
          `)
          .eq('module_id', moduleId)
          .order('order_index', { ascending: true });
        
        // Get rules
        const { data: rules } = await freshClient
          .from('fb_module_rules')
          .select(FB_MODULE_RULE_SELECT)
          .eq('module_id', moduleId);
        
        // Normalise question.images to always be a safe array
        const normalisedQuestions = (questions || []).map((q: any) => ({
          ...q,
          question: q.question
            ? { ...q.question, images: Array.isArray(q.question.images) ? q.question.images : [] }
            : q.question
        }));

        return {
          ...fm,
          module: {
            ...fm.module,
            questions: normalisedQuestions,
            rules: rules || []
          }
        };
      })
    );
    
    res.json({
      ...fragebogen,
      status: currentFragebogenStatus(fragebogen),
      modules: modulesWithDetails,
      market_ids: (fragebogenMarkets || []).map((fm: any) => fm.market_id)
    });
  } catch (error: any) {
    console.error('Error fetching fragebogen:');
    sendInternalError(res);
  }
});

/**
 * POST /api/fragebogen/fragebogen
 * Create a new fragebogen
 */
router.post('/fragebogen', requireAdmin, async (req: Request, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { 
      name, 
      description, 
      start_date, 
      end_date, 
      module_ids, 
      market_ids,
      created_by 
    } = req.body;
    
    if (!name || !start_date || !end_date) {
      return res.status(400).json({ error: 'name, start_date, and end_date are required' });
    }
    
    // Determine initial status
    const now = new Date();
    const startDate = new Date(start_date);
    const endDate = new Date(end_date);
    
    let status = 'scheduled';
    if (startDate <= now && endDate >= now) {
      status = 'active';
    } else if (endDate < now) {
      status = 'inactive';
    }
    
    // Create fragebogen
    const { data: fragebogen, error: fragebogenError } = await freshClient
      .from('fb_fragebogen')
      .insert({
        name,
        description: description || null,
        start_date,
        end_date,
        status,
        created_by: created_by || null
      })
      .select(FB_FRAGEBOGEN_SELECT)
      .single();
    
    if (fragebogenError) throw fragebogenError;
    
    // Add modules if provided
    if (module_ids && Array.isArray(module_ids) && module_ids.length > 0) {
      const modulesToInsert = module_ids.map((moduleId: string, index: number) => ({
        fragebogen_id: fragebogen.id,
        module_id: moduleId,
        order_index: index
      }));
      
      const { error: modulesError } = await freshClient
        .from('fb_fragebogen_modules')
        .insert(modulesToInsert);
      
      if (modulesError) throw modulesError;
    }
    
    // Add markets if provided
    if (market_ids && Array.isArray(market_ids) && market_ids.length > 0) {
      const marketsToInsert = market_ids.map((marketId: string) => ({
        fragebogen_id: fragebogen.id,
        market_id: marketId
      }));
      
      const { error: marketsError } = await freshClient
        .from('fb_fragebogen_markets')
        .insert(marketsToInsert);
      
      if (marketsError) throw marketsError;
    }
    
    console.log(`✅ Created fragebogen: ${fragebogen.id}`);
    res.status(201).json(fragebogen);
  } catch (error: any) {
    console.error('Error creating fragebogen:');
    sendInternalError(res);
  }
});

/**
 * PUT /api/fragebogen/fragebogen/:id
 * Update a fragebogen
 */
router.put('/fragebogen/:id', requireAdmin, async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    const { name, description, start_date, end_date, status, module_ids, market_ids } = req.body;
    
    // Update fragebogen basic info
    const updates: any = {};
    if (name !== undefined) updates.name = name;
    if (description !== undefined) updates.description = description;
    if (start_date !== undefined) updates.start_date = start_date;
    if (end_date !== undefined) updates.end_date = end_date;
    if (status !== undefined) updates.status = status;
    
    if (Object.keys(updates).length > 0) {
      const { error: updateError } = await freshClient
        .from('fb_fragebogen')
        .update(updates)
        .eq('id', id);
      
      if (updateError) throw updateError;
    }
    
    // Update modules if provided
    if (module_ids && Array.isArray(module_ids)) {
      // Delete existing modules
      const { error: deleteModulesError } = await freshClient
        .from('fb_fragebogen_modules')
        .delete()
        .eq('fragebogen_id', id);
      
      if (deleteModulesError) throw deleteModulesError;
      
      // Insert new modules
      if (module_ids.length > 0) {
        const modulesToInsert = module_ids.map((moduleId: string, index: number) => ({
          fragebogen_id: id,
          module_id: moduleId,
          order_index: index
        }));
        
        const { error: insertModulesError } = await freshClient
          .from('fb_fragebogen_modules')
          .insert(modulesToInsert);
        
        if (insertModulesError) throw insertModulesError;
      }
    }
    
    // Update markets if provided
    if (market_ids && Array.isArray(market_ids)) {
      // Delete existing markets
      const { error: deleteMarketsError } = await freshClient
        .from('fb_fragebogen_markets')
        .delete()
        .eq('fragebogen_id', id);
      
      if (deleteMarketsError) throw deleteMarketsError;
      
      // Insert new markets
      if (market_ids.length > 0) {
        const marketsToInsert = market_ids.map((marketId: string) => ({
          fragebogen_id: id,
          market_id: marketId
        }));
        
        const { error: insertMarketsError } = await freshClient
          .from('fb_fragebogen_markets')
          .insert(marketsToInsert);
        
        if (insertMarketsError) throw insertMarketsError;
      }
    }
    
    // Fetch updated fragebogen
    const { data: updatedFragebogen, error: fetchError } = await freshClient
      .from('fb_fragebogen')
      .select(FB_FRAGEBOGEN_SELECT)
      .eq('id', id)
      .single();
    
    if (fetchError) throw fetchError;
    
    console.log(`✅ Updated fragebogen: ${id}`);
    res.json(updatedFragebogen);
  } catch (error: any) {
    console.error('Error updating fragebogen:');
    sendInternalError(res);
  }
});

/**
 * PUT /api/fragebogen/fragebogen/:id/archive
 * Archive or unarchive a fragebogen
 */
router.put('/fragebogen/:id/archive', requireAdmin, async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    const { archived } = req.body;
    const shouldArchive = archived ?? true;
    const nowIso = new Date().toISOString();
    
    const updates: any = {
      archived: shouldArchive,
      is_deleted: shouldArchive,
      deleted_at: shouldArchive ? nowIso : null
    };
    
    // If archiving, also set status to inactive
    if (shouldArchive) {
      updates.status = 'inactive';
    }
    
    const { data, error } = await freshClient
      .from('fb_fragebogen')
      .update(updates)
      .eq('id', id)
      .select(FB_FRAGEBOGEN_SELECT)
      .single();
    
    if (error) throw error;
    
    if (!data) {
      return res.status(404).json({ error: 'Fragebogen not found' });
    }
    
    console.log(`✅ ${shouldArchive ? 'Archived' : 'Unarchived'} fragebogen: ${id}`);
    res.json(data);
  } catch (error: any) {
    console.error('Error archiving fragebogen:');
    sendInternalError(res);
  }
});

/**
 * DELETE /api/fragebogen/fragebogen/:id
 * Soft delete (archive) a fragebogen
 */
router.delete('/fragebogen/:id', requireAdmin, async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    const nowIso = new Date().toISOString();
    
    const { data, error } = await freshClient
      .from('fb_fragebogen')
      .update({ archived: true, is_deleted: true, deleted_at: nowIso, status: 'inactive' })
      .eq('id', id)
      .select(FB_FRAGEBOGEN_SELECT)
      .single();
    
    if (error) throw error;
    
    if (!data) {
      return res.status(404).json({ error: 'Fragebogen not found' });
    }
    
    console.log(`✅ Deleted (archived) fragebogen: ${id}`);
    res.json({ success: true, data });
  } catch (error: any) {
    console.error('Error deleting fragebogen:');
    sendInternalError(res);
  }
});

/**
 * DELETE /api/fragebogen/fragebogen/:id/permanent
 * Permanently delete a fragebogen (keeps modules and questions intact).
 * Blocked if any completed responses exist.
 */
router.delete('/fragebogen/:id/permanent', requireAdmin, async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();

    // Guard: block if completed responses exist
    const { count: completedCount, error: ccError } = await freshClient
      .from('fb_responses')
      .select('id', { count: 'exact', head: true })
      .eq('fragebogen_id', id)
      .eq('status', 'completed');
    if (ccError) throw ccError;
    if ((completedCount ?? 0) > 0) {
      return res.status(409).json({
        error: 'Cannot permanently delete this Fragebogen because it has completed responses. Archive it instead.'
      });
    }
    
    // Delete fragebogen-module associations
    const { error: fmError } = await freshClient
      .from('fb_fragebogen_modules')
      .delete()
      .eq('fragebogen_id', id);
    
    if (fmError) throw fmError;
    
    // Delete fragebogen-market associations
    const { error: marketError } = await freshClient
      .from('fb_fragebogen_markets')
      .delete()
      .eq('fragebogen_id', id);
    
    if (marketError) throw marketError;
    
    // Delete any responses associated with this fragebogen
    // First get response IDs
    const { data: responses, error: respQueryError } = await freshClient
      .from('fb_responses')
      .select('id')
      .eq('fragebogen_id', id);
    
    if (respQueryError) throw respQueryError;
    
    if (responses && responses.length > 0) {
      const responseIds = responses.map(r => r.id);
      
      // Delete response answers
      const { error: ansError } = await freshClient
        .from('fb_response_answers')
        .delete()
        .in('response_id', responseIds);
      
      if (ansError) throw ansError;
      
      // Delete responses
      const { error: respError } = await freshClient
        .from('fb_responses')
        .delete()
        .eq('fragebogen_id', id);
      
      if (respError) throw respError;
    }
    
    // Delete the fragebogen itself
    const { error: fragebogenError } = await freshClient
      .from('fb_fragebogen')
      .delete()
      .eq('id', id);
    
    if (fragebogenError) throw fragebogenError;
    
    console.log(`✅ Permanently deleted fragebogen: ${id}`);
    res.json({ success: true });
  } catch (error: any) {
    console.error('Error permanently deleting fragebogen:');
    sendInternalError(res);
  }
});

/**
 * GET /api/fragebogen/fragebogen/stats/:id
 * Get response statistics for a fragebogen
 */
router.get('/fragebogen/stats/:id', requireAdminRead, async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    await refreshFragebogenStatuses(freshClient, req);
    
    const { data, error } = await freshClient
      .from('fb_fragebogen_overview')
      .select(FB_FRAGEBOGEN_OVERVIEW_SELECT)
      .eq('id', id)
      .single();
    
    if (error) throw error;
    
    if (!data) {
      return res.status(404).json({ error: 'Fragebogen not found' });
    }
    
    res.json(data);
  } catch (error: any) {
    console.error('Error fetching fragebogen stats:');
    sendInternalError(res);
  }
});

// ============================================================================
// RESPONSES API - /api/fragebogen/responses
// ============================================================================

/**
 * GET /api/fragebogen/responses/fragebogen/:fragebogenId
 * Get all responses for a fragebogen
 */
router.get('/responses/fragebogen/:fragebogenId', requireAdminRead, async (req: Request, res: Response) => {
  try {
    const { fragebogenId } = req.params;
    const freshClient = createFreshClient();
    const { status } = req.query;
    
    let query = freshClient
      .from('fb_responses')
      .select(`
        *,
        user:users (id, first_name, last_name),
        market:markets (id, name, chain)
      `)
      .eq('fragebogen_id', fragebogenId)
      .order('started_at', { ascending: false });
    
    if (status) {
      query = query.eq('status', status);
    }
    
    const { data, error } = await query;
    
    if (error) throw error;
    
    res.json(data);
  } catch (error: any) {
    console.error('Error fetching responses');
    sendInternalError(res);
  }
});

/**
 * GET /api/fragebogen/responses/completed-map
 * Return completed fragebogen ids for a GL+market tuple.
 */
router.get('/responses/completed-map', async (req: AuthRequest, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { gebietsleiter_id, market_id, fragebogen_ids } = req.query;
    const effectiveGlId = getFragebogenUserOwnerId(req, String(gebietsleiter_id || ''));

    if (!effectiveGlId || !market_id) {
      return res.status(400).json({
        error: 'gebietsleiter_id and market_id are required'
      });
    }

    let parsedFragebogenIds: string[] | null = null;
    if (typeof fragebogen_ids === 'string' && fragebogen_ids.trim()) {
      parsedFragebogenIds = fragebogen_ids
        .split(',')
        .map((v) => v.trim())
        .filter(Boolean);
    }

    let query = freshClient
      .from('fb_responses')
      .select('fragebogen_id')
      .eq('gebietsleiter_id', effectiveGlId)
      .eq('market_id', String(market_id))
      .eq('status', 'completed');

    if (parsedFragebogenIds && parsedFragebogenIds.length > 0) {
      query = query.in('fragebogen_id', parsedFragebogenIds);
    }

    const { data, error } = await query;
    if (error) throw error;

    const completedIds = Array.from(
      new Set((data || []).map((row: any) => row.fragebogen_id).filter(Boolean))
    );

    res.json({
      gebietsleiter_id: effectiveGlId,
      market_id: String(market_id),
      completed_fragebogen_ids: completedIds
    });
  } catch (error: any) {
    console.error('Error fetching completed response map');
    sendInternalError(res);
  }
});

/**
 * GET /api/fragebogen/responses/gl-history/:glId
 * Get all fragebogen response runs for a GL with ordered modules/questions, rules and answers.
 */
router.get('/responses/gl-history/:glId', requireSelfOrAdmin(req => req.params.glId), async (req: Request, res: Response) => {
  try {
    const { glId } = req.params;
    const requesterGlId = String(req.query.requester_gebietsleiter_id || '').trim();
    if (!glId) {
      return res.status(400).json({ error: 'glId is required' });
    }
    if (!requesterGlId) {
      return res.status(400).json({ error: 'requester_gebietsleiter_id is required' });
    }
    if (requesterGlId !== glId) {
      return res.status(403).json({ error: 'Forbidden: requester GL mismatch' });
    }

    const freshClient = createFreshClient();

    const responses: any[] = [];
    for (let offset = 0; ; offset += FRAGEBOGEN_STATUS_PAGE_SIZE) {
      const { data, error: responsesError } = await freshClient
        .from('fb_responses')
        .select(`
          id,
          fragebogen_id,
          gebietsleiter_id,
          market_id,
          status,
          started_at,
          completed_at,
          market:markets (id, name, chain, address, city),
          fragebogen:fb_fragebogen (id, name, description, start_date, end_date, status)
        `)
        .eq('gebietsleiter_id', glId)
        .order('started_at', { ascending: false })
        .order('id', { ascending: true })
        .range(offset, offset + FRAGEBOGEN_STATUS_PAGE_SIZE - 1);
      if (responsesError) throw responsesError;
      responses.push(...(data || []));
      if (!data || data.length < FRAGEBOGEN_STATUS_PAGE_SIZE) break;
    }
    if (responses.length === 0) {
      return res.json([]);
    }

    const fragebogenIds = Array.from(new Set(responses.map((r: any) => r.fragebogen_id).filter(Boolean)));
    const responseIds = responses.map((r: any) => r.id);

    const { data: fragebogenModules, error: fmError } = await freshClient
      .from('fb_fragebogen_modules')
      .select(`
        fragebogen_id,
        module_id,
        order_index,
        module:fb_modules (id, name, description)
      `)
      .in('fragebogen_id', fragebogenIds)
      .order('order_index', { ascending: true });
    if (fmError) throw fmError;

    const moduleIds = Array.from(new Set((fragebogenModules || []).map((row: any) => row.module_id).filter(Boolean)));

    const [moduleQuestionsResult, moduleRulesResult, distributionQuestionIdsByFragebogen] = await Promise.all([
      moduleIds.length > 0
        ? freshClient
            .from('fb_module_questions')
            .select(`
              module_id,
              question_id,
              order_index,
              required,
              local_id,
              question:fb_questions (
                id,
                type,
                question_text,
                instruction,
                options,
                likert_scale,
                matrix_config,
                numeric_constraints,
                slider_config,
                images
              )
            `)
            .in('module_id', moduleIds)
            .order('order_index', { ascending: true })
        : Promise.resolve({ data: [], error: null } as any),
      moduleIds.length > 0
        ? freshClient
            .from('fb_module_rules')
            .select('id, module_id, trigger_local_id, trigger_answer, operator, trigger_answer_max, action, target_local_ids')
            .in('module_id', moduleIds)
        : Promise.resolve({ data: [], error: null } as any),
      fetchDistributionQuestionIdsByFragebogen(freshClient, fragebogenIds)
    ]);

    if (moduleQuestionsResult.error) throw moduleQuestionsResult.error;
    if (moduleRulesResult.error) throw moduleRulesResult.error;

    // Every answer of every run, also past the 1000-row API cap. Each chunk holds
    // whole runs, so the per-run answer order (answered_at) stays as before.
    const answerChunks = await Promise.all(chunkIds(responseIds, GL_HISTORY_RESPONSE_CHUNK_SIZE).map(async (responseChunk) => {
      const rows: any[] = [];
      for (let offset = 0; ; offset += FRAGEBOGEN_STATUS_PAGE_SIZE) {
        const { data, error: answersError } = await freshClient
          .from('fb_response_answers')
          .select(`
            id,
            response_id,
            question_id,
            module_id,
            question_type,
            answer_kind,
            answer_text,
            answer_numeric,
            answer_boolean,
            answer_json,
            answer_file_url,
            answered_at,
            created_at,
            updated_at
          `)
          .in('response_id', responseChunk)
          .order('answered_at', { ascending: true })
          .order('id', { ascending: true })
          .range(offset, offset + FRAGEBOGEN_STATUS_PAGE_SIZE - 1);
        if (answersError) throw answersError;
        rows.push(...(data || []));
        if (!data || data.length < FRAGEBOGEN_STATUS_PAGE_SIZE) break;
      }
      return rows;
    }));
    const answers = answerChunks.flat();

    const questionsByModuleId = new Map<string, any[]>();
    (moduleQuestionsResult.data || []).forEach((row: any) => {
      const existing = questionsByModuleId.get(row.module_id) || [];
      existing.push({
        id: row.question_id,
        module_id: row.module_id,
        order_index: row.order_index,
        required: !!row.required,
        local_id: row.local_id,
        question: row.question
      });
      questionsByModuleId.set(row.module_id, existing);
    });

    const rulesByModuleId = new Map<string, any[]>();
    (moduleRulesResult.data || []).forEach((row: any) => {
      const existing = rulesByModuleId.get(row.module_id) || [];
      existing.push(row);
      rulesByModuleId.set(row.module_id, existing);
    });

    const modulesByFragebogenId = new Map<string, any[]>();
    (fragebogenModules || []).forEach((row: any) => {
      const existing = modulesByFragebogenId.get(row.fragebogen_id) || [];
      existing.push({
        id: row.module?.id || row.module_id,
        name: row.module?.name || 'Modul',
        description: row.module?.description || '',
        order_index: row.order_index,
        questions: (questionsByModuleId.get(row.module_id) || []).sort((a, b) => a.order_index - b.order_index),
        rules: rulesByModuleId.get(row.module_id) || []
      });
      modulesByFragebogenId.set(row.fragebogen_id, existing);
    });

    const answersByResponseId = new Map<string, any[]>();
    (answers || []).forEach((answer: any) => {
      const existing = answersByResponseId.get(answer.response_id) || [];
      existing.push(answer);
      answersByResponseId.set(answer.response_id, existing);
    });

    const payload = responses.map((response: any) => {
      const responseAnswers = answersByResponseId.get(response.id) || [];
      const distributionScore = response.status === 'completed'
        ? scoreFragebogenDistributionAnswers(
            responseAnswers,
            distributionQuestionIdsByFragebogen.get(response.fragebogen_id) || new Set<string>()
          )
        : toFragebogenDistributionScore();

      return {
        ...response,
        modules: (modulesByFragebogenId.get(response.fragebogen_id) || []).map((module: any) => ({
          ...module,
          questions: [...module.questions],
          rules: [...module.rules]
        })),
        answers: responseAnswers,
        distributionScore: distributionScore.percentage,
        distributionYes: distributionScore.yes,
        distributionTotal: distributionScore.total
      };
    });

    res.json(payload);
  } catch (error: any) {
    console.error('Error fetching GL response history');
    sendInternalError(res);
  }
});

/**
 * GET /api/fragebogen/responses/:id
 * Get a single response with all answers and resolved label context.
 */
router.get('/responses/:id', requireOwnedRowOrAdmin('fb_responses'), async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    
    const { data: response, error: responseError } = await freshClient
      .from('fb_responses')
      .select(`
        *,
        user:users (id, first_name, last_name),
        market:markets (id, name, chain)
      `)
      .eq('id', id)
      .single();
    
    if (responseError) throw responseError;
    if (!response) {
      return res.status(404).json({ error: 'Response not found' });
    }
    
    const { data: answers, error: answersError } = await freshClient
      .from('fb_response_answers')
      .select(`
        *,
        question:fb_questions (id, type, question_text, options, matrix_config, likert_scale)
      `)
      .eq('response_id', id)
      .order('answered_at', { ascending: true });
    
    if (answersError) throw answersError;

    // Enrich each answer with a human-readable display value resolved from current definitions
    const enrichedAnswers = (answers || []).map((a: any) => {
      let displayValue: any = null;
      const q = a.question;
      if (!q) return { ...a, display_value: null };

      switch (q.type) {
        case 'yesno':
          displayValue = a.answer_boolean === true ? 'Ja' : a.answer_boolean === false ? 'Nein' : null;
          break;
        case 'single_choice': {
          const opt = (q.options || []).find((o: any) => o.id === a.answer_text);
          displayValue = opt ? opt.label : a.answer_text;
          break;
        }
        case 'multiple_choice': {
          const ids: string[] = a.answer_json || [];
          displayValue = ids.map((id: string) => {
            const opt = (q.options || []).find((o: any) => o.id === id);
            return opt ? opt.label : id;
          });
          break;
        }
        case 'matrix': {
          const map: Record<string, string> = a.answer_json || {};
          displayValue = Object.entries(map).map(([rowId, colId]) => {
            const row = (q.matrix_config?.rows || []).find((r: any) => r.id === rowId);
            const col = (q.matrix_config?.columns || []).find((c: any) => c.id === colId);
            return `${row?.label ?? rowId}: ${col?.label ?? colId}`;
          });
          break;
        }
        case 'likert':
        case 'open_numeric':
        case 'slider':
          displayValue = a.answer_numeric;
          break;
        case 'open_text':
        case 'barcode_scanner':
          displayValue = a.answer_text;
          break;
        case 'photo_upload':
          displayValue = extractPhotoUrlsFromAnswer(a);
          break;
        default:
          displayValue = a.answer_text ?? a.answer_numeric ?? a.answer_json;
      }

      return { ...a, display_value: displayValue };
    });
    
    res.json({ ...response, answers: enrichedAnswers });
  } catch (error: any) {
    console.error('Error fetching response');
    sendInternalError(res);
  }
});

/**
 * POST /api/fragebogen/responses
 * Start a new response run for a GL at a market.
 * Multiple runs per (fragebogen, GL, market) are supported.
 * Compatibility: if a legacy DB still enforces unique_response, reuse/reopen existing.
 */
router.post('/responses', async (req: AuthRequest, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { fragebogen_id, gebietsleiter_id, market_id, zeiterfassung_submission_id } = req.body;
    const effectiveGlId = getFragebogenUserOwnerId(req, gebietsleiter_id);
    
    if (!fragebogen_id || !effectiveGlId || !market_id) {
      return res.status(400).json({ 
        error: 'fragebogen_id, gebietsleiter_id, and market_id are required' 
      });
    }

    const findExistingResponse = async () => {
      const { data: rows, error: lookupError } = await freshClient
        .from('fb_responses')
        .select(FB_RESPONSE_SELECT)
        .eq('fragebogen_id', fragebogen_id)
        .eq('gebietsleiter_id', effectiveGlId)
        .eq('market_id', market_id)
        .order('started_at', { ascending: false });

      if (lookupError) throw lookupError;

      const existingRows = rows || [];
      return {
        completed: existingRows.find((row: any) => row.status === 'completed') || null,
        inProgress: existingRows.find((row: any) => row.status === 'in_progress') || null,
      };
    };

    // Production still has the legacy unique_response constraint in some DBs.
    // Reuse an open run first so retries/resumes do not fail on duplicate insert.
    const existingBeforeInsert = await findExistingResponse();
    if (existingBeforeInsert.completed) {
      return res.status(409).json({
        error: 'Fragebogen already completed for this market by this GL'
      });
    }
    if (existingBeforeInsert.inProgress) {
      console.log('Reusing existing in-progress response run');
      return res.status(200).json(existingBeforeInsert.inProgress);
    }

    const { data: completedRows, error: completedLookupError } = await freshClient
      .from('fb_responses')
      .select('id')
      .eq('fragebogen_id', fragebogen_id)
      .eq('gebietsleiter_id', effectiveGlId)
      .eq('market_id', market_id)
      .eq('status', 'completed')
      .limit(1);
    if (completedLookupError) throw completedLookupError;
    if ((completedRows || []).length > 0) {
      return res.status(409).json({
        error: 'Fragebogen already completed for this market by this GL'
      });
    }

    // Prefer creating a new run when not already completed.
    const { data, error } = await freshClient
      .from('fb_responses')
      .insert({
        fragebogen_id,
        gebietsleiter_id: effectiveGlId,
        market_id,
        zeiterfassung_submission_id: zeiterfassung_submission_id || null,
        status: 'in_progress'
      })
      .select(FB_RESPONSE_SELECT)
      .single();
    
    if (error) {
      // Legacy compatibility path: some environments still have unique_response
      // on (fragebogen_id, gebietsleiter_id, market_id), which blocks inserts.
      if (error.code === '23505') {
        const existingAfterConflict = await findExistingResponse();
        if (existingAfterConflict.completed) {
          return res.status(409).json({
            error: 'Fragebogen already completed for this market by this GL'
          });
        }

        if (existingAfterConflict.inProgress) {
          console.log('Reusing duplicate-conflict in-progress response run');
          return res.status(200).json(existingAfterConflict.inProgress);
        }
      }
      throw error;
    }
    
    console.log('Started response run');
    res.status(201).json(data);
  } catch (error: any) {
    console.error('Error creating response:', {
      code: error?.code,
      message: error?.message,
      details: error?.details,
      hint: error?.hint,
    });
    sendInternalError(res);
  }
});

/**
 * PUT /api/fragebogen/responses/:id
 * Save/update answers for a response run. Validates each answer against the
 * authoritative question definition in the database before persisting.
 */
router.put('/responses/:id', requireOwnedRowOrAdmin('fb_responses'), async (req: AuthRequest, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    const { answers, requester_gebietsleiter_id } = req.body;
    const effectiveRequesterGlId = getFragebogenUserOwnerId(req, requester_gebietsleiter_id);
    
    if (!answers || !Array.isArray(answers)) {
      return res.status(400).json({ error: 'answers array is required' });
    }
    if (!effectiveRequesterGlId || typeof effectiveRequesterGlId !== 'string') {
      return res.status(400).json({ error: 'requester_gebietsleiter_id is required' });
    }

    // --- Guard: response must exist ---
    const { data: responseRow, error: responseFetchError } = await freshClient
      .from('fb_responses')
      .select('id, status, gebietsleiter_id')
      .eq('id', id)
      .maybeSingle();

    if (responseFetchError) throw responseFetchError;
    if (!responseRow) {
      return res.status(404).json({ error: 'Response not found' });
    }
    if (String(responseRow.gebietsleiter_id || '') !== effectiveRequesterGlId) {
      return res.status(403).json({ error: 'Forbidden: response does not belong to requester GL' });
    }

    const now = new Date().toISOString();

    for (const answer of answers) {
      const { question_id, module_id } = answer;

      if (!question_id || !module_id) {
        return res.status(400).json({ error: 'Each answer must have question_id and module_id' });
      }

      // --- Validate question belongs to module ---
      const { data: moduleQuestion, error: mqError } = await freshClient
        .from('fb_module_questions')
        .select('question_id')
        .eq('module_id', module_id)
        .eq('question_id', question_id)
        .maybeSingle();

      if (mqError) throw mqError;
      if (!moduleQuestion) {
        return res.status(400).json({
          error: `Question ${question_id} is not part of module ${module_id}`
        });
      }

      // Explicit clear request: remove/reset previously saved answer row.
      if (answer.clear === true) {
        const { error: deleteError } = await freshClient
          .from('fb_response_answers')
          .delete()
          .eq('response_id', id)
          .eq('question_id', question_id)
          .eq('module_id', module_id);
        if (deleteError) throw deleteError;
        continue;
      }

      // --- Fetch authoritative question definition ---
      const { data: questionDef, error: qError } = await freshClient
        .from('fb_questions')
        .select('id, type, options, matrix_config, likert_scale, numeric_constraints, slider_config')
        .eq('id', question_id)
        .single();

      if (qError || !questionDef) {
        return res.status(400).json({ error: `Question ${question_id} not found` });
      }

      // Use DB question_type — do not trust client-provided question_type
      const dbType: string = questionDef.type;

      // --- Per-type validation ---
      let kind: string;
      let text: any = null;
      let numeric: any = null;
      let boolVal: any = null;
      let json: any = null;
      let file: any = null;

      if (dbType === 'yesno') {
        if (typeof answer.answer_boolean !== 'boolean') {
          return res.status(400).json({ error: `Question ${question_id} (yesno) requires a boolean answer_boolean` });
        }
        kind = 'boolean';
        boolVal = answer.answer_boolean;

      } else if (dbType === 'likert') {
        const numVal = answer.answer_numeric;
        if (typeof numVal !== 'number' || isNaN(numVal)) {
          return res.status(400).json({ error: `Question ${question_id} (likert) requires a numeric answer_numeric` });
        }
        const scale = questionDef.likert_scale as { min?: number; max?: number } | null;
        if (scale?.min !== undefined && numVal < scale.min) {
          return res.status(400).json({ error: `Question ${question_id}: value ${numVal} below likert min ${scale.min}` });
        }
        if (scale?.max !== undefined && numVal > scale.max) {
          return res.status(400).json({ error: `Question ${question_id}: value ${numVal} above likert max ${scale.max}` });
        }
        kind = 'numeric';
        numeric = numVal;

      } else if (dbType === 'open_numeric') {
        const numVal = answer.answer_numeric;
        if (typeof numVal !== 'number' || isNaN(numVal)) {
          return res.status(400).json({ error: `Question ${question_id} (open_numeric) requires a numeric answer_numeric` });
        }
        const nc = questionDef.numeric_constraints as { min?: number; max?: number; decimals?: number } | null;
        if (nc?.min !== undefined && numVal < nc.min) {
          return res.status(400).json({ error: `Question ${question_id}: value ${numVal} below min ${nc.min}` });
        }
        if (nc?.max !== undefined && numVal > nc.max) {
          return res.status(400).json({ error: `Question ${question_id}: value ${numVal} above max ${nc.max}` });
        }
        if (nc?.decimals !== undefined && Number.isInteger(nc.decimals) && nc.decimals >= 0) {
          const scale = Math.pow(10, nc.decimals);
          const rounded = Math.round(numVal * scale) / scale;
          if (Math.abs(rounded - numVal) > 1e-9) {
            return res.status(400).json({ error: `Question ${question_id}: value ${numVal} exceeds allowed decimal places (${nc.decimals})` });
          }
        }
        kind = 'numeric';
        numeric = numVal;

      } else if (dbType === 'slider') {
        const numVal = answer.answer_numeric;
        if (typeof numVal !== 'number' || isNaN(numVal)) {
          return res.status(400).json({ error: `Question ${question_id} (slider) requires a numeric answer_numeric` });
        }
        const sc = questionDef.slider_config as { min?: number; max?: number; step?: number } | null;
        if (sc?.min !== undefined && numVal < sc.min) {
          return res.status(400).json({ error: `Question ${question_id}: slider value ${numVal} below min ${sc.min}` });
        }
        if (sc?.max !== undefined && numVal > sc.max) {
          return res.status(400).json({ error: `Question ${question_id}: slider value ${numVal} above max ${sc.max}` });
        }
        if (sc?.step !== undefined && sc.step > 0 && sc.min !== undefined) {
          const stepsFromMin = (numVal - sc.min) / sc.step;
          if (Math.abs(stepsFromMin - Math.round(stepsFromMin)) > 1e-9) {
            return res.status(400).json({ error: `Question ${question_id}: slider value ${numVal} is not aligned to step ${sc.step}` });
          }
        }
        kind = 'numeric';
        numeric = numVal;

      } else if (dbType === 'single_choice') {
        const val = answer.answer_text;
        if (!val || typeof val !== 'string') {
          return res.status(400).json({ error: `Question ${question_id} (single_choice) requires a string answer_text` });
        }
        const options = (questionDef.options ?? []) as { id: string; label: string }[];
        if (options.length > 0 && !options.some(o => o.id === val)) {
          return res.status(400).json({ error: `Question ${question_id}: option id '${val}' is not valid` });
        }
        kind = 'text';
        text = val;

      } else if (dbType === 'multiple_choice') {
        const vals = answer.answer_json;
        if (!Array.isArray(vals)) {
          return res.status(400).json({ error: `Question ${question_id} (multiple_choice) requires an array answer_json` });
        }
        if (vals.some((v: unknown) => typeof v !== 'string')) {
          return res.status(400).json({ error: `Question ${question_id} (multiple_choice) requires string[] option ids` });
        }
        const options = (questionDef.options ?? []) as { id: string; label: string }[];
        if (options.length > 0) {
          const validIds = new Set(options.map(o => o.id));
          const invalid = vals.filter((v: string) => !validIds.has(v));
          if (invalid.length > 0) {
            return res.status(400).json({ error: `Question ${question_id}: invalid option ids: ${invalid.join(', ')}` });
          }
        }
        kind = 'json';
        json = vals;

      } else if (dbType === 'matrix') {
        const val = answer.answer_json;
        if (!val || typeof val !== 'object' || Array.isArray(val)) {
          return res.status(400).json({ error: `Question ${question_id} (matrix) requires an object answer_json` });
        }
        const mc = questionDef.matrix_config as { rows?: { id: string }[]; columns?: { id: string }[] } | null;
        if (mc) {
          const validRows = new Set((mc.rows ?? []).map((r: { id: string }) => r.id));
          const validCols = new Set((mc.columns ?? []).map((c: { id: string }) => c.id));
          for (const [rowId, colId] of Object.entries(val)) {
            if (validRows.size > 0 && !validRows.has(rowId)) {
              return res.status(400).json({ error: `Question ${question_id}: invalid matrix row id '${rowId}'` });
            }
            if (validCols.size > 0 && !validCols.has(colId as string)) {
              return res.status(400).json({ error: `Question ${question_id}: invalid matrix column id '${colId}'` });
            }
          }
        }
        kind = 'json';
        json = val;

      } else if (dbType === 'photo_upload') {
        const providedJson = answer.answer_json;
        const providedFile = answer.answer_file_url;

        if (providedJson !== undefined && providedJson !== null && !Array.isArray(providedJson)) {
          return res.status(400).json({ error: `Question ${question_id} (photo_upload) answer_json must be an array when provided` });
        }
        if (Array.isArray(providedJson) && providedJson.some((entry: unknown) => typeof entry !== 'string' || entry.trim().length === 0)) {
          return res.status(400).json({ error: `Question ${question_id} (photo_upload) answer_json must contain only non-empty strings` });
        }

        const urlsFromJson = Array.isArray(providedJson)
          ? providedJson
              .map((entry: string) => entry.trim())
          : [];
        const urlsFromFile = typeof providedFile === 'string' && providedFile.trim().length > 0
          ? [providedFile.trim()]
          : [];
        const normalizedUrls = urlsFromJson.length > 0 ? urlsFromJson : urlsFromFile;

        if (normalizedUrls.length === 0) {
          return res.status(400).json({ error: `Question ${question_id} (photo_upload) requires answer_json string[] or answer_file_url` });
        }
        kind = 'file';
        json = normalizedUrls;
        file = normalizedUrls[0];

      } else {
        // open_text, barcode_scanner, fallback
        const val = answer.answer_text;
        if (val === undefined || val === null || val === '') {
          return res.status(400).json({ error: `Question ${question_id} (${dbType}) requires a non-empty answer_text` });
        }
        kind = 'text';
        text = String(val);
      }

      // --- Upsert the validated answer ---
      const { data: existing } = await freshClient
        .from('fb_response_answers')
        .select('id')
        .eq('response_id', id)
        .eq('question_id', question_id)
        .eq('module_id', module_id)
        .maybeSingle();
      
      if (existing) {
        const { error: updateError } = await freshClient
          .from('fb_response_answers')
          .update({
            question_type: dbType,
            answer_kind: kind,
            answer_text: text,
            answer_numeric: numeric,
            answer_boolean: boolVal,
            answer_json: json,
            answer_file_url: file,
            answered_at: now,
            updated_at: now
          })
          .eq('id', existing.id);
        if (updateError) throw updateError;
      } else {
        const { error: insertError } = await freshClient
          .from('fb_response_answers')
          .insert({
            response_id: id,
            question_id,
            module_id,
            question_type: dbType,
            answer_kind: kind,
            answer_text: text,
            answer_numeric: numeric,
            answer_boolean: boolVal,
            answer_json: json,
            answer_file_url: file,
            answered_at: now,
            created_at: now,
            updated_at: now
          });
        if (insertError) throw insertError;
      }
    }
    
    const { data: response } = await freshClient
      .from('fb_responses')
      .select(FB_RESPONSE_SELECT)
      .eq('id', id)
      .single();
    
    console.log(`Saved ${answers.length} answer(s) for response run`);
    res.json(response);
  } catch (error: any) {
    console.error('Error updating response');
    sendInternalError(res);
  }
});

/**
 * PUT /api/fragebogen/responses/:id/complete
 * Mark a response as completed
 */
router.put('/responses/:id/complete', requireOwnedRowOrAdmin('fb_responses'), async (req: AuthRequest, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    
    const { data, error } = await freshClient
      .from('fb_responses')
      .update({
        status: 'completed',
        completed_at: new Date().toISOString()
      })
      .eq('id', id)
      .select(FB_RESPONSE_SELECT)
      .single();
    
    if (error) throw error;
    
    if (!data) {
      return res.status(404).json({ error: 'Response not found' });
    }
    
    console.log('Completed response run');
    res.json(data);
  } catch (error: any) {
    console.error('Error completing response');
    sendInternalError(res);
  }
});

/**
 * DELETE /api/fragebogen/responses/:id
 * Delete an in-progress response run (and cascading answers).
 * Used when a market visit is explicitly aborted by the same GL.
 */
router.delete('/responses/:id', requireOwnedRowOrAdmin('fb_responses'), async (req: AuthRequest, res: Response) => {
  try {
    const { id } = req.params;
    const { requester_gebietsleiter_id } = req.body || {};
    const effectiveRequesterGlId = getFragebogenUserOwnerId(req, requester_gebietsleiter_id);
    const freshClient = createFreshClient();

    if (!effectiveRequesterGlId || typeof effectiveRequesterGlId !== 'string') {
      return res.status(400).json({ error: 'requester_gebietsleiter_id is required' });
    }

    const { data: responseRow, error: responseFetchError } = await freshClient
      .from('fb_responses')
      .select('id, status, gebietsleiter_id')
      .eq('id', id)
      .maybeSingle();

    if (responseFetchError) throw responseFetchError;
    if (!responseRow) {
      return res.status(404).json({ error: 'Response not found' });
    }

    if (String(responseRow.gebietsleiter_id || '') !== effectiveRequesterGlId) {
      return res.status(403).json({ error: 'Forbidden: response does not belong to requester GL' });
    }

    if (responseRow.status === 'completed') {
      return res.status(409).json({ error: 'Completed responses cannot be deleted' });
    }

    const { error: deleteError } = await freshClient
      .from('fb_responses')
      .delete()
      .eq('id', id);
    if (deleteError) throw deleteError;

    console.log('Deleted in-progress response run');
    res.json({ message: 'Deleted successfully', id });
  } catch (error: any) {
    console.error('Error deleting response');
    sendInternalError(res);
  }
});

/**
 * GET /api/fragebogen/responses/stats/fragebogen/:fragebogenId
 * Get detailed statistics for a fragebogen's responses
 */
router.get('/responses/stats/fragebogen/:fragebogenId', requireAdminRead, async (req: Request, res: Response) => {
  try {
    const { fragebogenId } = req.params;
    const freshClient = createFreshClient();
    
    // Get basic stats
    const { data: fragebogenStats, error: statsError } = await freshClient
      .from('fb_fragebogen_overview')
      .select(FB_FRAGEBOGEN_OVERVIEW_SELECT)
      .eq('id', fragebogenId)
      .single();
    
    if (statsError) throw statsError;
    
    // Get responses by market
    const { data: responsesByMarket, error: marketError } = await freshClient
      .from('fb_responses')
      .select(`
        market_id,
        market:markets (name, chain),
        status
      `)
      .eq('fragebogen_id', fragebogenId);
    
    if (marketError) throw marketError;
    
    // Aggregate by market
    const marketStats = (responsesByMarket || []).reduce((acc: any, r: any) => {
      const key = r.market_id;
      if (!acc[key]) {
        acc[key] = {
          market_id: r.market_id,
          market_name: r.market?.name,
          chain: r.market?.chain,
          total: 0,
          completed: 0
        };
      }
      acc[key].total++;
      if (r.status === 'completed') acc[key].completed++;
      return acc;
    }, {});
    
    res.json({
      ...fragebogenStats,
      markets: Object.values(marketStats)
    });
  } catch (error: any) {
    console.error('Error fetching response stats');
    sendInternalError(res);
  }
});

// ============================================================================
// ZEITERFASSUNG API - /api/fragebogen/zeiterfassung
// ============================================================================

/**
 * POST /api/fragebogen/zeiterfassung
 * Submit zeiterfassung (time tracking) data for a market visit
 */
type VisitTimeField = 'besuchszeit_von' | 'besuchszeit_bis' | 'fahrzeit_von' | 'fahrzeit_bis';

const visitTimeErrors: Record<VisitTimeField, { code: string; message: string }> = {
  besuchszeit_von: {
    code: 'MR-VISIT-TIME-START-001',
    message: 'Die Startzeit des Marktbesuchs ist ungültig. Bitte verwende das Format HH:MM.'
  },
  besuchszeit_bis: {
    code: 'MR-VISIT-TIME-END-001',
    message: 'Die Endzeit des Marktbesuchs ist ungültig. Bitte verwende das Format HH:MM.'
  },
  fahrzeit_von: {
    code: 'MR-VISIT-TRAVEL-START-001',
    message: 'Die Startzeit der Fahrzeit ist ungültig. Bitte verwende das Format HH:MM.'
  },
  fahrzeit_bis: {
    code: 'MR-VISIT-TRAVEL-END-001',
    message: 'Die Endzeit der Fahrzeit ist ungültig. Bitte verwende das Format HH:MM.'
  }
};

const validateVisitTimeFields = (
  res: Response,
  fields: ReadonlyArray<readonly [VisitTimeField, unknown]>
): boolean => {
  for (const [field, value] of fields) {
    if (value !== undefined && value !== null && value !== '' && !isValidTimeInput(value)) {
      const details = visitTimeErrors[field];
      sendCodedError(res, 400, details.code, details.message, field);
      return false;
    }
  }

  return true;
};

router.post('/zeiterfassung', async (req: AuthRequest, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const {
      response_id,
      fragebogen_id,
      gebietsleiter_id,
      market_id,
      fahrzeit_von,
      fahrzeit_bis,
      besuchszeit_von,
      besuchszeit_bis,
      distanz_km,
      kommentar,
      food_prozent
    } = req.body;
    const effectiveGlId = getFragebogenUserOwnerId(req, gebietsleiter_id);
    
    // Validate required fields
    if (!effectiveGlId || !market_id) {
      return sendCodedError(
        res,
        400,
        'MR-VISIT-CONTEXT-001',
        'Der Marktbesuch kann nicht gespeichert werden, weil Benutzer- oder Marktinformationen fehlen.'
      );
    }

    if (!validateVisitTimeFields(res, [
      ['besuchszeit_von', besuchszeit_von],
      ['besuchszeit_bis', besuchszeit_bis],
      ['fahrzeit_von', fahrzeit_von],
      ['fahrzeit_bis', fahrzeit_bis]
    ])) {
      return;
    }

    let effectiveFragebogenId = fragebogen_id || null;
    if (response_id) {
      const { data: responseRow, error: responseLookupError } = await freshClient
        .from('fb_responses')
        .select('id, fragebogen_id, gebietsleiter_id, market_id')
        .eq('id', response_id)
        .maybeSingle();

      if (responseLookupError) throw responseLookupError;
      if (!responseRow) {
        return sendCodedError(
          res,
          404,
          'MR-VISIT-RESPONSE-001',
          'Der zugehörige Fragebogen-Datensatz wurde nicht gefunden.'
        );
      }
      if (
        responseRow.gebietsleiter_id !== effectiveGlId ||
        responseRow.market_id !== market_id ||
        (fragebogen_id && responseRow.fragebogen_id !== fragebogen_id)
      ) {
        return sendCodedError(
          res,
          400,
          'MR-VISIT-CONTEXT-002',
          'Der Fragebogen-Datensatz passt nicht zu diesem Marktbesuch.'
        );
      }

      effectiveFragebogenId = responseRow.fragebogen_id || effectiveFragebogenId;
    }
    
    // Calculate time differences if both times are provided
    let fahrzeit_diff = null;
    if (fahrzeit_von && fahrzeit_bis) {
      // Parse times and calculate difference in interval format
      const von = fahrzeit_von.split(':');
      const bis = fahrzeit_bis.split(':');
      const vonMinutes = parseInt(von[0]) * 60 + parseInt(von[1]);
      const bisMinutes = parseInt(bis[0]) * 60 + parseInt(bis[1]);
      let diffMinutes = bisMinutes - vonMinutes;
      if (diffMinutes < 0) diffMinutes += 24 * 60; // Handle overnight
      
      const hours = Math.floor(diffMinutes / 60);
      const minutes = diffMinutes % 60;
      fahrzeit_diff = `${hours}:${minutes.toString().padStart(2, '0')}:00`;
    }
    
    let besuchszeit_diff = null;
    if (besuchszeit_von && besuchszeit_bis) {
      const von = besuchszeit_von.split(':');
      const bis = besuchszeit_bis.split(':');
      const vonMinutes = parseInt(von[0]) * 60 + parseInt(von[1]);
      const bisMinutes = parseInt(bis[0]) * 60 + parseInt(bis[1]);
      let diffMinutes = bisMinutes - vonMinutes;
      if (diffMinutes < 0) diffMinutes += 24 * 60;
      
      const hours = Math.floor(diffMinutes / 60);
      const minutes = diffMinutes % 60;
      besuchszeit_diff = `${hours}:${minutes.toString().padStart(2, '0')}:00`;
    }
    
    // Insert zeiterfassung data
    const { data, error } = await freshClient
      .from('fb_zeiterfassung_submissions')
      .insert({
        response_id: response_id || null,
        fragebogen_id: effectiveFragebogenId,
        gebietsleiter_id: effectiveGlId,
        market_id,
        fahrzeit_von: fahrzeit_von || null,
        fahrzeit_bis: fahrzeit_bis || null,
        fahrzeit_diff,
        besuchszeit_von: besuchszeit_von || null,
        besuchszeit_bis: besuchszeit_bis || null,
        besuchszeit_diff,
        distanz_km: distanz_km ? parseFloat(distanz_km) : null,
        kommentar: kommentar || null,
        food_prozent: food_prozent !== undefined ? parseInt(food_prozent) : null
      })
      .select(FB_ZEITERFASSUNG_SELECT)
      .single();
    
    if (error) throw error;
    
    console.log('Saved zeiterfassung submission');
    res.status(201).json(data);
  } catch (error: any) {
    console.error('Error saving zeiterfassung');
    sendInternalError(
      res,
      'Der Marktbesuch konnte wegen eines Serverfehlers nicht angelegt werden.',
      'MR-VISIT-CREATE-001'
    );
  }
});

/**
 * PATCH /api/fragebogen/zeiterfassung/:id
 * Update an existing zeiterfassung submission (partial update)
 */
router.patch('/zeiterfassung/:id', requireOwnedRowOrAdmin('fb_zeiterfassung_submissions'), async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    const {
      besuchszeit_von,
      besuchszeit_bis,
      fahrzeit_von,
      fahrzeit_bis,
      distanz_km,
      kommentar,
      food_prozent
    } = req.body;

    const updateData: Record<string, any> = {};
    const timeFields: ReadonlyArray<readonly [VisitTimeField, unknown]> = [
      ['besuchszeit_von', besuchszeit_von],
      ['besuchszeit_bis', besuchszeit_bis],
      ['fahrzeit_von', fahrzeit_von],
      ['fahrzeit_bis', fahrzeit_bis]
    ];

    if (!validateVisitTimeFields(res, timeFields)) {
      return;
    }

    if (besuchszeit_von !== undefined) updateData.besuchszeit_von = besuchszeit_von || null;
    if (besuchszeit_bis !== undefined) updateData.besuchszeit_bis = besuchszeit_bis || null;
    if (fahrzeit_von !== undefined) updateData.fahrzeit_von = fahrzeit_von || null;
    if (fahrzeit_bis !== undefined) updateData.fahrzeit_bis = fahrzeit_bis || null;
    if (distanz_km !== undefined) updateData.distanz_km = distanz_km ? parseFloat(distanz_km) : null;
    if (kommentar !== undefined) updateData.kommentar = kommentar || null;
    if (food_prozent !== undefined) updateData.food_prozent = food_prozent !== null ? parseInt(food_prozent) : null;

    // Recalculate diffs: need current row to merge with incoming partial data
    const { data: existing } = await freshClient
      .from('fb_zeiterfassung_submissions')
      .select('besuchszeit_von, besuchszeit_bis, fahrzeit_von, fahrzeit_bis')
      .eq('id', id)
      .single();

    if (!existing) {
      return sendCodedError(
        res,
        404,
        'MR-VISIT-NOT-FOUND-001',
        'Der zu aktualisierende Marktbesuch wurde nicht gefunden.'
      );
    }

    const finalBVon = besuchszeit_von !== undefined ? besuchszeit_von : existing.besuchszeit_von;
    const finalBBis = besuchszeit_bis !== undefined ? besuchszeit_bis : existing.besuchszeit_bis;
    const finalFVon = fahrzeit_von !== undefined ? fahrzeit_von : existing.fahrzeit_von;
    const finalFBis = fahrzeit_bis !== undefined ? fahrzeit_bis : existing.fahrzeit_bis;

    if (finalBVon && finalBBis) {
      const von = String(finalBVon).split(':');
      const bis = String(finalBBis).split(':');
      const vonMin = parseInt(von[0]) * 60 + parseInt(von[1]);
      const bisMin = parseInt(bis[0]) * 60 + parseInt(bis[1]);
      let diff = bisMin - vonMin;
      if (diff < 0) diff += 24 * 60;
      updateData.besuchszeit_diff = `${Math.floor(diff / 60)}:${(diff % 60).toString().padStart(2, '0')}:00`;
    }

    if (finalFVon && finalFBis) {
      const von = String(finalFVon).split(':');
      const bis = String(finalFBis).split(':');
      const vonMin = parseInt(von[0]) * 60 + parseInt(von[1]);
      const bisMin = parseInt(bis[0]) * 60 + parseInt(bis[1]);
      let diff = bisMin - vonMin;
      if (diff < 0) diff += 24 * 60;
      updateData.fahrzeit_diff = `${Math.floor(diff / 60)}:${(diff % 60).toString().padStart(2, '0')}:00`;
    }

    if (Object.keys(updateData).length === 0) {
      return res.status(400).json({ error: 'No fields to update' });
    }

    const { data, error } = await freshClient
      .from('fb_zeiterfassung_submissions')
      .update(updateData)
      .eq('id', id)
      .select(FB_ZEITERFASSUNG_SELECT)
      .single();

    if (error) throw error;

    console.log('Updated zeiterfassung submission');
    res.json(data);
  } catch (error: any) {
    console.error('Error updating zeiterfassung');
    sendInternalError(
      res,
      'Der Marktbesuch konnte wegen eines Serverfehlers nicht aktualisiert werden.',
      'MR-VISIT-UPDATE-001'
    );
  }
});

/**
 * DELETE /api/fragebogen/zeiterfassung/:id
 * Delete a zeiterfassung submission
 */
router.delete('/zeiterfassung/:id', requireOwnedRowOrAdmin('fb_zeiterfassung_submissions'), async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    
    const { error } = await freshClient
      .from('fb_zeiterfassung_submissions')
      .delete()
      .eq('id', id);
    
    if (error) throw error;
    
    console.log('Deleted zeiterfassung submission');
    res.json({ message: 'Deleted successfully', id });
  } catch (error: any) {
    console.error('Error deleting zeiterfassung');
    sendInternalError(res);
  }
});

/**
 * GET /api/fragebogen/zeiterfassung/gl/:glId
 * Get zeiterfassung submissions for a GL
 */
router.get('/zeiterfassung/gl/:glId', requireSelfOrAdmin(req => req.params.glId), async (req: Request, res: Response) => {
  try {
    const { glId } = req.params;
    const freshClient = createFreshClient();
    const { limit, offset } = req.query;
    const pageSize = 1000;
    const validInteger = (value: unknown, minimum: number) => typeof value === 'string'
      && /^\d+$/.test(value) && Number.isSafeInteger(Number(value)) && Number(value) >= minimum;
    if ((limit !== undefined && !validInteger(limit, 1))
      || (offset !== undefined && (!validInteger(offset, 0) || Number(offset) > Number.MAX_SAFE_INTEGER - pageSize))) {
      return res.status(400).json({ error: 'Limit und Offset müssen gültige ganze Zahlen sein.' });
    }

    // The history view needs every visit for its totals. PostgREST otherwise
    // silently caps this query at 1,000 rows, just like an oversized .limit().
    // Keep explicit pagination, including the existing offset-only size of 10.
    let remaining = limit !== undefined ? Number(limit) : offset !== undefined ? 10 : Infinity;
    let from = offset !== undefined ? Number(offset) : 0;
    const entries: any[] = [];
    while (remaining > 0) {
      const size = Math.min(pageSize, remaining);
      const { data, error } = await freshClient
        .from('fb_zeiterfassung_submissions')
        .select(`
          *,
          market:markets (id, name, chain, address, postal_code, city),
          fragebogen:fb_fragebogen (id, name)
        `)
        .eq('gebietsleiter_id', glId)
        .order('created_at', { ascending: false })
        .order('id', { ascending: false })
        .range(from, from + size - 1);
      if (error) throw error;
      const rows = data || [];
      entries.push(...rows);
      if (rows.length < size) break;
      from += rows.length;
      remaining -= rows.length;
    }

    res.json(entries);
  } catch (error: any) {
    console.error('Error fetching zeiterfassung');
    sendInternalError(res);
  }
});

/**
 * GET /api/fragebogen/zeiterfassung/admin
 * Get all zeiterfassung submissions grouped by date for admin view
 */
router.get('/zeiterfassung/admin', requireAdminRead, async (req: AuthRequest, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { start_date, end_date, gl_id } = req.query;
    // Jahresabschluss: closed years load only with ?archive=<id>.
    const archiveScope = await resolveArchiveScope(req, freshClient, { explicitRange: Boolean(start_date || end_date) });

    const PAGE_SIZE = 1000;
    let offset = 0;
    const allRows: any[] = [];

    while (true) {
      let pageQuery = freshClient
        .from('fb_zeiterfassung_submissions')
        .select(`
          *,
          gebietsleiter:users!gebietsleiter_id (id, first_name, last_name),
          market:markets (id, name, chain, address, postal_code, city)
        `)
        .order('created_at', { ascending: false })
        .order('id', { ascending: true });
      pageQuery = applyArchiveScope(pageQuery, archiveScope, 'created_at', 'timestamp');

      // Filter by date range if provided
      if (start_date) {
        pageQuery = pageQuery.gte('created_at', start_date);
      }
      if (end_date) {
        pageQuery = pageQuery.lte('created_at', end_date);
      }

      // Filter by GL if provided
      if (gl_id) {
        pageQuery = pageQuery.eq('gebietsleiter_id', gl_id);
      }

      const { data: pageRows, error } = await pageQuery.range(offset, offset + PAGE_SIZE - 1);
      if (error) throw error;

      const rows = pageRows || [];
      allRows.push(...rows);

      if (rows.length < PAGE_SIZE) break;
      offset += PAGE_SIZE;
    }

    res.json(allRows);
  } catch (error: any) {
    if (sendArchiveScopeError(res, error)) return;
    console.error('Error fetching admin zeiterfassung');
    sendInternalError(res);
  }
});

/**
 * GET /api/fragebogen/zeiterfassung/gl/:glId/date/:date
 * Get detailed zeiterfassung for a GL on a specific date with all related submissions
 */
router.get('/zeiterfassung/gl/:glId/date/:date', requireSelfOrAdmin(req => req.params.glId), async (req: Request, res: Response) => {
  try {
    const { glId, date } = req.params;
    const freshClient = createFreshClient();
    
    // Fetch day tracking record for this date to calculate Fahrzeit
    const { data: dayTracking } = await freshClient
      .from('fb_day_tracking')
      .select(FB_DAY_TRACKING_SELECT)
      .eq('gebietsleiter_id', glId)
      .eq('tracking_date', date)
      .single();
    
    // Fetch zeiterfassung entries for this GL on this date
    const { data: zeitEntries, error: zeitError } = await freshClient
      .from('fb_zeiterfassung_submissions')
      .select(`
        ${FB_ZEITERFASSUNG_SELECT},
        market:markets (id, name, chain, address, postal_code, city)
      `)
      .eq('gebietsleiter_id', glId)
      .gte('created_at', `${date}T00:00:00`)
      .lt('created_at', `${date}T23:59:59`)
      .order('created_at', { ascending: true });
    
    if (zeitError) throw zeitError;
    
    if (!zeitEntries || zeitEntries.length === 0) {
      return res.json([]);
    }
    
    // Calculate Fahrzeit on-the-fly for entries that don't have it
    if (dayTracking && dayTracking.day_start_time) {
      for (let i = 0; i < zeitEntries.length; i++) {
        const entry = zeitEntries[i];
        // Only calculate if not already calculated
        if (!entry.calculated_fahrzeit && !entry.fahrzeit_diff) {
          const visitStartTime = entry.market_start_time || entry.besuchszeit_von;
          
          if (dayTracking.vehicle_usage !== 'without_car' && i === 0 && !dayTracking.skipped_first_fahrzeit && visitStartTime && (!dayTracking.vehicle_start_time || visitStartTime.slice(0,5) >= dayTracking.vehicle_start_time.slice(0,5))) {
            // First visit: Fahrzeit from day start to visit start
            const { interval } = calculateTimeDiff(dayTracking.vehicle_start_time || dayTracking.day_start_time, visitStartTime);
            entry.calculated_fahrzeit = interval;
          } else if (dayTracking.vehicle_usage !== 'without_car' && i > 0 && visitStartTime && (!dayTracking.vehicle_start_time || visitStartTime.slice(0,5) >= dayTracking.vehicle_start_time.slice(0,5))) {
            // Subsequent visits: Fahrzeit from previous end to current start
            const prevEntry = zeitEntries[i - 1];
            const prevEndTime = prevEntry.market_end_time || prevEntry.besuchszeit_bis;
            if (prevEndTime) {
              const { interval } = calculateTimeDiff(prevEndTime, visitStartTime);
              entry.calculated_fahrzeit = interval;
            }
          }
        }
      }
    }
    
    // Get all market IDs from zeiterfassung entries
    const marketIds = [...new Set(zeitEntries.map(e => e.market_id))];
    
    // Fetch wellen_submissions (Vorbesteller) for all markets on this date, including wave goal_type
    const { data: wellenSubs, error: wellenError } = await freshClient
      .from('wellen_submissions')
      .select(WELLEN_SUBMISSION_FRAGEBOGEN_SELECT)
      .eq('gebietsleiter_id', glId)
      .in('market_id', marketIds)
      .gte('created_at', `${date}T00:00:00`)
      .lt('created_at', `${date}T23:59:59`);
    
    if (wellenError) throw wellenError;
    
    // Fetch vorverkauf_entries for all markets on this date
    const { data: vorverkaufEntries, error: vorverkaufError } = await freshClient
      .from('vorverkauf_entries')
      .select(VORVERKAUF_ENTRY_FRAGEBOGEN_SELECT)
      .eq('gebietsleiter_id', glId)
      .in('market_id', marketIds)
      .gte('created_at', `${date}T00:00:00`)
      .lt('created_at', `${date}T23:59:59`);
    
    if (vorverkaufError) throw vorverkaufError;
    
    // Enrich each zeiterfassung entry with submission data
    const enrichedEntries = zeitEntries.map(zeitEntry => {
      const marketId = zeitEntry.market_id;
      
      // Filter submissions for this market
      const marketWellenSubs = (wellenSubs || []).filter(s => s.market_id === marketId);
      const marketVorverkauf = (vorverkaufEntries || []).filter(e => 
        e.market_id === marketId && e.reason !== 'Produkttausch'
      );
      const marketProduktausch = (vorverkaufEntries || []).filter(e => 
        e.market_id === marketId && e.reason === 'Produkttausch'
      );
      
      // Separate value-based vs percentage-based submissions
      const valueSubs = marketWellenSubs.filter((s: any) => s.wellen?.goal_type === 'value');
      const nonValueSubs = marketWellenSubs.filter((s: any) => s.wellen?.goal_type !== 'value');
      
      const vorbestellerCount = marketWellenSubs.length;
      const vorbestellerValue = valueSubs.reduce((sum: number, s: any) => {
        const qty = s.quantity || 0;
        const value = s.value_per_unit || 0;
        return sum + (qty * value);
      }, 0);
      
      return {
        ...zeitEntry,
        submissions: {
          vorbesteller: {
            count: vorbestellerCount,
            valueCount: valueSubs.length,
            nonValueCount: nonValueSubs.length,
            totalValue: vorbestellerValue,
            items: marketWellenSubs
          },
          vorverkauf: {
            count: marketVorverkauf.length,
            items: marketVorverkauf
          },
          produkttausch: {
            count: marketProduktausch.length,
            items: marketProduktausch
          }
        }
      };
    });
    
    res.json(enrichedEntries);
  } catch (error: any) {
    console.error('Error fetching detailed zeiterfassung');
    sendInternalError(res);
  }
});

// ============================================================================
// DAY TRACKING ENDPOINTS
// ============================================================================
// ZUSATZ ZEITERFASSUNG ENDPOINTS
// ============================================================================

/**
 * POST /api/fragebogen/zusatz-zeiterfassung
 * Create one or more zusatz zeiterfassung entries
 */
router.post('/zusatz-zeiterfassung', async (req: AuthRequest, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { gebietsleiter_id, entries } = req.body;
    const effectiveGlId = req.user?.role === 'admin' ? gebietsleiter_id : getAuthenticatedGlId(req.user);

    if (!effectiveGlId || !entries || !Array.isArray(entries) || entries.length === 0) {
      return res.status(400).json({ error: 'gebietsleiter_id and entries array are required' });
    }
    
    const today = new Date().toISOString().split('T')[0];
    
    // Map entries to database format
    const dbEntries = entries.map((entry: any) => {
      // Calculate duration
      const [vonH, vonM] = entry.von.split(':').map(Number);
      const [bisH, bisM] = entry.bis.split(':').map(Number);
      let diffMinutes = (bisH * 60 + bisM) - (vonH * 60 + vonM);
      if (diffMinutes < 0) diffMinutes += 24 * 60;
      const diffHours = Math.floor(diffMinutes / 60);
      const diffMins = diffMinutes % 60;
      
      const dbEntry: any = {
        gebietsleiter_id: effectiveGlId,
        entry_date: entry.entryDate || today,
        reason: entry.reason,
        reason_label: entry.reasonLabel,
        zeit_von: entry.von,
        zeit_bis: entry.bis,
        zeit_diff: `${diffHours}:${diffMins.toString().padStart(2, '0')}:00`,
        kommentar: entry.kommentar || null,
        is_work_time_deduction: entry.reason === 'unterbrechung'
      };
      
      if (entry.market_id) {
        dbEntry.market_id = entry.market_id;
      }

      if (entry.schulungOrt) {
        dbEntry.schulung_ort = entry.schulungOrt;
      }
      
      return dbEntry;
    });
    
    const { data, error } = await freshClient
      .from('fb_zusatz_zeiterfassung')
      .insert(dbEntries)
      .select(FB_ZUSATZ_ZEITERFASSUNG_SELECT);
    
    if (error) throw error;
    
    // For sonderaufgabe/marktbesuch entries with market_id, also create a zeiterfassung submission (market visit)
    for (const entry of entries) {
      if ((entry.reason === 'sonderaufgabe' || entry.reason === 'marktbesuch') && entry.market_id) {
        const entryDateStr = entry.entryDate || today;

        // Calculate besuchszeit_diff
        const [vonH, vonM] = entry.von.split(':').map(Number);
        const [bisH, bisM] = entry.bis.split(':').map(Number);
        let diffMinutes = (bisH * 60 + bisM) - (vonH * 60 + vonM);
        if (diffMinutes < 0) diffMinutes += 24 * 60;
        const diffHours = Math.floor(diffMinutes / 60);
        const diffMins = diffMinutes % 60;

        const kommentarLabel = entry.reason === 'marktbesuch'
          ? (entry.kommentar ? `Marktbesuch (nachgetragen): ${entry.kommentar}` : 'Marktbesuch (nachgetragen)')
          : (entry.kommentar ? `Sonderaufgabe: ${entry.kommentar}` : 'Sonderaufgabe');
        
        // Insert zeiterfassung submission so it counts as a market visit
        const { error: zeitError } = await freshClient
          .from('fb_zeiterfassung_submissions')
          .insert({
            gebietsleiter_id: effectiveGlId,
            market_id: entry.market_id,
            besuchszeit_von: entry.von,
            besuchszeit_bis: entry.bis,
            besuchszeit_diff: `${diffHours}:${diffMins.toString().padStart(2, '0')}:00`,
            kommentar: kommentarLabel,
            market_start_time: entry.von,
            market_end_time: entry.bis,
            created_at: `${entryDateStr}T${entry.von}:00`
          });
        
        if (zeitError) {
          console.warn('Could not create zeiterfassung submission from zusatz entry');
        } else {
          console.log(`Created zeiterfassung submission for ${entry.reason}`);
        }
        
        // Increment market visit count
        const { data: market } = await freshClient
          .from('markets')
          .select('last_visit_date, current_visits')
          .eq('id', entry.market_id)
          .single();
        
        if (market && market.last_visit_date !== entryDateStr) {
          await freshClient
            .from('markets')
            .update({
              current_visits: (market.current_visits || 0) + 1,
              last_visit_date: entryDateStr
            })
            .eq('id', entry.market_id);
          console.log('Incremented visit count from zusatz zeiterfassung');
        }

        await freshClient
          .from('market_visits')
          .upsert({
            market_id: entry.market_id,
            gebietsleiter_id: effectiveGlId,
            visit_date: entryDateStr,
            source: 'zusatz'
          }, { onConflict: 'market_id,visit_date', ignoreDuplicates: true });
      }
    }
    
    console.log(`Created ${data.length} zusatz zeiterfassung entries`);
    res.json(data);
  } catch (error: any) {
    console.error('Error creating zusatz zeiterfassung');
    sendInternalError(res);
  }
});

/**
 * GET /api/fragebogen/zusatz-zeiterfassung/:glId
 * Get all zusatz zeiterfassung entries for a GL
 */
router.get('/zusatz-zeiterfassung/:glId', requireSelfOrAdmin(req => req.params.glId), async (req: Request, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { glId } = req.params;
    const { date, start_date, end_date } = req.query;

    // Supabase/PostgREST can cap rows per request (commonly 1000),
    // so fetch in pages to avoid silent truncation.
    const PAGE_SIZE = 1000;
    const entries: any[] = [];
    let offset = 0;

    while (true) {
      let pageQuery = freshClient
        .from('fb_zusatz_zeiterfassung')
        .select(FB_ZUSATZ_ZEITERFASSUNG_SELECT)
        .eq('gebietsleiter_id', glId)
        .order('created_at', { ascending: false });

      if (date) {
        pageQuery = pageQuery.eq('entry_date', date);
      } else if (start_date && end_date) {
        pageQuery = pageQuery.gte('entry_date', start_date).lte('entry_date', end_date);
      }

      const { data: pageRows, error } = await pageQuery.range(offset, offset + PAGE_SIZE - 1);
      if (error) throw error;

      const rows = pageRows || [];
      entries.push(...rows);
      if (rows.length < PAGE_SIZE) break;
      offset += PAGE_SIZE;
    }

    const marketIds = [...new Set(entries.filter(e => e.market_id).map(e => e.market_id))];
    let marketsMap: Record<string, any> = {};
    if (marketIds.length > 0) {
      const { data: markets } = await freshClient.from('markets').select('id, name, chain').in('id', marketIds);
      (markets || []).forEach((m: any) => { marketsMap[m.id] = m; });
    }
    
    const enriched = entries.map(e => ({
      ...e,
      market: e.market_id ? marketsMap[e.market_id] || null : null
    }));
    
    res.json(enriched);
  } catch (error: any) {
    console.error('Error getting zusatz zeiterfassung');
    sendInternalError(res);
  }
});

/**
 * GET /api/fragebogen/zusatz-zeiterfassung/all
 * Get all zusatz zeiterfassung entries (for admin)
 */
router.get('/zusatz-zeiterfassung-all', requireAdminRead, async (req: AuthRequest, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { start_date, end_date } = req.query;
    const archiveScope = await resolveArchiveScope(req, freshClient, { explicitRange: Boolean(start_date || end_date) });

    // Supabase/PostgREST can cap rows per request (commonly 1000),
    // so fetch in pages to avoid silent truncation.
    const PAGE_SIZE = 1000;
    const entries: any[] = [];
    let offset = 0;

    while (true) {
      let pageQuery = freshClient
        .from('fb_zusatz_zeiterfassung')
        .select(FB_ZUSATZ_ZEITERFASSUNG_SELECT)
        .order('created_at', { ascending: false })
        .order('id', { ascending: true });
      pageQuery = applyArchiveScope(pageQuery, archiveScope, 'entry_date', 'date');

      if (start_date) {
        pageQuery = pageQuery.gte('entry_date', start_date);
      }
      if (end_date) {
        pageQuery = pageQuery.lte('entry_date', end_date);
      }

      const { data: pageRows, error } = await pageQuery.range(offset, offset + PAGE_SIZE - 1);
      if (error) throw error;

      const rows = pageRows || [];
      entries.push(...rows);
      if (rows.length < PAGE_SIZE) break;
      offset += PAGE_SIZE;
    }

    const marketIds = [...new Set(entries.filter(e => e.market_id).map(e => e.market_id))];
    let marketsMap: Record<string, any> = {};
    if (marketIds.length > 0) {
      const { data: markets } = await freshClient.from('markets').select('id, name, chain').in('id', marketIds);
      (markets || []).forEach((m: any) => { marketsMap[m.id] = m; });
    }
    
    const enriched = entries.map(e => ({
      ...e,
      market: e.market_id ? marketsMap[e.market_id] || null : null
    }));
    
    console.log(`✅ Fetched ${enriched.length} zusatz zeiterfassung entries`);
    res.json(enriched);
  } catch (error: any) {
    if (sendArchiveScopeError(res, error)) return;
    console.error('Error getting all zusatz zeiterfassung');
    sendInternalError(res);
  }
});

/**
 * PATCH /api/fragebogen/zusatz-zeiterfassung/:id
 * Update an existing zusatz zeiterfassung entry (partial update)
 */
router.patch('/zusatz-zeiterfassung/:id', requireOwnedRowOrAdmin('fb_zusatz_zeiterfassung'), async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    const { zeit_von, zeit_bis, kommentar, schulung_ort } = req.body;

    const updateData: Record<string, any> = {};
    if (zeit_von !== undefined) updateData.zeit_von = zeit_von || null;
    if (zeit_bis !== undefined) updateData.zeit_bis = zeit_bis || null;
    if (kommentar !== undefined) updateData.kommentar = kommentar;
    if (schulung_ort !== undefined) updateData.schulung_ort = schulung_ort || null;

    if (Object.keys(updateData).length === 0) {
      return res.status(400).json({ error: 'No fields to update' });
    }

    const { data: existing } = await freshClient
      .from('fb_zusatz_zeiterfassung')
      .select('zeit_von, zeit_bis')
      .eq('id', id)
      .single();

    if (!existing) {
      return res.status(404).json({ error: 'Entry not found' });
    }

    const finalVon = zeit_von !== undefined ? zeit_von : existing.zeit_von;
    const finalBis = zeit_bis !== undefined ? zeit_bis : existing.zeit_bis;

    if (finalVon && finalBis) {
      const von = String(finalVon).split(':');
      const bis = String(finalBis).split(':');
      const vonMin = parseInt(von[0]) * 60 + parseInt(von[1]);
      const bisMin = parseInt(bis[0]) * 60 + parseInt(bis[1]);
      let diff = bisMin - vonMin;
      if (diff < 0) diff += 24 * 60;
      updateData.zeit_diff = `${Math.floor(diff / 60)}:${(diff % 60).toString().padStart(2, '0')}:00`;
    }

    const { data, error } = await freshClient
      .from('fb_zusatz_zeiterfassung')
      .update(updateData)
      .eq('id', id)
      .select(FB_ZUSATZ_ZEITERFASSUNG_SELECT)
      .single();

    if (error) throw error;

    console.log('Updated zusatz zeiterfassung');
    res.json(data);
  } catch (error: any) {
    console.error('Error updating zusatz zeiterfassung');
    sendInternalError(res);
  }
});

/**
 * DELETE /api/fragebogen/zusatz-zeiterfassung/:id
 * Delete a zusatz zeiterfassung entry
 */
router.delete('/zusatz-zeiterfassung/:id', requireOwnedRowOrAdmin('fb_zusatz_zeiterfassung'), async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();

    const { error } = await freshClient
      .from('fb_zusatz_zeiterfassung')
      .delete()
      .eq('id', id);

    if (error) throw error;

    console.log('Deleted zusatz zeiterfassung');
    res.json({ message: 'Deleted successfully', id });
  } catch (error: any) {
    console.error('Error deleting zusatz zeiterfassung');
    sendInternalError(res);
  }
});

// ============================================================================
// DAY TRACKING ENDPOINTS
// ============================================================================

// Helper: Calculate time difference in minutes
const calculateTimeDiff = (startTime: string, endTime: string): { interval: string; minutes: number } => {
  const [startH, startM] = startTime.split(':').map(Number);
  const [endH, endM] = endTime.split(':').map(Number);
  
  let startMinutes = startH * 60 + startM;
  let endMinutes = endH * 60 + endM;
  
  // Handle overnight (add 24 hours if negative)
  if (endMinutes < startMinutes) {
    endMinutes += 24 * 60;
  }
  
  const diffMinutes = endMinutes - startMinutes;
  const hours = Math.floor(diffMinutes / 60);
  const minutes = diffMinutes % 60;
  
  return {
    interval: `${hours}:${minutes.toString().padStart(2, '0')}:00`,
    minutes: diffMinutes
  };
};

function isValidTimeInput(value: unknown): boolean {
  if (typeof value !== 'string') return false;
  const trimmed = value.trim();
  const match = trimmed.match(/^(\d{1,2}):(\d{2})(?::(\d{2}))?$/);
  if (!match) return false;

  const hours = Number(match[1]);
  const minutes = Number(match[2]);
  const seconds = match[3] !== undefined ? Number(match[3]) : 0;

  return (
    Number.isInteger(hours) &&
    Number.isInteger(minutes) &&
    Number.isInteger(seconds) &&
    hours >= 0 &&
    hours <= 23 &&
    minutes >= 0 &&
    minutes <= 59 &&
    seconds >= 0 &&
    seconds <= 59
  );
}

// Helper: Get current time as HH:MM string
const getCurrentTimeString = (): string => {
  const now = new Date();
  return `${now.getHours().toString().padStart(2, '0')}:${now.getMinutes().toString().padStart(2, '0')}`;
};

const hasKmStandInput = (value: unknown): boolean =>
  value !== undefined && value !== null && String(value).trim() !== '';

const parseKmStandInput = (value: unknown): number | null => {
  if (!hasKmStandInput(value)) return null;

  let normalized = String(value).trim().replace(/\s/g, '');
  if (normalized.includes(',') && normalized.includes('.')) {
    normalized = normalized.replace(/\./g, '').replace(',', '.');
  } else if (/^\d{1,3}(\.\d{3})+$/.test(normalized)) {
    normalized = normalized.replace(/\./g, '');
  } else {
    normalized = normalized.replace(',', '.');
  }

  const parsed = Number(normalized);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : null;
};

const normalizeExistingKm = (value: unknown): number | null => {
  if (value === undefined || value === null || value === '') return null;
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : null;
};

const DAY_TRACKING_ENFORCEMENT_START = '2026-07-07T00:00:00.000Z';

const findPendingActiveDay = async (
  freshClient: ReturnType<typeof createFreshClient>,
  glId: string,
  beforeDate: string
) => {
  const { data, error } = await freshClient
    .from('fb_day_tracking')
    .select(FB_DAY_TRACKING_SELECT)
    .eq('gebietsleiter_id', glId)
    .eq('status', 'active')
    .lt('tracking_date', beforeDate)
    .gte('created_at', DAY_TRACKING_ENFORCEMENT_START)
    .order('tracking_date', { ascending: true })
    .limit(1)
    .maybeSingle();

  if (error) throw error;
  return data;
};

// GET ALL DAY TRACKING (for admin)
router.get('/day-tracking-all', requireAdminRead, async (req: AuthRequest, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { start_date, end_date } = req.query;
    const archiveScope = await resolveArchiveScope(req, freshClient, { explicitRange: Boolean(start_date || end_date) });
    // Read in pages: PostgREST caps a single response (commonly 1000 rows).
    const PAGE_SIZE = 1000;
    const rows: any[] = [];
    for (let offset = 0; ; offset += PAGE_SIZE) {
      let pageQuery = freshClient
        .from('fb_day_tracking')
        .select('gebietsleiter_id, tracking_date, day_start_time, day_end_time, skipped_first_fahrzeit, km_stand_start, km_stand_end, vehicle_usage, vehicle_start_time, status, updated_at')
        .order('tracking_date', { ascending: false })
        .order('id', { ascending: true });
      pageQuery = applyArchiveScope(pageQuery, archiveScope, 'tracking_date', 'date');
      if (typeof start_date === 'string' && start_date) pageQuery = pageQuery.gte('tracking_date', start_date);
      if (typeof end_date === 'string' && end_date) pageQuery = pageQuery.lte('tracking_date', end_date);
      const { data, error } = await pageQuery.range(offset, offset + PAGE_SIZE - 1);
      if (error) throw error;
      rows.push(...(data || []));
      if (!data || data.length < PAGE_SIZE) break;
    }
    res.json(rows);
  } catch (error: any) {
    if (sendArchiveScopeError(res, error)) return;
    console.error('Error getting all day tracking');
    sendInternalError(res);
  }
});

// START DAY - Create or update day tracking record
router.post('/day-tracking/start', requireSelfOrAdmin(req => req.body.gebietsleiter_id), async (req: AuthRequest, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { gebietsleiter_id, skip_fahrzeit, start_time, km_stand_start, vehicle_usage = 'undecided' } = req.body;
    if (!isVehicleUsage(vehicle_usage)) return res.status(400).json({ error: 'Autonutzung ist ungültig.' });
    const effectiveGlId = req.user?.role === 'admin' ? gebietsleiter_id : getAuthenticatedGlId(req.user);
    
    if (!effectiveGlId) {
      return res.status(400).json({ error: 'gebietsleiter_id is required' });
    }
    
    const today = new Date().toISOString().split('T')[0];
    const dayStartTime = start_time || getCurrentTimeString();
    if (!isValidTimeInput(dayStartTime)) {
      return res.status(400).json({ error: 'start_time is invalid', code: 'INVALID_START_TIME' });
    }

    const pendingDay = await findPendingActiveDay(freshClient, effectiveGlId, today);
    if (pendingDay) {
      return res.status(409).json({
        error: `Bitte schliesse zuerst den offenen Tag vom ${pendingDay.tracking_date} ab.`,
        code: 'PENDING_DAY_CLOSURE',
        dayTracking: pendingDay
      });
    }

    const hasStartKm = hasKmStandInput(km_stand_start);
    const parsedStartKm = parseKmStandInput(km_stand_start);
    if (hasStartKm && parsedStartKm === null) {
      return res.status(400).json({ error: 'km_stand_start is invalid', code: 'INVALID_KM_START' });
    }
    
    // Check if a record already exists for today
    const { data: existing } = await freshClient
      .from('fb_day_tracking')
      .select(FB_DAY_TRACKING_SELECT)
      .eq('gebietsleiter_id', effectiveGlId)
      .eq('tracking_date', today)
      .single();
    
    if (existing) {
      return res.status(400).json({ error: 'Day tracking already started for today' });
    }
    
    const upsertData: Record<string, any> = {
      gebietsleiter_id: effectiveGlId,
      tracking_date: today,
      day_start_time: dayStartTime,
      skipped_first_fahrzeit: skip_fahrzeit || false,
      status: 'active',
      markets_visited: 0,
      vehicle_usage,
      vehicle_start_time: vehicle_usage === 'with_car' ? dayStartTime : null,
      vehicle_usage_confirmed_at: vehicle_usage === 'undecided' ? null : new Date().toISOString(),
      vehicle_usage_confirmed_by: vehicle_usage === 'undecided' ? null : req.user!.id,
      km_stand_start_deferred: vehicle_usage !== 'without_car' && !hasStartKm
    };
    if (parsedStartKm !== null) {
      upsertData.km_stand_start = parsedStartKm;
      upsertData.km_stand_start_deferred = false;
    }
    
    // Create or update day tracking record
    const { data, error } = await freshClient
      .from('fb_day_tracking')
      .insert(upsertData)
      .select(FB_DAY_TRACKING_SELECT)
      .single();
    
    if (error) throw error;
    
    console.log(`Day tracking started at ${dayStartTime}`);
    res.json(data);
  } catch (error: any) {
    console.error('Error starting day tracking');
    sendInternalError(res);
  }
});

// UPDATE DAY TRACKING TIMES - Edit day_start_time or day_end_time
router.patch('/day-tracking/update-times', requireSelfOrAdmin(req => req.body.gebietsleiter_id), async (req: AuthRequest, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { gebietsleiter_id, date, day_start_time, day_end_time, km_stand_start, km_stand_end } = req.body;
    const effectiveGlId = req.user?.role === 'admin' ? gebietsleiter_id : getAuthenticatedGlId(req.user);
    
    if (!effectiveGlId || !date) {
      return res.status(400).json({ error: 'gebietsleiter_id and date are required' });
    }

    if (day_start_time !== undefined && !isValidTimeInput(day_start_time)) {
      return res.status(400).json({ error: 'day_start_time is invalid', code: 'INVALID_START_TIME' });
    }
    if (day_end_time !== undefined && !isValidTimeInput(day_end_time)) {
      return res.status(400).json({ error: 'day_end_time is invalid', code: 'INVALID_END_TIME' });
    }

    const { data: existing, error: fetchError } = await freshClient
      .from('fb_day_tracking')
      .select(FB_DAY_TRACKING_SELECT)
      .eq('gebietsleiter_id', effectiveGlId)
      .eq('tracking_date', date)
      .maybeSingle();

    if (fetchError) throw fetchError;
    if (!existing) {
      return res.status(404).json({ error: 'No day tracking found for date' });
    }

    const hasStartKm = hasKmStandInput(km_stand_start);
    const hasEndKm = hasKmStandInput(km_stand_end);
    const parsedStartKm = parseKmStandInput(km_stand_start);
    const parsedEndKm = parseKmStandInput(km_stand_end);

    if (hasStartKm && parsedStartKm === null) {
      return res.status(400).json({ error: 'km_stand_start is invalid', code: 'INVALID_KM_START' });
    }
    if (hasEndKm && parsedEndKm === null) {
      return res.status(400).json({ error: 'km_stand_end is invalid', code: 'INVALID_KM_END' });
    }

    const nextStartKm = hasStartKm ? parsedStartKm : normalizeExistingKm(existing.km_stand_start);
    const nextEndKm = hasEndKm ? parsedEndKm : normalizeExistingKm(existing.km_stand_end);

    const kmRequired = await dayRequiresKm(freshClient, effectiveGlId, date, existing);
    if (kmRequired && day_start_time !== undefined && nextStartKm === null) {
      return res.status(400).json({
        error: 'Bitte gib den KM-Stand zur Startzeit ein.',
        code: 'KM_START_REQUIRED'
      });
    }
    if (kmRequired && day_end_time !== undefined && nextEndKm === null) {
      return res.status(400).json({
        error: 'Bitte gib den KM-Stand zur Endzeit ein.',
        code: 'KM_END_REQUIRED'
      });
    }
    if (nextStartKm !== null && nextEndKm !== null && nextEndKm < nextStartKm) {
      return res.status(400).json({
        error: 'Der End-KM-Stand darf nicht kleiner als der Start-KM-Stand sein.',
        code: 'KM_END_BEFORE_START'
      });
    }
    
    // Build update object with only provided fields
    const updateData: Record<string, any> = {};
    if (day_start_time !== undefined) updateData.day_start_time = day_start_time;
    if (day_end_time !== undefined) updateData.day_end_time = day_end_time;
    if (hasStartKm && parsedStartKm !== null) {
      updateData.km_stand_start = parsedStartKm;
      updateData.km_stand_start_deferred = false;
    }
    if (hasEndKm && parsedEndKm !== null) updateData.km_stand_end = parsedEndKm;
    
    if (Object.keys(updateData).length === 0) {
      return res.status(400).json({ error: 'No fields to update' });
    }
    
    const { data, error } = await freshClient
      .from('fb_day_tracking')
      .update(updateData)
      .eq('gebietsleiter_id', effectiveGlId)
      .eq('tracking_date', date)
      .select(FB_DAY_TRACKING_SELECT)
      .single();
    
    if (error) throw error;
    
    console.log(`Day tracking times updated on ${date}`);
    res.json(data);
  } catch (error: any) {
    console.error('Error updating day tracking times');
    sendInternalError(res);
  }
});

// UPDATE KM STAND START - Update km_stand_start on an active day record
router.patch('/day-tracking/update-km-start', requireSelfOrAdmin(req => req.body.gebietsleiter_id), async (req: AuthRequest, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { gebietsleiter_id, km_stand_start } = req.body;
    const effectiveGlId = req.user?.role === 'admin' ? gebietsleiter_id : getAuthenticatedGlId(req.user);

    if (!effectiveGlId || km_stand_start === undefined || km_stand_start === '') {
      return res.status(400).json({ error: 'gebietsleiter_id and km_stand_start are required' });
    }

    const today = new Date().toISOString().split('T')[0];
    const parsedStartKm = parseKmStandInput(km_stand_start);
    if (parsedStartKm === null) {
      return res.status(400).json({ error: 'km_stand_start is invalid', code: 'INVALID_KM_START' });
    }

    const { data: existing, error: fetchError } = await freshClient
      .from('fb_day_tracking')
      .select(FB_DAY_TRACKING_SELECT)
      .eq('gebietsleiter_id', effectiveGlId)
      .eq('tracking_date', today)
      .maybeSingle();

    if (fetchError) throw fetchError;
    if (!existing) {
      return res.status(404).json({ error: 'No day tracking found for today' });
    }

    const existingEndKm = normalizeExistingKm(existing.km_stand_end);
    if (existingEndKm !== null && existingEndKm < parsedStartKm) {
      return res.status(400).json({
        error: 'Der End-KM-Stand darf nicht kleiner als der Start-KM-Stand sein.',
        code: 'KM_END_BEFORE_START'
      });
    }

    const { data, error } = await freshClient
      .from('fb_day_tracking')
      .update({ km_stand_start: parsedStartKm, km_stand_start_deferred: false })
      .eq('gebietsleiter_id', effectiveGlId)
      .eq('tracking_date', today)
      .select(FB_DAY_TRACKING_SELECT)
      .single();

    if (error) throw error;

    console.log(`km_stand_start updated on ${today}`);
    res.json(data);
  } catch (error: any) {
    console.error('Error updating km_stand_start');
    sendInternalError(res);
  }
});

// UPDATE KM STAND BY DATE - Update km_stand_start or km_stand_end for any specific date
router.patch('/day-tracking/update-km', requireSelfOrAdmin(req => req.body.gebietsleiter_id), async (req: AuthRequest, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { gebietsleiter_id, date, km_stand_start, km_stand_end } = req.body;
    const effectiveGlId = req.user?.role === 'admin' ? gebietsleiter_id : getAuthenticatedGlId(req.user);

    if (!effectiveGlId || !date) {
      return res.status(400).json({ error: 'gebietsleiter_id and date are required' });
    }

    const { data: existing, error: fetchError } = await freshClient
      .from('fb_day_tracking')
      .select(FB_DAY_TRACKING_SELECT)
      .eq('gebietsleiter_id', effectiveGlId)
      .eq('tracking_date', date)
      .maybeSingle();

    if (fetchError) throw fetchError;
    if (!existing) {
      return res.status(404).json({ error: 'No day tracking found for date' });
    }

    const updateData: Record<string, any> = {};
    const hasStartKm = hasKmStandInput(km_stand_start);
    const hasEndKm = hasKmStandInput(km_stand_end);
    const parsedStartKm = parseKmStandInput(km_stand_start);
    const parsedEndKm = parseKmStandInput(km_stand_end);

    if (hasStartKm && parsedStartKm === null) {
      return res.status(400).json({ error: 'km_stand_start is invalid', code: 'INVALID_KM_START' });
    }
    if (hasEndKm && parsedEndKm === null) {
      return res.status(400).json({ error: 'km_stand_end is invalid', code: 'INVALID_KM_END' });
    }

    if (hasStartKm && parsedStartKm !== null) {
      updateData.km_stand_start = parsedStartKm;
      updateData.km_stand_start_deferred = false;
    }
    if (hasEndKm && parsedEndKm !== null) {
      updateData.km_stand_end = parsedEndKm;
    }

    if (Object.keys(updateData).length === 0) {
      return res.status(400).json({ error: 'No KM fields to update' });
    }

    const nextStartKm = hasStartKm ? parsedStartKm : normalizeExistingKm(existing.km_stand_start);
    const nextEndKm = hasEndKm ? parsedEndKm : normalizeExistingKm(existing.km_stand_end);
    if (nextStartKm !== null && nextEndKm !== null && nextEndKm < nextStartKm) {
      return res.status(400).json({
        error: 'Der End-KM-Stand darf nicht kleiner als der Start-KM-Stand sein.',
        code: 'KM_END_BEFORE_START'
      });
    }

    const { data, error } = await freshClient
      .from('fb_day_tracking')
      .update(updateData)
      .eq('gebietsleiter_id', effectiveGlId)
      .eq('tracking_date', date)
      .select(FB_DAY_TRACKING_SELECT)
      .single();

    if (error) throw error;

    console.log(`KM Stand updated on ${date}`);
    res.json(data);
  } catch (error: any) {
    console.error('Error updating KM Stand');
    sendInternalError(res);
  }
});

// END DAY - Complete day tracking and calculate totals
router.post('/day-tracking/end', requireSelfOrAdmin(req => req.body.gebietsleiter_id), async (req: AuthRequest, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { gebietsleiter_id, end_time, force_close, km_stand_start, km_stand_end, tracking_date, date } = req.body;
    const effectiveGlId = req.user?.role === 'admin' ? gebietsleiter_id : getAuthenticatedGlId(req.user);
    
    if (!effectiveGlId || !end_time) {
      return res.status(400).json({ error: 'gebietsleiter_id and end_time are required' });
    }

    if (!isValidTimeInput(end_time)) {
      return res.status(400).json({ error: 'end_time is invalid', code: 'INVALID_END_TIME' });
    }
    
    const today = new Date().toISOString().split('T')[0];
    const targetDate = tracking_date || date || today;
    const hasStartKm = hasKmStandInput(km_stand_start);
    const parsedStartKm = parseKmStandInput(km_stand_start);
    const parsedEndKm = parseKmStandInput(km_stand_end);

    if (hasStartKm && parsedStartKm === null) {
      return res.status(400).json({ error: 'km_stand_start is invalid', code: 'INVALID_KM_START' });
    }
    if (hasKmStandInput(km_stand_end) && parsedEndKm === null) {
      return res.status(400).json({ error: 'km_stand_end is invalid', code: 'INVALID_KM_END' });
    }
    
    // Get current day tracking record
    const { data: dayTracking, error: fetchError } = await freshClient
      .from('fb_day_tracking')
      .select(FB_DAY_TRACKING_SELECT)
      .eq('gebietsleiter_id', effectiveGlId)
      .eq('tracking_date', targetDate)
      .eq('status', 'active')
      .maybeSingle();
    
    if (fetchError || !dayTracking) {
      if (fetchError) throw fetchError;
      return res.status(404).json({ error: 'No active day tracking found for date' });
    }

    if (!dayTracking.day_start_time) {
      return res.status(400).json({ error: 'day_start_time is missing', code: 'DAY_START_TIME_REQUIRED' });
    }

    const kmRequired = await dayRequiresKm(freshClient, effectiveGlId, targetDate, dayTracking);
    if (kmRequired && parsedEndKm === null) {
      return res.status(400).json({
        error: 'Bitte gib den KM-Stand bei Tagesende ein.', code: 'KM_END_REQUIRED'
      });
    }
    const existingStartKm = normalizeExistingKm(dayTracking.km_stand_start);
    const finalStartKm = existingStartKm !== null ? existingStartKm : parsedStartKm;
    if (kmRequired && finalStartKm === null) {
      return res.status(400).json({
        error: 'Bitte trage zuerst den Start-KM-Stand nach.',
        code: 'KM_START_REQUIRED'
      });
    }
    if (parsedEndKm !== null && finalStartKm !== null && parsedEndKm < finalStartKm) {
      return res.status(400).json({
        error: 'Der End-KM-Stand darf nicht kleiner als der Start-KM-Stand sein.',
        code: 'KM_END_BEFORE_START'
      });
    }
    
    // Get all market visits for the selected day to calculate totals
    const { data: visits, error: visitsError } = await freshClient
      .from('fb_zeiterfassung_submissions')
      .select(FB_ZEITERFASSUNG_SELECT)
      .eq('gebietsleiter_id', effectiveGlId)
      .gte('created_at', `${targetDate}T00:00:00`)
      .lt('created_at', `${targetDate}T23:59:59`)
      .order('created_at', { ascending: true });
    
    if (visitsError) throw visitsError;

    // Get all Unterbrechung entries for the selected day
    const { data: unterbrechungen, error: unterbrechungenError } = await freshClient
      .from('fb_zusatz_zeiterfassung')
      .select(FB_ZUSATZ_ZEITERFASSUNG_SELECT)
      .eq('gebietsleiter_id', effectiveGlId)
      .eq('entry_date', targetDate)
      .eq('reason', 'unterbrechung');

    if (unterbrechungenError) throw unterbrechungenError;

    // Load all zusatz entries for the selected day to detect homeoffice-as-last-action
    const { data: allZusatzToday, error: zusatzError } = await freshClient
      .from('fb_zusatz_zeiterfassung')
      .select('reason, zeit_bis')
      .eq('gebietsleiter_id', effectiveGlId)
      .eq('entry_date', targetDate);
    
    if (zusatzError) throw zusatzError;

    // Calculate totals
    let totalFahrzeitMinutes = 0;
    let totalBesuchszeitMinutes = 0;
    let totalUnterbrechungMinutes = 0;
    
    // Calculate Fahrzeit for each visit
    // Use besuchszeit_von/bis as they contain the actual visit times
    for (let i = 0; i < (visits?.length || 0); i++) {
      const visit = visits![i];
      const visitStartTime = visit.market_start_time || visit.besuchszeit_von;
      const visitEndTime = visit.market_end_time || visit.besuchszeit_bis;
      
      // Calculate Fahrzeit
      if (dayTracking.vehicle_usage !== 'without_car' && i === 0 && !dayTracking.skipped_first_fahrzeit && visitStartTime && (!dayTracking.vehicle_start_time || visitStartTime.slice(0,5) >= dayTracking.vehicle_start_time.slice(0,5))) {
        // First visit: Fahrzeit from day start to market start
        const { minutes } = calculateTimeDiff(dayTracking.vehicle_start_time || dayTracking.day_start_time, visitStartTime);
        totalFahrzeitMinutes += minutes;
        
        // Update the visit with calculated fahrzeit
        await freshClient
          .from('fb_zeiterfassung_submissions')
          .update({ calculated_fahrzeit: `${Math.floor(minutes / 60)}:${(minutes % 60).toString().padStart(2, '0')}:00` })
          .eq('id', visit.id);
      } else if (dayTracking.vehicle_usage !== 'without_car' && i > 0 && visitStartTime && (!dayTracking.vehicle_start_time || visitStartTime.slice(0,5) >= dayTracking.vehicle_start_time.slice(0,5))) {
        // Subsequent visits: Fahrzeit from previous end to current start
        const prevVisitEndTime = visits![i - 1].market_end_time || visits![i - 1].besuchszeit_bis;
        if (prevVisitEndTime) {
          const { minutes } = calculateTimeDiff(dayTracking.vehicle_start_time && prevVisitEndTime.slice(0,5) < dayTracking.vehicle_start_time.slice(0,5) ? dayTracking.vehicle_start_time : prevVisitEndTime, visitStartTime);
          totalFahrzeitMinutes += minutes;
          
          await freshClient
            .from('fb_zeiterfassung_submissions')
            .update({ calculated_fahrzeit: `${Math.floor(minutes / 60)}:${(minutes % 60).toString().padStart(2, '0')}:00` })
            .eq('id', visit.id);
        }
      }
      
      // Add Besuchszeit
      if (visit.besuchszeit_diff) {
        const parts = visit.besuchszeit_diff.split(':');
        totalBesuchszeitMinutes += parseInt(parts[0]) * 60 + parseInt(parts[1]);
      }
    }

    // --- Homeoffice last-action check ---
    // Build a list of all actions (market + zusatz) by their end time to find the final one
    const allActions: { endTime: string; isHomeoffice: boolean }[] = [];
    for (const v of (visits || [])) {
      const endTime = v.market_end_time || v.besuchszeit_bis;
      if (endTime) allActions.push({ endTime: endTime.substring(0, 5), isHomeoffice: false });
    }
    for (const z of (allZusatzToday || [])) {
      if (z.zeit_bis) allActions.push({ endTime: z.zeit_bis.substring(0, 5), isHomeoffice: (z.reason || '').toLowerCase() === 'homeoffice' });
    }
    allActions.sort((a, b) => a.endTime.localeCompare(b.endTime));
    const lastAction = allActions.length > 0 ? allActions[allActions.length - 1] : null;
    const lastIsHomeoffice = lastAction?.isHomeoffice === true;
    const effectiveEndTime = lastIsHomeoffice ? lastAction!.endTime : end_time;

    // Calculate Heimfahrt (last visit end to day end) — skipped when last action is homeoffice
    if (dayTracking.vehicle_usage !== 'without_car' && !lastIsHomeoffice && visits && visits.length > 0) {
      const lastVisit = visits[visits.length - 1];
      const lastVisitEndTime = lastVisit.market_end_time || lastVisit.besuchszeit_bis;
      if (lastVisitEndTime && (!dayTracking.vehicle_start_time || end_time.slice(0,5) >= dayTracking.vehicle_start_time.slice(0,5))) {
        const { minutes } = calculateTimeDiff(dayTracking.vehicle_start_time && lastVisitEndTime.slice(0,5) < dayTracking.vehicle_start_time.slice(0,5) ? dayTracking.vehicle_start_time : lastVisitEndTime, end_time);
        totalFahrzeitMinutes += minutes;
      }
    }
    
    // Calculate total Unterbrechung time
    for (const u of (unterbrechungen || [])) {
      if (u.zeit_diff) {
        const parts = u.zeit_diff.split(':');
        totalUnterbrechungMinutes += parseInt(parts[0]) * 60 + parseInt(parts[1]);
      }
    }
    
    // Calculate total Arbeitszeit:
    // When last action is homeoffice, cap at homeoffice end (no phantom Heimfahrt time)
    const { minutes: totalDayMinutes } = calculateTimeDiff(dayTracking.day_start_time, effectiveEndTime);
    const totalArbeitszeitMinutes = Math.max(0, totalDayMinutes - totalUnterbrechungMinutes);
    
    // Format intervals
    const formatInterval = (mins: number) => {
      const h = Math.floor(mins / 60);
      const m = mins % 60;
      return `${h}:${m.toString().padStart(2, '0')}:00`;
    };
    
    // Update day tracking record
    const { data, error } = await freshClient
      .from('fb_day_tracking')
      .update({
        day_end_time: end_time,
        // Older clients may close an undecided Homeoffice-only day. Persist the
        // server-verified exemption during that explicit close, so DB guards agree.
        ...(!kmRequired && dayTracking.vehicle_usage === 'undecided' ? {
          vehicle_usage: 'without_car',
          vehicle_usage_version: dayTracking.vehicle_usage_version + 1,
          vehicle_usage_confirmed_at: new Date().toISOString(),
          vehicle_usage_confirmed_by: req.user!.id
        } : {}),
        total_fahrzeit: formatInterval(totalFahrzeitMinutes),
        total_besuchszeit: formatInterval(totalBesuchszeitMinutes),
        total_unterbrechung: formatInterval(totalUnterbrechungMinutes),
        total_arbeitszeit: formatInterval(totalArbeitszeitMinutes),
        markets_visited: visits?.length || 0,
        status: force_close ? 'force_closed' : 'completed',
        km_stand_start: finalStartKm,
        km_stand_start_deferred: false,
        km_stand_end: parsedEndKm ?? normalizeExistingKm(dayTracking.km_stand_end)
      })
      .eq('id', dayTracking.id)
      .eq('updated_at', dayTracking.updated_at)
      .eq('vehicle_usage_version', dayTracking.vehicle_usage_version)
      .eq('status', 'active')
      .select(FB_DAY_TRACKING_SELECT)
      .maybeSingle();
    if (!data && !error) return res.status(409).json({ error: 'Der Tag wurde inzwischen geändert. Bitte neu laden.' });
    
    if (error) throw error;
    
    console.log(`Day tracking ended at ${end_time}`);
    res.json(data);
  } catch (error: any) {
    console.error('Error ending day tracking');
    sendInternalError(res);
  }
});

// GET OLDEST ACTIVE DAY BEFORE TODAY - used to force clean closure before starting a newer day
router.get('/day-tracking/pending-closure/:glId', requireSelfOrAdmin(req => req.params.glId), async (req: Request, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { glId } = req.params;
    const beforeDate = (req.query.beforeDate as string) || new Date().toISOString().split('T')[0];

    const pendingDay = await findPendingActiveDay(freshClient, glId, beforeDate);
    if (!pendingDay) {
      return res.status(404).json({ error: 'No pending day closure found' });
    }

    res.json(pendingDay);
  } catch (error: any) {
    console.error('Error getting pending day closure');
    sendInternalError(res);
  }
});

// GET DAY TRACKING STATUS
router.get('/day-tracking/status/:glId', requireSelfOrAdmin(req => req.params.glId), async (req: Request, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { glId } = req.params;
    const date = (req.query.date as string) || new Date().toISOString().split('T')[0];
    
    const { data, error } = await freshClient
      .from('fb_day_tracking')
      .select(FB_DAY_TRACKING_SELECT)
      .eq('gebietsleiter_id', glId)
      .eq('tracking_date', date)
      .single();
    
    if (error && error.code !== 'PGRST116') { // PGRST116 = no rows returned
      throw error;
    }
    
    if (!data) {
      return res.status(404).json({ error: 'No day tracking found' });
    }
    
    res.json(data);
  } catch (error: any) {
    console.error('Error getting day tracking status');
    sendInternalError(res);
  }
});

// GET MARKET VISITS FOR DAY
router.get('/day-tracking/:glId/:date/visits', requireSelfOrAdmin(req => req.params.glId), async (req: Request, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { glId, date } = req.params;
    
    const { data, error } = await freshClient
      .from('fb_zeiterfassung_submissions')
      .select(`
        id,
        market_id,
        market_start_time,
        market_end_time,
        besuchszeit_von,
        besuchszeit_bis,
        besuchszeit_diff,
        calculated_fahrzeit,
        visit_order,
        created_at,
        market:markets(id, name)
      `)
      .eq('gebietsleiter_id', glId)
      .gte('created_at', `${date}T00:00:00`)
      .lt('created_at', `${date}T23:59:59`)
      .order('created_at', { ascending: true });
    
    if (error) throw error;
    
    const visits = (data || []).map(v => ({
      ...v,
      market_name: (v.market as any)?.name || 'Unknown'
    }));
    
    res.json(visits);
  } catch (error: any) {
    console.error('Error getting market visits');
    sendInternalError(res);
  }
});

// GET DAY SUMMARY
router.get('/day-tracking/:glId/:date/summary', requireSelfOrAdmin(req => req.params.glId), async (req: Request, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { glId, date } = req.params;
    
    // Get day tracking record
    const { data: dayTracking, error: dayTrackingError } = await freshClient
      .from('fb_day_tracking')
      .select(FB_DAY_TRACKING_SELECT)
      .eq('gebietsleiter_id', glId)
      .eq('tracking_date', date)
      .single();
    
    if (dayTrackingError && dayTrackingError.code !== 'PGRST116') throw dayTrackingError;

    // Get market visits
    const { data: visits } = await freshClient
      .from('fb_zeiterfassung_submissions')
      .select(`
        id,
        market_id,
        market_start_time,
        market_end_time,
        besuchszeit_von,
        besuchszeit_bis,
        besuchszeit_diff,
        calculated_fahrzeit,
        visit_order,
        created_at,
        market:markets(id, name)
      `)
      .eq('gebietsleiter_id', glId)
      .gte('created_at', `${date}T00:00:00`)
      .lt('created_at', `${date}T23:59:59`)
      .order('created_at', { ascending: true });
    
    const marketVisits = (visits || []).map((v: any) => ({
      ...v,
      market_name: (v.market as any)?.name || 'Unknown'
    }));

    const { data: zusatzEntries, error: zusatzEntriesError } = await freshClient
      .from('fb_zusatz_zeiterfassung')
      .select('id, entry_date, reason, reason_label, zeit_von, zeit_bis, created_at')
      .eq('gebietsleiter_id', glId)
      .eq('entry_date', date);
    if (zusatzEntriesError) throw zusatzEntriesError;

    const lastEntryCandidates: Array<{ source: string; label: string; time: string | null; date: string; sortTime: string }> = [];
    for (const visit of marketVisits) {
      const time = visit.market_end_time || visit.besuchszeit_bis || visit.market_start_time || visit.besuchszeit_von || null;
      if (time) {
        lastEntryCandidates.push({
          source: 'market',
          label: visit.market_name || 'Marktbesuch',
          time,
          date,
          sortTime: String(time)
        });
      }
    }

    for (const entry of (zusatzEntries || [])) {
      const time = entry.zeit_bis || entry.zeit_von || null;
      if (time) {
        lastEntryCandidates.push({
          source: 'zusatz',
          label: entry.reason_label || entry.reason || 'Zusatz-Zeiterfassung',
          time,
          date: entry.entry_date || date,
          sortTime: String(time)
        });
      }
    }

    lastEntryCandidates.sort((a, b) => a.sortTime.localeCompare(b.sortTime));
    const latestEntry = lastEntryCandidates[lastEntryCandidates.length - 1];
    const lastEntry = latestEntry ? {
      source: latestEntry.source,
      label: latestEntry.label,
      time: latestEntry.time,
      date: latestEntry.date
    } : (dayTracking?.day_start_time ? {
      source: 'day_start',
      label: 'Tag gestartet',
      time: dayTracking.day_start_time,
      date
    } : null);

    const kmRequired = await dayRequiresKm(freshClient, glId, date, dayTracking);
    const summary = {
      kmRequired,
      dayTracking,
      marketVisits,
      lastEntry,
      totalFahrzeit: dayTracking?.total_fahrzeit || '0:00:00',
      totalBesuchszeit: dayTracking?.total_besuchszeit || '0:00:00',
      totalUnterbrechung: dayTracking?.total_unterbrechung || '0:00:00',
      totalArbeitszeit: dayTracking?.total_arbeitszeit || '0:00:00',
      marketsVisited: dayTracking?.markets_visited || visits?.length || 0
    };
    
    res.json(summary);
  } catch (error: any) {
    console.error('Error getting day summary');
    sendInternalError(res);
  }
});

// RECORD MARKET START - Called when GL starts a market visit
router.post('/day-tracking/market-start', requireSelfOrAdmin(req => req.body.gebietsleiter_id), async (req: AuthRequest, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { gebietsleiter_id, market_id, start_time } = req.body;
    const effectiveGlId = req.user?.role === 'admin' ? gebietsleiter_id : getAuthenticatedGlId(req.user);
    
    if (!effectiveGlId || !market_id) {
      return res.status(400).json({ error: 'gebietsleiter_id and market_id are required' });
    }
    
    const today = new Date().toISOString().split('T')[0];
    const marketStartTime = start_time || getCurrentTimeString();
    
    // Get day tracking to check if day is started
    const { data: dayTracking, error: dayTrackingError } = await freshClient
      .from('fb_day_tracking')
      .select(FB_DAY_TRACKING_SELECT)
      .eq('gebietsleiter_id', effectiveGlId)
      .eq('tracking_date', today)
      .eq('status', 'active')
      .single();
    
    if (!dayTracking) {
      return res.status(400).json({ error: 'Day tracking not started. Please start your day first.' });
    }
    
    // Get previous visits to calculate visit order
    const { data: previousVisits } = await freshClient
      .from('fb_zeiterfassung_submissions')
      .select('id, market_end_time, besuchszeit_bis, visit_order')
      .eq('gebietsleiter_id', effectiveGlId)
      .gte('created_at', `${today}T00:00:00`)
      .lt('created_at', `${today}T23:59:59`)
      .order('created_at', { ascending: true });
    
    const visitOrder = (previousVisits?.length || 0) + 1;
    
    // Calculate Fahrzeit
    let calculatedFahrzeit: string | null = null;
    
    if (visitOrder === 1 && !dayTracking.skipped_first_fahrzeit) {
      // First visit: Fahrzeit from day start to market start
      const { interval } = calculateTimeDiff(dayTracking.day_start_time, marketStartTime);
      calculatedFahrzeit = interval;
    } else if (visitOrder > 1 && previousVisits && previousVisits.length > 0) {
      // Subsequent visits: Fahrzeit from previous end to current start
      const lastVisit = previousVisits[previousVisits.length - 1];
      const lastVisitEndTime = lastVisit.market_end_time || lastVisit.besuchszeit_bis;
      if (lastVisitEndTime) {
        const { interval } = calculateTimeDiff(lastVisitEndTime, marketStartTime);
        calculatedFahrzeit = interval;
      }
    }
    
    res.json({
      visit_order: visitOrder,
      calculated_fahrzeit: calculatedFahrzeit,
      market_start_time: marketStartTime
    });
  } catch (error: any) {
    console.error('Error recording market start');
    sendInternalError(res);
  }
});


// ============================================================================
// FRAGEBOGEN EXCEL EXPORT
// GET /api/fragebogen/fragebogen/:id/export.xlsx
// Generates a multi-sheet Excel workbook:
//   - One sheet per GL with market-block layout
//   - One "Auswertung" sheet with question-level averages
// ============================================================================

// ---- Helper: resolve a typed answer to a human-readable string ----
function resolveAnswerDisplay(answer: any, question: any): string {
  if (!answer) return '—';

  const type: string = question?.type || answer.question_type || '';
  const options: { id: string; label: string }[] = question?.options ?? [];
  const mc = question?.matrix_config ?? null;
  const likertScale = question?.likert_scale ?? null;
  const sliderCfg = question?.slider_config ?? null;

  switch (type) {
    case 'yesno':
      if (answer.answer_boolean === true) return 'Ja';
      if (answer.answer_boolean === false) return 'Nein';
      return '—';

    case 'single_choice': {
      const val = answer.answer_text;
      if (!val) return '—';
      const opt = options.find(o => o.id === val);
      return opt ? opt.label : `[Unbekannt: ${val}]`;
    }

    case 'multiple_choice': {
      const vals: string[] = answer.answer_json ?? [];
      if (!Array.isArray(vals) || vals.length === 0) return '—';
      return vals.map(v => {
        const opt = options.find(o => o.id === v);
        return opt ? opt.label : `[Unbekannt: ${v}]`;
      }).join(', ');
    }

    case 'likert': {
      const n = answer.answer_numeric;
      if (n === null || n === undefined) return '—';
      const parts = [`${n}`];
      if (likertScale?.min !== undefined && likertScale?.max !== undefined) {
        parts.push(`(${likertScale.min}–${likertScale.max})`);
      }
      if (n === likertScale?.min && likertScale?.minLabel) parts.push(`— ${likertScale.minLabel}`);
      if (n === likertScale?.max && likertScale?.maxLabel) parts.push(`— ${likertScale.maxLabel}`);
      return parts.join(' ');
    }

    case 'open_numeric': {
      const n = answer.answer_numeric;
      if (n === null || n === undefined) return '—';
      return String(n);
    }

    case 'slider': {
      const n = answer.answer_numeric;
      if (n === null || n === undefined) return '—';
      const unit = sliderCfg?.unit ?? '';
      return unit ? `${n} ${unit}` : `${n}`;
    }

    case 'open_text':
      return answer.answer_text?.trim() || '—';

    case 'barcode_scanner':
      return answer.answer_text || '—';

    case 'photo_upload':
      {
        const urls = extractPhotoUrlsFromAnswer(answer);
        return urls.length > 0 ? urls.join('\n') : '—';
      }

    case 'matrix': {
      const val = answer.answer_json;
      if (!val || typeof val !== 'object' || Array.isArray(val)) return '—';
      const rows: { id: string; label: string }[] = mc?.rows ?? [];
      const cols: { id: string; label: string }[] = mc?.columns ?? [];
      return Object.entries(val).map(([rowId, colId]) => {
        const rowLabel = rows.find(r => r.id === rowId)?.label ?? `[Zeile: ${rowId}]`;
        const colLabel = cols.find(c => c.id === colId as string)?.label ?? `[Spalte: ${colId}]`;
        return `${rowLabel} → ${colLabel}`;
      }).join('\n') || '—';
    }

    default:
      return answer.answer_text ?? answer.answer_numeric ?? (answer.answer_boolean != null ? String(answer.answer_boolean) : '—');
  }
}

// ---- Helper: question type German label ----
function typeLabel(type: string): string {
  const map: Record<string, string> = {
    single_choice: 'Einfachauswahl',
    multiple_choice: 'Mehrfachauswahl',
    yesno: 'Ja/Nein',
    likert: 'Likert-Skala',
    open_numeric: 'Numerisch',
    slider: 'Slider',
    open_text: 'Freitext',
    barcode_scanner: 'Barcode',
    photo_upload: 'Foto-Upload',
    matrix: 'Matrix',
  };
  return map[type] ?? type;
}

// ---- Style helpers ----
function applyHeaderStyle(row: ExcelJS.Row, bgArgb = 'FF1E3A5F') {
  row.eachCell(cell => {
    cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: bgArgb } };
    cell.font = { bold: true, color: { argb: 'FFFFFFFF' }, size: 11 };
    cell.alignment = { vertical: 'middle', wrapText: true };
    cell.border = {
      bottom: { style: 'medium', color: { argb: 'FFB0B8C4' } }
    };
  });
}

function applySectionHeader(row: ExcelJS.Row) {
  row.eachCell(cell => {
    cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFD6E4F7' } };
    cell.font = { bold: true, size: 10, color: { argb: 'FF1E3A5F' } };
    cell.alignment = { vertical: 'middle' };
    cell.border = { bottom: { style: 'thin', color: { argb: 'FFA0B4CA' } } };
  });
}

function applySubHeader(row: ExcelJS.Row) {
  row.eachCell(cell => {
    cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFEDF4FF' } };
    cell.font = { bold: true, size: 9, italic: true, color: { argb: 'FF2C5F8A' } };
    cell.alignment = { vertical: 'middle' };
  });
}

function applyDataRow(row: ExcelJS.Row, zebra: boolean) {
  row.eachCell(cell => {
    cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: zebra ? 'FFF7FAFF' : 'FFFFFFFF' } };
    cell.font = { size: 10 };
    cell.alignment = { vertical: 'top', wrapText: true };
    cell.border = { bottom: { style: 'hair', color: { argb: 'FFD0D7E2' } } };
  });
}

function applyAverageHeader(row: ExcelJS.Row) {
  row.eachCell(cell => {
    cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FF0F2C4A' } };
    cell.font = { bold: true, color: { argb: 'FFFFFFFF' }, size: 11 };
    cell.alignment = { vertical: 'middle', horizontal: 'center', wrapText: true };
  });
}

function applyGroupRow(row: ExcelJS.Row) {
  row.eachCell(cell => {
    cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFE8F0FB' } };
    cell.font = { bold: true, size: 10, color: { argb: 'FF1E3A5F' } };
    cell.alignment = { vertical: 'middle' };
    cell.border = { top: { style: 'thin', color: { argb: 'FFA0B4CA' } } };
  });
}

router.get('/fragebogen/:id/export.xlsx', requireAdminRead, async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();

    // 1) Load Fragebogen definition
    const { data: fragebogen, error: fbError } = await freshClient
      .from('fb_fragebogen')
      .select('id, name, start_date, end_date')
      .eq('id', id)
      .single();
    if (fbError || !fragebogen) return res.status(404).json({ error: 'Fragebogen not found' });

    // 2) Load all responses for this Fragebogen (paginated to avoid row-limit truncation)
    const responses: any[] = [];
    const RESPONSE_PAGE_SIZE = 1000;
    let responseOffset = 0;

    while (true) {
      const { data: responsePage, error: rError } = await freshClient
        .from('fb_responses')
        .select(`
          id, status, started_at, completed_at, gebietsleiter_id, market_id,
          user:users!gebietsleiter_id (id, first_name, last_name),
          market:markets!market_id (id, name, chain, address, postal_code, city)
        `)
        .eq('fragebogen_id', id)
        .order('started_at', { ascending: true })
        .order('id', { ascending: true })
        .range(responseOffset, responseOffset + RESPONSE_PAGE_SIZE - 1);
      if (rError) throw rError;

      const pageRows = responsePage ?? [];
      responses.push(...pageRows);

      if (pageRows.length < RESPONSE_PAGE_SIZE) break;
      responseOffset += RESPONSE_PAGE_SIZE;
    }

    if (!responses || responses.length === 0) {
      return res.status(404).json({ error: 'No responses found for this Fragebogen' });
    }

    const responseIds = responses.map((r: any) => r.id);

    // 3) Load all answers with question metadata
    // Paginate both by response-id chunks and row ranges for stability on large datasets.
    const allAnswers: any[] = [];
    const ANSWER_PAGE_SIZE = 1000;
    const ANSWER_RESPONSE_CHUNK_SIZE = 200;

    for (let chunkStart = 0; chunkStart < responseIds.length; chunkStart += ANSWER_RESPONSE_CHUNK_SIZE) {
      const responseIdChunk = responseIds.slice(chunkStart, chunkStart + ANSWER_RESPONSE_CHUNK_SIZE);
      if (responseIdChunk.length === 0) continue;

      let answerOffset = 0;
      while (true) {
        const { data: answerPage, error: aError } = await freshClient
          .from('fb_response_answers')
          .select(`
            id, response_id, question_id, module_id, question_type,
            answer_kind, answer_text, answer_numeric, answer_boolean,
            answer_json, answer_file_url, answered_at,
            question:fb_questions!question_id (
              id, type, question_text, options, matrix_config, likert_scale,
              numeric_constraints, slider_config
            )
          `)
          .in('response_id', responseIdChunk)
          .order('answered_at', { ascending: true })
          .order('id', { ascending: true })
          .range(answerOffset, answerOffset + ANSWER_PAGE_SIZE - 1);
        if (aError) throw aError;

        const pageRows = answerPage ?? [];
        allAnswers.push(...pageRows);

        if (pageRows.length < ANSWER_PAGE_SIZE) break;
        answerOffset += ANSWER_PAGE_SIZE;
      }
    }

    // 4) Load Fragebogen module/question order for consistent column ordering
    const { data: fbModules } = await freshClient
      .from('fb_fragebogen_modules')
      .select(`
        order_index,
        module:fb_modules!module_id (
          id, name,
          questions:fb_module_questions (
            order_index, question_id,
            question:fb_questions!question_id (id, type, question_text, options, matrix_config, likert_scale, slider_config)
          )
        )
      `)
      .eq('fragebogen_id', id)
      .order('order_index', { ascending: true });

    // Build ordered question list
    type OrderedQuestion = {
      id: string; type: string; question_text: string; module_name: string;
      options: any[]; matrix_config: any; likert_scale: any; slider_config: any;
    };
    const orderedQuestions: OrderedQuestion[] = [];
    const questionIds: string[] = [];
    for (const fm of (fbModules ?? [])) {
      const mod = (fm as any).module;
      const moduleQuestions = [...((mod?.questions ?? []) as any[])]
        .sort((a: any, b: any) => a.order_index - b.order_index);
      for (const mq of moduleQuestions) {
        const q = mq.question;
        if (!q || questionIds.includes(q.id)) continue;
        questionIds.push(q.id);
        orderedQuestions.push({
          id: q.id, type: q.type, question_text: q.question_text,
          module_name: mod?.name ?? '',
          options: q.options ?? [], matrix_config: q.matrix_config ?? null,
          likert_scale: q.likert_scale ?? null, slider_config: q.slider_config ?? null,
        });
      }
    }
    // Fallback: questions that appeared in answers but not in module order
    for (const ans of (allAnswers ?? [])) {
      const q = (ans as any).question;
      if (!q || questionIds.includes(q.id)) continue;
      questionIds.push(q.id);
      orderedQuestions.push({
        id: q.id, type: q.type, question_text: q.question_text, module_name: '',
        options: q.options ?? [], matrix_config: q.matrix_config ?? null,
        likert_scale: q.likert_scale ?? null, slider_config: q.slider_config ?? null,
      });
    }

    // Index answers by response_id -> question_id -> answer
    const answerIndex: Record<string, Record<string, any>> = {};
    for (const ans of (allAnswers ?? [])) {
      const a = ans as any;
      if (!answerIndex[a.response_id]) answerIndex[a.response_id] = {};
      answerIndex[a.response_id][a.question_id] = a;
    }

    // Group responses by GL
    type AnyResp = any;
    const byGL: Record<string, { gl: any; responses: AnyResp[] }> = {};
    for (const resp of responses) {
      const r = resp as any;
      const glId = r.gebietsleiter_id;
      if (!byGL[glId]) byGL[glId] = { gl: r.user, responses: [] };
      byGL[glId].responses.push(r);
    }

    // ---- Build Workbook ----
    const workbook = new ExcelJS.Workbook();
    workbook.creator = 'Mars Rover Admin';
    workbook.created = new Date();

    const COLS = {
      Q_NUM: 6, Q_TYPE: 16, Q_TEXT: 40, ANSWER: 50, STATUS: 12
    };

    // ---- Averages Sheet (first) ----
    const avgWs = workbook.addWorksheet('Auswertung');
    avgWs.columns = [
      { key: 'c1', width: 6 },
      { key: 'c2', width: 18 },
      { key: 'c3', width: 42 },
      { key: 'c4', width: 30 },
      { key: 'c5', width: 14 },
      { key: 'c6', width: 14 },
      { key: 'c7', width: 14 },
      { key: 'c8', width: 14 },
    ];
    // ---- GL Sheets (after Auswertung is created first) ----
    for (const glId of Object.keys(byGL)) {
      const { gl, responses: glResponses } = byGL[glId];
      const glName = gl ? `${gl.first_name} ${gl.last_name}` : `GL ${glId.slice(0, 8)}`;
      // Excel sheet names max 31 chars, no special chars
      const sheetName = glName.replace(/[\\\/\*\?\[\]:]/g, '').slice(0, 31);
      const ws = workbook.addWorksheet(sheetName);

      // Column definitions
      ws.columns = [
        { key: 'col1', width: 5 },   // #
        { key: 'col2', width: COLS.Q_TYPE },  // Typ
        { key: 'col3', width: COLS.Q_TEXT },  // Frage
        { key: 'col4', width: COLS.ANSWER },  // Antwort
        { key: 'col5', width: 16 },  // Status / Info
      ];

      // Sheet title
      const titleRow = ws.addRow([`Fragebogen: ${fragebogen.name}   —   GL: ${glName}`]);
      titleRow.height = 28;
      ws.mergeCells(titleRow.number, 1, titleRow.number, 5);
      titleRow.getCell(1).fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FF0F2C4A' } };
      titleRow.getCell(1).font = { bold: true, size: 13, color: { argb: 'FFFFFFFF' } };
      titleRow.getCell(1).alignment = { vertical: 'middle', horizontal: 'left' };

      ws.addRow([]); // spacer

      // Group responses by market
      const byMarket: Record<string, AnyResp[]> = {};
      const marketOrder: string[] = [];
      for (const resp of glResponses) {
        const r = resp as any;
        if (!byMarket[r.market_id]) { byMarket[r.market_id] = []; marketOrder.push(r.market_id); }
        byMarket[r.market_id].push(r);
      }

      let questionCounter = 0;

      for (const marketId of marketOrder) {
        const marketResponses = byMarket[marketId];
        const firstResp = marketResponses[0] as any;
        const market = firstResp.market as any;
        const marketLabel = market
          ? `${market.chain}  ${market.name}  —  ${market.address ?? ''}, ${market.postal_code ?? ''} ${market.city ?? ''}`
          : `Markt ${marketId.slice(0, 8)}`;

        // Market header
        const mRow = ws.addRow([``, marketLabel, '', '', '']);
        ws.mergeCells(mRow.number, 1, mRow.number, 5);
        mRow.getCell(1).value = marketLabel;
        mRow.height = 22;
        applySectionHeader(mRow);

        for (let subIdx = 0; subIdx < marketResponses.length; subIdx++) {
          const resp = marketResponses[subIdx] as any;
          const submissionDate = resp.started_at
            ? new Date(resp.started_at).toLocaleString('de-AT', { day: '2-digit', month: '2-digit', year: 'numeric', hour: '2-digit', minute: '2-digit' })
            : '—';
          const statusLabel = resp.status === 'completed' ? 'Abgeschlossen' : 'In Bearbeitung';
          const subLabel = marketResponses.length > 1
            ? `Einreichung ${subIdx + 1} von ${marketResponses.length}  |  ${submissionDate}  |  ${statusLabel}`
            : `Einreichung  |  ${submissionDate}  |  ${statusLabel}`;

          const subRow = ws.addRow(['', subLabel, '', '', '']);
          ws.mergeCells(subRow.number, 1, subRow.number, 5);
          subRow.getCell(1).value = subLabel;
          subRow.height = 18;
          applySubHeader(subRow);

          // Column header for questions block
          const colHeaderRow = ws.addRow(['#', 'Fragetyp', 'Frage', 'Antwort', 'Modul']);
          colHeaderRow.height = 20;
          applyHeaderStyle(colHeaderRow, 'FF2C5F8A');

          const answers = answerIndex[resp.id] ?? {};

          if (orderedQuestions.length === 0) {
            const noQRow = ws.addRow(['', '', 'Keine Fragen vorhanden', '—', '']);
            applyDataRow(noQRow, false);
          } else {
            let localQ = 0;
            for (const oq of orderedQuestions) {
              localQ++;
              questionCounter++;
              const ans = answers[oq.id];
              const displayVal = ans ? resolveAnswerDisplay(ans, oq) : '—';
              const dataRow = ws.addRow([localQ, typeLabel(oq.type), oq.question_text, displayVal, oq.module_name]);
              dataRow.getCell(4).alignment = { wrapText: true, vertical: 'top' };
              dataRow.getCell(3).alignment = { wrapText: true, vertical: 'top' };
              dataRow.height = displayVal.includes('\n') ? Math.min(20 * (displayVal.split('\n').length), 80) : 18;
              applyDataRow(dataRow, localQ % 2 === 0);
            }
          }

          ws.addRow([]); // spacer between submissions
        }

        ws.addRow([]); // spacer between markets
      }

      void questionCounter; // used for tracking only
    }

    // ---- Now fill Auswertung sheet content ----

    // Title
    const avgTitle = avgWs.addRow([`Auswertung: ${fragebogen.name}`]);
    avgTitle.height = 28;
    avgWs.mergeCells(avgTitle.number, 1, avgTitle.number, 8);
    avgTitle.getCell(1).fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FF0F2C4A' } };
    avgTitle.getCell(1).font = { bold: true, size: 13, color: { argb: 'FFFFFFFF' } };
    avgTitle.getCell(1).alignment = { vertical: 'middle' };

    // Meta row
    const totalSubmissions = responses.length;
    const completedCount = responses.filter((r: any) => r.status === 'completed').length;
    const metaRow = avgWs.addRow([
      '',
      `Einreichungen gesamt: ${totalSubmissions}`,
      `Davon abgeschlossen: ${completedCount}`,
      `Exportdatum: ${new Date().toLocaleDateString('de-AT')}`,
      '', '', '', ''
    ]);
    avgWs.mergeCells(metaRow.number, 2, metaRow.number, 4);
    metaRow.getCell(2).font = { italic: true, size: 9, color: { argb: 'FF555555' } };
    avgWs.addRow([]);

    // Column header
    const avgColHeader = avgWs.addRow(['#', 'Fragetyp', 'Frage', 'Antwort / Wert', 'Anzahl', 'Anteil', 'Min', 'Max']);
    avgColHeader.height = 22;
    applyAverageHeader(avgColHeader);

    // Compute aggregates per question
    let qIdx = 0;
    let groupHeaderPrinted = '';

    for (const oq of orderedQuestions) {
      qIdx++;

      // Print module group header if changed
      if (oq.module_name && oq.module_name !== groupHeaderPrinted) {
        groupHeaderPrinted = oq.module_name;
        const grpRow = avgWs.addRow(['', '', `Modul: ${oq.module_name}`, '', '', '', '', '']);
        avgWs.mergeCells(grpRow.number, 1, grpRow.number, 8);
        grpRow.getCell(1).value = `Modul: ${oq.module_name}`;
        applyGroupRow(grpRow);
      }

      // Gather all answers for this question across all responses
      const questionAnswers = (allAnswers ?? []).filter((a: any) => a.question_id === oq.id);
      const answered = questionAnswers.length;
      const pct = (n: number) => totalSubmissions > 0 ? `${Math.round((n / totalSubmissions) * 100)}%` : '—';

      const numericTypes = ['likert', 'open_numeric', 'slider'];
      const choiceTypes = ['single_choice', 'multiple_choice'];
      const isNumeric = numericTypes.includes(oq.type);
      const isChoice = choiceTypes.includes(oq.type);

      if (isNumeric) {
        const nums = questionAnswers
          .map((a: any) => a.answer_numeric)
          .filter((n: any) => typeof n === 'number' && !isNaN(n));
        const mean = nums.length > 0 ? nums.reduce((s: number, n: number) => s + n, 0) / nums.length : null;
        const min = nums.length > 0 ? Math.min(...nums) : null;
        const max = nums.length > 0 ? Math.max(...nums) : null;

        const dRow = avgWs.addRow([
          qIdx, typeLabel(oq.type), oq.question_text,
          mean !== null ? `Ø ${mean.toFixed(2)}` : '—',
          answered, pct(answered),
          min !== null ? min : '—',
          max !== null ? max : '—'
        ]);
        applyDataRow(dRow, qIdx % 2 === 0);

      } else if (oq.type === 'yesno') {
        const jaCount = questionAnswers.filter((a: any) => a.answer_boolean === true).length;
        const neinCount = questionAnswers.filter((a: any) => a.answer_boolean === false).length;

        const r1 = avgWs.addRow([qIdx, typeLabel(oq.type), oq.question_text, 'Ja', jaCount, pct(jaCount), '', '']);
        applyDataRow(r1, qIdx % 2 === 0);
        const r2 = avgWs.addRow(['', '', '', 'Nein', neinCount, pct(neinCount), '', '']);
        applyDataRow(r2, false);

      } else if (isChoice) {
        const options = oq.options ?? [];
        // Count per option
        const optCounts: Record<string, number> = {};
        for (const opt of options) optCounts[opt.id] = 0;

        for (const ans of questionAnswers) {
          const a = ans as any;
          if (oq.type === 'single_choice' && a.answer_text) {
            optCounts[a.answer_text] = (optCounts[a.answer_text] ?? 0) + 1;
          } else if (oq.type === 'multiple_choice' && Array.isArray(a.answer_json)) {
            for (const optId of a.answer_json) {
              optCounts[optId] = (optCounts[optId] ?? 0) + 1;
            }
          }
        }

        const denom = oq.type === 'single_choice' ? totalSubmissions : answered;
        let first = true;
        for (const opt of options) {
          const cnt = optCounts[opt.id] ?? 0;
          const optPct = denom > 0 ? `${Math.round((cnt / denom) * 100)}%` : '—';
          const dRow = avgWs.addRow([
            first ? qIdx : '',
            first ? typeLabel(oq.type) : '',
            first ? oq.question_text : '',
            opt.label, cnt, optPct, '', ''
          ]);
          applyDataRow(dRow, qIdx % 2 === 0);
          first = false;
        }
        if (options.length === 0) {
          const dRow = avgWs.addRow([qIdx, typeLabel(oq.type), oq.question_text, '—', answered, pct(answered), '', '']);
          applyDataRow(dRow, qIdx % 2 === 0);
        }

      } else if (oq.type === 'matrix') {
        const rows: { id: string; label: string }[] = oq.matrix_config?.rows ?? [];
        const cols: { id: string; label: string }[] = oq.matrix_config?.columns ?? [];
        // Count [rowId][colId]
        const matCounts: Record<string, Record<string, number>> = {};
        for (const row of rows) {
          matCounts[row.id] = {};
          for (const col of cols) matCounts[row.id][col.id] = 0;
        }
        for (const ans of questionAnswers) {
          const val = (ans as any).answer_json;
          if (!val || typeof val !== 'object') continue;
          for (const [rowId, colId] of Object.entries(val)) {
            if (matCounts[rowId]) {
              matCounts[rowId][colId as string] = (matCounts[rowId][colId as string] ?? 0) + 1;
            }
          }
        }
        let first = true;
        for (const row of rows) {
          for (const col of cols) {
            const cnt = matCounts[row.id]?.[col.id] ?? 0;
            const optPct = answered > 0 ? `${Math.round((cnt / answered) * 100)}%` : '—';
            const dRow = avgWs.addRow([
              first ? qIdx : '',
              first ? typeLabel(oq.type) : '',
              first ? oq.question_text : '',
              `${row.label} → ${col.label}`,
              cnt, optPct, '', ''
            ]);
            applyDataRow(dRow, qIdx % 2 === 0);
            first = false;
          }
        }
        if (rows.length === 0) {
          const dRow = avgWs.addRow([qIdx, typeLabel(oq.type), oq.question_text, '—', answered, pct(answered), '', '']);
          applyDataRow(dRow, qIdx % 2 === 0);
        }

      } else {
        // open_text, barcode_scanner, photo_upload
        const textSamples = questionAnswers
          .map((a: any) => {
            const photoUrls = extractPhotoUrlsFromAnswer(a);
            if (photoUrls.length > 0) return photoUrls.join(', ');
            return a.answer_text ?? '';
          })
          .filter(Boolean)
          .slice(0, 3)
          .join(' | ');
        const dRow = avgWs.addRow([
          qIdx, typeLabel(oq.type), oq.question_text,
          textSamples || '—',
          answered, pct(answered), '', ''
        ]);
        dRow.getCell(4).alignment = { wrapText: true, vertical: 'top' };
        applyDataRow(dRow, qIdx % 2 === 0);
      }
    }

    // Stream response
    const safeName = fragebogen.name.replace(/[^a-zA-Z0-9_\-]/g, '_').slice(0, 40);
    const dateStr = new Date().toISOString().slice(0, 10);
    const fileName = `fragebogen_${safeName}_${dateStr}.xlsx`;

    res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    res.setHeader('Content-Disposition', `attachment; filename="${fileName}"`);

    console.log(`📊 Exporting Fragebogen "${fragebogen.name}" — ${responses.length} responses, ${orderedQuestions.length} questions`);
    await workbook.xlsx.write(res);
    res.end();
  } catch (error: any) {
    console.error('Error generating Fragebogen export:');
    if (!res.headersSent) {
      sendInternalError(res);
    }
  }
});

// ============================================================================
// FRAGEBOGEN DISTRIBUTION EXPORT (Monatlich, Ja/Nein)
// POST /api/fragebogen/fragebogen/distribution-export.xlsx
// ============================================================================
router.post('/fragebogen/distribution-export.xlsx', requireAdminRead, async (req: AuthRequest, res: Response) => {
  try {
    const fragebogenIds: string[] = Array.from(new Set((req.body?.fragebogen_ids || []).filter(Boolean)));
    let questionIds: string[] = Array.from(new Set((req.body?.question_ids || []).filter(Boolean)));
    const selectedChains: string[] = Array.from(
      new Set((req.body?.chains || []).map((c: string) => normalizeMarketChain(String(c))).filter(Boolean))
    );
    const targetFilter = normalizeDistributionTargetFilter(req.body?.target_filter);
    const quarterCompression = normalizeDistributionQuarterCompression(req.body?.quarter_compression);
    let dateRange;
    try {
      dateRange = normalizeDistributionExportDateRange(req.body?.start_date, req.body?.end_date);
    } catch (error) {
      return res.status(400).json({ error: (error as Error).message });
    }

    if (fragebogenIds.length === 0) {
      return res.status(400).json({ error: 'Mindestens ein Fragebogen muss ausgewählt werden.' });
    }
    if (questionIds.length === 0) {
      return res.status(400).json({ error: 'Mindestens ein Ja/Nein-Item muss ausgewählt werden.' });
    }

    const freshClient = createFreshClient();

    const fragebogenRows = await fetchRowsByIdChunks(freshClient, 'fb_fragebogen', 'id,name,start_date,end_date', fragebogenIds);
    if (!fragebogenRows || fragebogenRows.length === 0) {
      return res.status(400).json({ error: 'Keine gültigen Fragebögen gefunden.' });
    }

    const questionRows = await fetchRowsByIdChunks(
      freshClient,
      'fb_questions',
      'id,question_text,type,distributionsziel,qualitaetsziel',
      questionIds
    );
    if (!questionRows || questionRows.length !== questionIds.length) {
      return res.status(400).json({ error: 'Mindestens eine ausgewählte Frage wurde nicht gefunden.' });
    }

    const invalidQuestion = questionRows.find((q: any) => q.type !== 'yesno');
    if (invalidQuestion) {
      return res.status(400).json({ error: `Nur Ja/Nein-Fragen erlaubt: ${invalidQuestion.question_text}` });
    }

    const questionTargets = new Map<string, DistributionQuestionTargetFlags>(
      (questionRows || []).map((q: any) => [
        q.id,
        {
          distributionsziel: q.distributionsziel === true,
          qualitaetsziel: q.qualitaetsziel === true
        }
      ])
    );

    const { data: selectedFragebogenModules, error: selectedFragebogenModulesError } = await freshClient
      .from('fb_fragebogen_modules')
      .select('module_id, module:fb_modules!module_id (name)')
      .in('fragebogen_id', fragebogenIds);

    if (selectedFragebogenModulesError) throw selectedFragebogenModulesError;

    const moduleNameById = new Map(
      (selectedFragebogenModules || []).map((row: any) => {
        const module = Array.isArray(row.module) ? row.module[0] : row.module;
        return [row.module_id, module?.name || ''];
      })
    );
    const moduleIdsForTargetFallback = Array.from(new Set((selectedFragebogenModules || []).map((row: any) => row.module_id).filter(Boolean)));

    if (moduleIdsForTargetFallback.length > 0) {
      const { data: moduleQuestionRows, error: moduleQuestionRowsError } = await freshClient
        .from('fb_module_questions')
        .select('module_id, question_id, order_index')
        .in('module_id', moduleIdsForTargetFallback)
        .in('question_id', questionIds);

      if (moduleQuestionRowsError) throw moduleQuestionRowsError;

      (moduleQuestionRows || []).forEach((row: any) => {
        const flags = questionTargets.get(row.question_id);
        if (!flags || !isPerfectStoreModuleName(moduleNameById.get(row.module_id))) return;

        const orderIndex = Number(row.order_index || 0);
        if (orderIndex >= 1 && orderIndex <= 10) {
          flags.distributionsziel = true;
        }
        if (orderIndex >= 11 && orderIndex <= 12) {
          flags.qualitaetsziel = true;
        }
      });
    }

    const historicalAnalysis = fragebogenRows.length > 1;
    const questionById = new Map((questionRows || []).map((q: any) => [q.id, q]));
    const orderedQuestionRows = questionIds
      .map((questionId) => questionById.get(questionId))
      .filter(Boolean);
    const questionAnalysisById = new Map<string, DistributionQuestionAnalysis>();
    const analysisQuestionsByKey = new Map<string, DistributionQuestionAnalysis>();

    for (const question of orderedQuestionRows) {
      const targets = questionTargets.get(question.id) || {
        distributionsziel: false,
        qualitaetsziel: false
      };
      const normalizedLabel = normalizeDistributionQuestionLabel(question.question_text);
      const analysisKey = historicalAnalysis
        ? `yesno:${normalizedLabel || question.id}`
        : question.id;
      const existing = analysisQuestionsByKey.get(analysisKey);

      if (existing) {
        existing.sourceQuestionIds.push(question.id);
        existing.distributionsziel = existing.distributionsziel || targets.distributionsziel;
        existing.qualitaetsziel = existing.qualitaetsziel || targets.qualitaetsziel;
        questionAnalysisById.set(question.id, existing);
        continue;
      }

      const analysis: DistributionQuestionAnalysis = {
        key: analysisKey,
        label: question.question_text || question.id,
        sourceQuestionIds: [question.id],
        distributionsziel: targets.distributionsziel,
        qualitaetsziel: targets.qualitaetsziel
      };
      analysisQuestionsByKey.set(analysisKey, analysis);
      questionAnalysisById.set(question.id, analysis);
    }

    // Jahresabschluss: without a date range, closed years stay out of the
    // export; archive_id exports exactly one closed year.
    const archiveScope = await resolveArchiveScope(req, freshClient, {
      explicitRange: Boolean(req.body?.start_date || req.body?.end_date),
      archiveId: req.body?.archive_id ?? '',
    });
    const responses = await fetchPagedDistributionResponses(freshClient, fragebogenIds);

    const completedResponses = (responses || []).filter((r: any) =>
      r.market_id && isInDistributionExportDateRange(r.completed_at, dateRange) &&
      isVisibleInScope(r.completed_at, archiveScope, 'timestamp')
    );
    const marketIds = Array.from(new Set(completedResponses.map((r: any) => r.market_id).filter(Boolean)));
    const glIds = Array.from(new Set(completedResponses.map((r: any) => r.gebietsleiter_id).filter(Boolean)));

    const [marketRows, glRows] = await Promise.all([
      marketIds.length > 0
        ? fetchRowsByIdChunks(freshClient, 'markets', 'id,name,chain,internal_id', marketIds)
        : Promise.resolve([] as any[]),
      glIds.length > 0
        ? fetchRowsByIdChunks(freshClient, 'users', 'id,first_name,last_name', glIds)
        : Promise.resolve([] as any[])
    ]);

    const marketById = new Map((marketRows || []).map((m: any) => [m.id, m]));
    const glById = new Map((glRows || []).map((u: any) => [u.id, `${u.first_name || ''} ${u.last_name || ''}`.trim() || 'Unbekannt']));
    const fragebogenById = new Map((fragebogenRows || []).map((f: any) => [f.id, f]));

    const allowedResponseIds = completedResponses
      .filter((r: any) => {
        return matchesMarketChainFilter(marketById.get(r.market_id)?.chain, selectedChains);
      })
      .map((r: any) => r.id);

    const answers = await fetchPagedDistributionAnswers(freshClient, allowedResponseIds, questionIds);
    const allowedResponseIdSet = new Set(allowedResponseIds);

    const responseById = new Map(
      completedResponses
        .filter((r: any) => allowedResponseIdSet.has(r.id))
        .map((r: any) => [r.id, r])
    );

    const rows = answers
      .map((answer: any) => {
        const resp = responseById.get(answer.response_id);
        if (!resp) return null;

        const market = marketById.get(resp.market_id);
        const chain = normalizeMarketChain(String(market?.chain || ''));
        const completedAt = String(resp.completed_at || '');
        const completedDate = new Date(completedAt);
        if (Number.isNaN(completedDate.getTime())) return null;
        const originalDateKey = distributionViennaDateKey(completedDate);
        const localCompletionDate = new Date(`${originalDateKey}T12:00:00Z`);
        const date = applyDistributionQuarterCompression(localCompletionDate, resp.id, quarterCompression);
        if (Number.isNaN(date.getTime())) return null;
        const dateKey = formatDistributionDateKey(date);
        const dateLabel = formatDistributionDateLabel(date);
        const originalDateLabel = formatDistributionDateLabel(localCompletionDate);
        const dateWasCompressed = quarterCompression.enabled && dateKey !== originalDateKey;
        const monthKey = `${date.getFullYear()}-${String(date.getMonth() + 1).padStart(2, '0')}`;
        const monthLabel = `${String(date.getMonth() + 1).padStart(2, '0')}.${date.getFullYear()}`;
        const { quarterKey, quarterLabel } = quarterCompression.enabled
          ? getDistributionQuarterParts(date)
          : distributionReportingQuarter(completedDate, fragebogenById.get(resp.fragebogen_id));
        const { weekYear, week } = getIsoWeekParts(date);
        const weekKey = `${weekYear}-W${String(week).padStart(2, '0')}`;
        const weekLabel = `KW ${String(week).padStart(2, '0')} ${weekYear}`;
        const question = questionById.get(answer.question_id);
        const analysis = questionAnalysisById.get(answer.question_id);

        return {
          dateKey,
          dateLabel,
          originalDateKey,
          originalDateLabel,
          dateWasCompressed,
          monthKey,
          monthLabel,
          quarterKey,
          quarterLabel,
          weekKey,
          weekLabel,
          fragebogenName: fragebogenById.get(resp.fragebogen_id)?.name || resp.fragebogen_id,
          questionId: answer.question_id,
          questionLabel: question?.question_text || answer.question_id,
          analysisQuestionKey: analysis?.key || answer.question_id,
          analysisQuestionLabel: analysis?.label || question?.question_text || answer.question_id,
          distributionsziel: analysis?.distributionsziel === true,
          qualitaetsziel: analysis?.qualitaetsziel === true,
          answerBoolean: Boolean(answer.answer_boolean),
          answerLabel: answer.answer_boolean ? 'Ja' : 'Nein',
          marketName: market?.name || resp.market_id,
          marketInternalId: market?.internal_id || '',
          chain,
          glName: glById.get(resp.gebietsleiter_id) || 'Unbekannt',
          responseId: answer.response_id
        };
      })
      .filter(Boolean) as Array<{
        dateKey: string;
        dateLabel: string;
        originalDateKey: string;
        originalDateLabel: string;
        dateWasCompressed: boolean;
        monthKey: string;
        monthLabel: string;
        quarterKey: string;
        quarterLabel: string;
        weekKey: string;
        weekLabel: string;
        fragebogenName: string;
        questionId: string;
        questionLabel: string;
        analysisQuestionKey: string;
        analysisQuestionLabel: string;
        distributionsziel: boolean;
        qualitaetsziel: boolean;
        answerBoolean: boolean;
        answerLabel: string;
        marketName: string;
        marketInternalId: string;
        chain: string;
        glName: string;
        responseId: string;
      }>;

    const exportPayload = {
      generatedAt: new Date().toISOString(),
      fragebogen: (fragebogenRows || []).map((fb: any) => ({
        id: fb.id,
        name: fb.name
      })),
      selectedChains,
      selectedQuestionIds: questionIds,
      selectedTargetFilter: targetFilter,
      dateRange,
      quarterBasis: 'questionnaire',
      quarterCompression,
      historicalAnalysis,
      selectedQuestions: Array.from(analysisQuestionsByKey.values()).map((question) => ({
        id: question.key,
        label: question.label,
        sourceQuestionIds: question.sourceQuestionIds,
        distributionsziel: question.distributionsziel,
        qualitaetsziel: question.qualitaetsziel
      })),
      rows
    };

    const workbookBuffer = await runDistributionPythonExporter(exportPayload);
    const fileName = `fragebogen_distribution_${new Date().toISOString().slice(0, 10)}.xlsx`;
    res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    res.setHeader('Content-Disposition', `attachment; filename="${fileName}"`);
    res.status(200).send(workbookBuffer);
  } catch (error: any) {
    if (!res.headersSent && sendArchiveScopeError(res, error)) return;
    console.error('Error generating distribution export:');
    if (!res.headersSent) {
      sendInternalError(res);
    }
  }
});

export default router;

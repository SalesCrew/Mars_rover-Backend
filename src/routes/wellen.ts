import { hasAdminReadAccess, requireAdminRead, AuthRequest, getAuthenticatedGlId, requireAdmin, requireOwnedRowOrAdmin, requireSelfOrAdmin } from '../middleware/auth';
import { Router, Request, Response } from 'express';
import { randomUUID } from 'crypto';
import { createFreshClient } from '../config/supabase';
import ExcelJS from 'exceljs';
import { sendInternalError } from '../utils/httpErrors';
import { applyWaveArchiveScope, resolveArchiveScope, sendArchiveScopeError } from '../utils/dataArchive';
import { ZOOFACHHANDEL_CHAINS } from '../utils/marketChainNormalization';
import { summarizeWellenPhotosByMarket, type WellenPhotoMarketRow } from '../utils/wellenPhotoHistory';
import { createWellePriceCorrectionRouter } from './wellePriceCorrection';
import { createQuarterCatalogRouter } from './quarterCatalog';
import { catalogErrorMessage, prepareWaveCatalog, catalogItemMeta, catalogItemColumns } from '../utils/quarterPricing';

const router = Router();

async function mapInBatches<T, R>(items: T[], size: number, fn: (item: T) => Promise<R>): Promise<R[]> {
  const out: R[] = [];
  for (let i = 0; i < items.length; i += size) out.push(...(await Promise.all(items.slice(i, i + size).map(fn))));
  return out;
}
router.use(createQuarterCatalogRouter());
router.use(createWellePriceCorrectionRouter());

const DELIVERY_PHOTOS_BUCKET = 'vorbesteller-lieferung';
const DELIVERY_PHOTO_SIGNED_URL_SECONDS = 60 * 60;
const WELLEN_IMAGES_BUCKET = 'wellen-images';
const WELLEN_PHOTOS_BUCKET = 'wellen-photos';
const WELLEN_PHOTO_SIGNED_URL_SECONDS = 60 * 60;
const DELIVERY_PHOTO_MIME_TO_EXTENSION: Record<string, string> = {
  'image/jpeg': 'jpg',
  'image/png': 'png',
  'image/webp': 'webp'
};
const DELIVERY_PHOTO_MAX_BYTES = 8 * 1024 * 1024;
const WELLEN_PHOTO_MIME_TO_EXTENSION: Record<string, string> = {
  'image/jpeg': 'jpg',
  'image/png': 'png',
  'image/webp': 'webp'
};
const WELLEN_PHOTO_ALLOWED_MIME_TYPES = Object.keys(WELLEN_PHOTO_MIME_TO_EXTENSION);
const WELLEN_PHOTO_MAX_BYTES = 8 * 1024 * 1024;
const WELLE_SELECT_COLUMNS = 'id, name, description, start_date, end_date, status, types, goal_type, goal_percentage, goal_value, image_url, foto_enabled, foto_only, foto_header, foto_description, no_limit_welle, catalog_pricing_required, is_deleted, created_at, updated_at';
const WELLE_DISPLAY_SELECT_COLUMNS = 'id, welle_id, name, target_number, item_value, display_order, description, image_url, picture_url, ve, ve_size, vpe, catalog_key, catalog_ve_size, catalog_order_price, artikel_nr';
const WELLE_KARTONWARE_SELECT_COLUMNS = 'id, welle_id, name, target_number, item_value, kartonware_order, description, image_url, picture_url, ve, ve_size, vpe, catalog_key, catalog_ve_size, catalog_order_price, artikel_nr';
const WELLE_EINZELPRODUKT_SELECT_COLUMNS = 'id, welle_id, name, target_number, item_value, einzelprodukt_order, description, image_url, picture_url, artikel_nr, ve, ve_size, vpe, catalog_key, catalog_ve_size, catalog_order_price';
const WELLE_PHOTO_TAG_SELECT_COLUMNS = 'id, welle_id, tag_name, tag_type, tag_order, created_at';
const WELLE_PALETTE_SELECT_COLUMNS = 'id, welle_id, name, description, image_url, picture_url, size, palette_order';
const WELLE_PALETTE_PRODUCT_SELECT_COLUMNS = 'id, palette_id, name, value_per_ve, ve, ean, product_order';
const WELLE_SCHUETTE_SELECT_COLUMNS = 'id, welle_id, name, description, image_url, picture_url, size, schuette_order';
const WELLE_SCHUETTE_PRODUCT_SELECT_COLUMNS = 'id, schuette_id, name, value_per_ve, ve, ean, product_order';
const WELLE_KW_DAY_SELECT_COLUMNS = 'id, welle_id, kw, days, kw_order';
const WELLEN_SUBMISSION_SELECT_COLUMNS = 'id, welle_id, gebietsleiter_id, market_id, item_type, item_id, quantity, value_per_unit, artikel_nr, order_quantity, order_unit, order_unit_price, ve_size, price_year, price_quarter, price_source_id, photo_url, submission_batch_id, created_at';
const WELLEN_PHOTO_SELECT_COLUMNS = 'id, welle_id, gebietsleiter_id, market_id, photo_url, tags, comment, submission_batch_id, created_at';

const parseOptionalPositiveInt = (value: unknown): number | null => {
  if (value === null || value === undefined || String(value).trim() === '') return null;
  const parsed = parseInt(String(value).replace(/^VE\s*:\s*/i, '').trim(), 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : null;
};

function extractStoragePathFromValue(value: string, bucket: string): string | null {
  const trimmed = String(value || '').trim();
  if (!trimmed) return null;

  const marker = `/${bucket}/`;
  const markerIndex = trimmed.indexOf(marker);
  if (markerIndex >= 0) {
    return decodeURIComponent(trimmed.slice(markerIndex + marker.length).split('?')[0]);
  }

  if (/^https?:\/\//i.test(trimmed)) {
    return null;
  }

  return trimmed.replace(/^\/+/, '');
}

const storageErrorMessage = (error: unknown): string => {
  const value = error as { message?: string; statusCode?: string | number; status?: string | number };
  return `${value?.message || ''} ${value?.statusCode || ''} ${value?.status || ''}`.toLowerCase();
};

const isMissingBucketError = (error: unknown): boolean => {
  const message = storageErrorMessage(error);
  return message.includes('bucket not found') || message.includes('bucket_not_found') || message.includes('404');
};

const ensureWellenPhotosBucket = async (client: ReturnType<typeof createFreshClient>): Promise<void> => {
  const { error } = await client.storage.createBucket(WELLEN_PHOTOS_BUCKET, {
    public: false,
    allowedMimeTypes: WELLEN_PHOTO_ALLOWED_MIME_TYPES,
    fileSizeLimit: WELLEN_PHOTO_MAX_BYTES
  });

  if (!error) return;

  const message = storageErrorMessage(error);
  if (!message.includes('already exists') && !message.includes('already_exist') && !message.includes('409')) {
    throw error;
  }

  await client.storage.updateBucket(WELLEN_PHOTOS_BUCKET, {
    public: false,
    allowedMimeTypes: WELLEN_PHOTO_ALLOWED_MIME_TYPES,
    fileSizeLimit: WELLEN_PHOTO_MAX_BYTES
  });
};

async function createSignedWellenPhotoUrl(
  freshClient: ReturnType<typeof createFreshClient>,
  value: string,
  preview: boolean = false
): Promise<{ url: string; path?: string }> {
  const privatePath = extractStoragePathFromValue(value, WELLEN_PHOTOS_BUCKET);
  const legacyPath = extractStoragePathFromValue(value, WELLEN_IMAGES_BUCKET);
  const path = privatePath || legacyPath;
  if (!path) return { url: value };

  const primaryBucket = privatePath ? WELLEN_PHOTOS_BUCKET : WELLEN_IMAGES_BUCKET;
  const previewOptions = preview ? { transform: { width: 640, quality: 65, resize: 'contain' as const } } : undefined;
  const { data, error } = await freshClient.storage
    .from(primaryBucket)
    .createSignedUrl(path, WELLEN_PHOTO_SIGNED_URL_SECONDS, previewOptions);

  if ((!data?.signedUrl || error) && primaryBucket === WELLEN_PHOTOS_BUCKET) {
    const fallback = await freshClient.storage
      .from(WELLEN_IMAGES_BUCKET)
      .createSignedUrl(path, WELLEN_PHOTO_SIGNED_URL_SECONDS, previewOptions);
    if (fallback.data?.signedUrl) {
      return { url: fallback.data.signedUrl, path };
    }
  }

  if (!data?.signedUrl) {
    console.warn('Could not sign wellen photo URL');
    return { url: value, path };
  }

  return { url: data.signedUrl, path };
}

async function createSignedAdminFragebogenPhotoUrl(
  freshClient: ReturnType<typeof createFreshClient>,
  value: string
): Promise<string> {
  const bucket = 'fragebogen-response-images';
  const path = extractStoragePathFromValue(value, bucket);
  if (!path) return value;
  const { data, error } = await freshClient.storage.from(bucket)
    .createSignedUrl(path, WELLEN_PHOTO_SIGNED_URL_SECONDS);
  if (error || !data?.signedUrl) {
    console.warn('Could not sign Fragebogen admin photo URL');
    return value;
  }
  return data.signedUrl;
}

async function removeWellenPhotoObject(
  freshClient: ReturnType<typeof createFreshClient>,
  value: string
): Promise<void> {
  const privatePath = extractStoragePathFromValue(value, WELLEN_PHOTOS_BUCKET);
  const legacyPath = extractStoragePathFromValue(value, WELLEN_IMAGES_BUCKET);
  const path = privatePath || legacyPath;
  if (!path) return;

  const primaryBucket = privatePath ? WELLEN_PHOTOS_BUCKET : WELLEN_IMAGES_BUCKET;
  const { error } = await freshClient.storage.from(primaryBucket).remove([path]);
  if (!error || primaryBucket === WELLEN_IMAGES_BUCKET) return;

  await freshClient.storage.from(WELLEN_IMAGES_BUCKET).remove([path]);
}

function parseWellenPhotoImageData(imageData: string): { base64Data: string; mimeType: string; extension: string } {
  let base64Data = imageData;
  let mimeType = 'image/jpeg';

  if (imageData.startsWith('data:')) {
    const matches = imageData.match(/^data:([^;]+);base64,(.+)$/);
    if (matches) {
      mimeType = String(matches[1] || mimeType).toLowerCase().trim();
      base64Data = matches[2];
    }
  }

  const extension = WELLEN_PHOTO_MIME_TO_EXTENSION[mimeType];
  if (!extension) {
    throw new Error('Unsupported wellen photo type');
  }

  return { base64Data, mimeType, extension };
}

function extractDeliveryPhotoPath(value: string): string | null {
  return extractStoragePathFromValue(value, DELIVERY_PHOTOS_BUCKET);
}

async function createSignedDeliveryPhotoUrl(
  freshClient: ReturnType<typeof createFreshClient>,
  value: string
): Promise<{ url: string; path?: string }> {
  const path = extractDeliveryPhotoPath(value);
  if (!path) return { url: value };

  const { data, error } = await freshClient.storage
    .from(DELIVERY_PHOTOS_BUCKET)
    .createSignedUrl(path, DELIVERY_PHOTO_SIGNED_URL_SECONDS);

  if (error || !data?.signedUrl) {
    console.warn('Could not sign delivery photo URL');
    return { url: value, path };
  }

  return { url: data.signedUrl, path };
}

function parseDeliveryImageData(imageData: string): { base64Data: string; mimeType: string; extension: string } {
  let base64Data = imageData;
  let mimeType = 'image/jpeg';

  if (imageData.startsWith('data:')) {
    const matches = imageData.match(/^data:([^;]+);base64,(.+)$/);
    if (matches) {
      mimeType = String(matches[1] || mimeType).toLowerCase().trim();
      base64Data = matches[2];
    }
  }

  const extension = DELIVERY_PHOTO_MIME_TO_EXTENSION[mimeType];
  if (!extension) {
    throw new Error('Unsupported delivery photo type');
  }

  return { base64Data, mimeType, extension };
}

const createExcelBuffer = async (
  sheetName: string,
  rows: Array<Record<string, any>>,
  widths: number[]
): Promise<Buffer> => {
  const workbook = new ExcelJS.Workbook();
  const worksheet = workbook.addWorksheet(sheetName);
  const headers = rows.length > 0 ? Object.keys(rows[0]) : [];

  worksheet.columns = headers.map((header, index) => ({
    header,
    key: header,
    width: widths[index] || 20,
  }));

  for (const row of rows) {
    worksheet.addRow(row);
  }

  worksheet.getRow(1).font = { bold: true };

  const buffer = await workbook.xlsx.writeBuffer();
  return Buffer.from(buffer as ArrayBuffer);
};

// ============================================================================
// SUBMISSION AGGREGATION HELPER
// ============================================================================

export const aggregateValue = (progress: any, fallbackPrice = 0): number => progress.priced_value != null
  ? Number(progress.priced_value) + Number(progress.unpriced_quantity || 0) * Number(fallbackPrice || 0)
  : progress.current_number * Number(progress.value_per_unit ?? fallbackPrice ?? 0);

export function aggregateSubmissions(submissions: any[]): Array<{
  welle_id: string;
  gebietsleiter_id: string;
  item_type: string;
  item_id: string;
  current_number: number;
  value_per_unit: number | null;
  priced_value: number;
  unpriced_quantity: number;
  market_id: string | null;
}> {
  const map = new Map<string, any>();
  for (const sub of submissions) {
    const key = `${sub.welle_id}:${sub.gebietsleiter_id}:${sub.item_type}:${sub.item_id}`;
    if (!map.has(key)) {
      map.set(key, {
        welle_id: sub.welle_id,
        gebietsleiter_id: sub.gebietsleiter_id,
        item_type: sub.item_type,
        item_id: sub.item_id,
        current_number: 0,
        _priced_quantity: 0, _stored_value: 0,
        value_per_unit: null,
        market_id: null
      });
    }
    const entry = map.get(key)!;
    entry.current_number += sub.quantity || 0;
    if (sub.value_per_unit != null) { entry._priced_quantity += sub.quantity || 0; entry._stored_value += (sub.quantity || 0) * Number(sub.value_per_unit); }
    if (sub.market_id) entry.market_id = sub.market_id;
  }
  return Array.from(map.values()).map(({ _priced_quantity, _stored_value, ...entry }) => ({ ...entry, priced_value: _stored_value, unpriced_quantity: entry.current_number - _priced_quantity, value_per_unit: _priced_quantity === entry.current_number && entry.current_number > 0 ? _stored_value / entry.current_number : null }));
}

// ============================================================================
// SHARED HELPER: Resolve einzelprodukt names from both wave-local and master tables
// Needed because GLs can submit items from the master `products` catalogue
// under item_type='einzelprodukt'. Wave-local wellen_einzelprodukte entries take
// precedence; products table is the fallback (including soft-deleted rows so
// historical submissions keep their names after archiving).
// ============================================================================
async function resolveEinzelproduktMap(
  client: ReturnType<typeof createFreshClient>,
  einzelproduktIds: string[]
): Promise<Map<string, { name: string; itemValue: number; artikelNr: string | null; ve: number | string | null }>> {
  const result = new Map<string, { name: string; itemValue: number; artikelNr: string | null; ve: number | string | null }>();
  if (einzelproduktIds.length === 0) return result;

  const [waveRes, masterRes] = await Promise.all([
    client.from('wellen_einzelprodukte').select('id, name, item_value, artikel_nr, ve, ve_size, vpe').in('id', einzelproduktIds),
    // No is_deleted filter — historical submissions must remain readable after archive
    client.from('products').select('id, name, price, artikel_nr, content, pallet_size').in('id', einzelproduktIds)
  ]);

  // Master products go in first (lower priority)
  for (const p of (masterRes.data || [])) {
    result.set(p.id, {
      name: p.name,
      itemValue: parseFloat(p.price) || 0,
      artikelNr: p.artikel_nr || null,
      ve: parseOptionalPositiveInt(p.content) ?? p.pallet_size ?? null
    });
  }
  // Wave-local entries overwrite if present (higher priority)
  for (const e of (waveRes.data || [])) {
    result.set(e.id, {
      name: e.name,
      itemValue: e.item_value || 0,
      artikelNr: e.artikel_nr || null,
      ve: e.ve ?? e.ve_size ?? e.vpe ?? null
    });
  }

  return result;
}

const WELLE_MARKETS_PAGE_SIZE = 500;
const WELLE_MARKETS_FILTER_CHUNK_SIZE = 400;
const WELLE_MARKETS_INSERT_CHUNK_SIZE = 400;

function chunkArray<T>(items: T[], chunkSize: number): T[][] {
  if (chunkSize <= 0) return [items];
  const chunks: T[][] = [];
  for (let i = 0; i < items.length; i += chunkSize) {
    chunks.push(items.slice(i, i + chunkSize));
  }
  return chunks;
}

async function fetchPagedWellenMarkets<T>(
  buildQuery: (from: number, to: number) => any
): Promise<T[]> {
  const rows: T[] = [];
  for (let offset = 0; ; offset += WELLE_MARKETS_PAGE_SIZE) {
    const from = offset;
    const to = offset + WELLE_MARKETS_PAGE_SIZE - 1;
    const { data, error } = await buildQuery(from, to);
    if (error) throw error;
    const page = (data || []) as T[];
    rows.push(...page);
    if (page.length < WELLE_MARKETS_PAGE_SIZE) break;
  }
  return rows;
}

async function fetchAllWelleMarketsByWelleId(
  client: ReturnType<typeof createFreshClient>,
  welleId: string
): Promise<Array<{ market_id: string }>> {
  return fetchPagedWellenMarkets<{ market_id: string }>((from, to) =>
    client
      .from('wellen_markets')
      .select('market_id')
      .eq('welle_id', welleId)
      .order('market_id', { ascending: true })
      .range(from, to)
  );
}

async function fetchAllWelleMarketsByWelleIds(
  client: ReturnType<typeof createFreshClient>,
  welleIds: string[]
): Promise<Array<{ welle_id: string; market_id: string }>> {
  const uniqueWelleIds = [...new Set((welleIds || []).filter(Boolean))];
  if (uniqueWelleIds.length === 0) return [];

  const rows: Array<{ welle_id: string; market_id: string }> = [];
  for (const welleChunk of chunkArray(uniqueWelleIds, WELLE_MARKETS_FILTER_CHUNK_SIZE)) {
    const chunkRows = await fetchPagedWellenMarkets<{ welle_id: string; market_id: string }>((from, to) =>
      client
        .from('wellen_markets')
        .select('welle_id, market_id')
        .in('welle_id', welleChunk)
        .order('welle_id', { ascending: true })
        .order('market_id', { ascending: true })
        .range(from, to)
    );
    rows.push(...chunkRows);
  }

  return rows;
}

async function fetchAllWelleMarketsByMarketAndWelleIds(
  client: ReturnType<typeof createFreshClient>,
  marketIds: string[],
  welleIds: string[]
): Promise<Array<{ welle_id: string; market_id: string }>> {
  const uniqueMarketIds = [...new Set((marketIds || []).filter(Boolean))];
  const uniqueWelleIds = [...new Set((welleIds || []).filter(Boolean))];
  if (uniqueMarketIds.length === 0 || uniqueWelleIds.length === 0) return [];

  const rows: Array<{ welle_id: string; market_id: string }> = [];
  const seen = new Set<string>();
  for (const marketChunk of chunkArray(uniqueMarketIds, WELLE_MARKETS_FILTER_CHUNK_SIZE)) {
    for (const welleChunk of chunkArray(uniqueWelleIds, WELLE_MARKETS_FILTER_CHUNK_SIZE)) {
      const chunkRows = await fetchPagedWellenMarkets<{ welle_id: string; market_id: string }>((from, to) =>
        client
          .from('wellen_markets')
          .select('welle_id, market_id')
          .in('market_id', marketChunk)
          .in('welle_id', welleChunk)
          .order('welle_id', { ascending: true })
          .order('market_id', { ascending: true })
          .range(from, to)
      );
      for (const row of chunkRows) {
        const key = `${row.welle_id}:${row.market_id}`;
        if (seen.has(key)) continue;
        seen.add(key);
        rows.push(row);
      }
    }
  }

  return rows;
}

async function insertWelleMarketsInChunks(
  client: ReturnType<typeof createFreshClient>,
  welleId: string,
  marketIds: string[]
): Promise<number> {
  const uniqueMarketIds = [...new Set((marketIds || []).filter(Boolean))];
  let insertedCount = 0;

  for (const marketChunk of chunkArray(uniqueMarketIds, WELLE_MARKETS_INSERT_CHUNK_SIZE)) {
    const insertPayload = marketChunk.map((marketId) => ({
      welle_id: welleId,
      market_id: marketId
    }));
    const { error } = await client
      .from('wellen_markets')
      .insert(insertPayload);
    if (error) throw error;
    insertedCount += insertPayload.length;
  }

  return insertedCount;
}

// ============================================================================
// KW (Calendar Week) HELPER FUNCTIONS
// ============================================================================

// Get current day abbreviation in German
const getCurrentDayAbbr = (): string => {
  const days = ['SO', 'MO', 'DI', 'MI', 'DO', 'FR', 'SA'];
  return days[new Date().getDay()];
};

// Get current calendar week number
const getCurrentKWNumber = (): number => {
  const now = new Date();
  const startOfYear = new Date(now.getFullYear(), 0, 1);
  const days = Math.floor((now.getTime() - startOfYear.getTime()) / (24 * 60 * 60 * 1000));
  return Math.ceil((days + startOfYear.getDay() + 1) / 7);
};

// Extract just the number from a KW string (handles "KW2", "KW 2", "2", etc.)
const extractKWNumber = (kwString: string): number => {
  const match = kwString.match(/(\d+)/);
  return match ? parseInt(match[1], 10) : -1;
};

// Day order for comparison (MO=1, DI=2, ... SO=7)
const getDayOrder = (day: string): number => {
  const dayOrder: { [key: string]: number } = { 'MO': 1, 'DI': 2, 'MI': 3, 'DO': 4, 'FR': 5, 'SA': 6, 'SO': 7 };
  return dayOrder[day.toUpperCase()] || 0;
};

// Check if a wave with KW days is currently in its active selling period
const isWaveInKWSellPeriod = (kwDays: Array<{ kw: string; days: string[] }> | null): 'before' | 'active' | 'after' => {
  if (!kwDays || kwDays.length === 0) return 'active'; // No KW days = use regular status
  
  const currentKW = getCurrentKWNumber();
  const currentDay = getCurrentDayAbbr();
  const currentDayOrder = getDayOrder(currentDay);
  
  // Find min and max KW numbers
  let minKW = Infinity, maxKW = -Infinity;
  let minDayInMinKW = Infinity, maxDayInMaxKW = -Infinity;
  
  for (const kwDay of kwDays) {
    const kwNum = extractKWNumber(kwDay.kw);
    if (kwNum === -1) continue;
    
    if (kwNum < minKW) {
      minKW = kwNum;
      minDayInMinKW = Math.min(...kwDay.days.map(d => getDayOrder(d)));
    } else if (kwNum === minKW) {
      minDayInMinKW = Math.min(minDayInMinKW, ...kwDay.days.map(d => getDayOrder(d)));
    }
    
    if (kwNum > maxKW) {
      maxKW = kwNum;
      maxDayInMaxKW = Math.max(...kwDay.days.map(d => getDayOrder(d)));
    } else if (kwNum === maxKW) {
      maxDayInMaxKW = Math.max(maxDayInMaxKW, ...kwDay.days.map(d => getDayOrder(d)));
    }
  }
  
  if (minKW === Infinity || maxKW === -Infinity) return 'active';
  
  // Check if before first selling day
  if (currentKW < minKW || (currentKW === minKW && currentDayOrder < minDayInMinKW)) {
    return 'before';
  }
  
  // Check if after last selling day
  if (currentKW > maxKW || (currentKW === maxKW && currentDayOrder > maxDayInMaxKW)) {
    return 'after';
  }
  
  // We're within the selling period
  return 'active';
};

// ============================================================================
// DASHBOARD: GET CHAIN AVERAGES
// ============================================================================
router.get('/dashboard/chain-averages', async (req: AuthRequest, res: Response) => {
  try {
    // Use fresh client to avoid caching issues with wellen queries
    const freshClient = createFreshClient();
    
    // Fetch test GL IDs to exclude from statistics
    const { data: testGLsChain } = await freshClient
      .from('gebietsleiter')
      .select('id')
      .eq('is_test', true);
    const testGLIdsChain = new Set((testGLsChain || []).map((g: any) => g.id));
    
    // Get filters from query params
    const glIdsParam = req.query.glIds as string | undefined;
    const startDate = req.query.startDate as string | undefined;
    const endDate = req.query.endDate as string | undefined;
    const itemType = req.query.itemType as 'displays' | 'kartonware' | undefined;
    
    const glFilter = hasAdminReadAccess(req)
      ? (glIdsParam ? glIdsParam.split(',').filter(Boolean) : [])
      : [getAuthenticatedGlId(req.user)].filter(Boolean) as string[];
    const isNoneSelected = glFilter.includes('__none__');
    const chainFilterIncludesOnlyTestGLs = glFilter.length > 0 && glFilter.every(id => testGLIdsChain.has(id));
    // Closed years (Jahresabschluss) are left out unless a date range or ?archive= is given.
    const chainArchiveScope = await resolveArchiveScope(req, freshClient, { explicitRange: Boolean(startDate || endDate) });
   
    console.log('Fetching chain averages...', {
      glFilter: glFilter.length > 0 ? (isNoneSelected ? 'NONE' : glFilter.join(', ')) : 'ALL',
      dateRange: startDate && endDate ? `${startDate} to ${endDate}` : 'ALL',
      itemType: itemType || 'ALL'
    });

    // Chain groupings
    const chains = {
      billa: ['Adeg', 'Billa+', 'BILLA+', 'BILLA Plus', 'BILLA+ Privat', 'BILLA Plus Privat', 'BILLA Privat'],
      spar: ['Spar', 'SPAR Privat Popovic', 'Spar Gourmet', 'Eurospar', 'Interspar'],
      zoofachhandel: [...ZOOFACHHANDEL_CHAINS],
      hagebau: ['Hagebau']
    };

    const chainAverages = await Promise.all([
      // BILLA AVERAGE
      (async () => {
        const chainTypes = chains.billa;
        
        // If no GLs selected (__none__), return 0 progress
        if (isNoneSelected) {
          return {
            chainName: 'Billa',
            chainColor: 'linear-gradient(135deg, #FED304, #F9C80E)',
            goalType: 'percentage' as const,
            goalPercentage: 80,
            totalMarkets: 0,
            marketsWithProgress: 0,
            currentPercentage: 0
          };
        }
        
        // Get all markets of this chain type
        const { data: markets, error: marketsError } = await freshClient
          .from('markets')
          .select('id, gebietsleiter_id')
          .in('chain', chainTypes);
        
        if (marketsError) throw marketsError;
        
        // Exclude test GL markets from totals (unless filter only targets test GLs)
        const realMarkets = chainFilterIncludesOnlyTestGLs
          ? (markets || [])
          : (markets || []).filter(m => !testGLIdsChain.has(m.gebietsleiter_id));
        const marketIds = realMarkets.map(m => m.id);
        const totalMarkets = marketIds.length;
        
        if (totalMarkets === 0) {
          return {
            chainName: 'Billa',
            chainColor: 'linear-gradient(135deg, #FED304, #F9C80E)',
            goalType: 'percentage' as const,
            goalPercentage: 80,
            totalMarkets: 0,
            marketsWithProgress: 0,
            currentPercentage: 0
          };
        }
        
        // Get all wellen assigned to these markets (optionally filtered by date)
        let wellenQuery = freshClient
          .from('wellen')
          .select('id, start_date, end_date')
          .eq('no_limit_welle', false)
          .eq('is_deleted', false);
        
        if (startDate) {
          wellenQuery = wellenQuery.gte('end_date', startDate);
        }
        if (endDate) {
          wellenQuery = wellenQuery.lte('start_date', endDate);
        }
        wellenQuery = applyWaveArchiveScope(wellenQuery, chainArchiveScope);
        
        const { data: filteredWellen } = await wellenQuery;
        const filteredWellenIds = (filteredWellen || []).map(w => w.id);
        
        if (filteredWellenIds.length === 0) {
          return {
            chainName: 'Billa',
            chainColor: 'linear-gradient(135deg, #FED304, #F9C80E)',
            goalType: 'percentage' as const,
            goalPercentage: 80,
            totalMarkets,
            marketsWithProgress: 0,
            currentPercentage: 0
          };
        }
        
        const welleMarkets = await fetchAllWelleMarketsByMarketAndWelleIds(
          freshClient,
          marketIds,
          filteredWellenIds
        );
        
        const welleIds = [...new Set((welleMarkets || []).map(wm => wm.welle_id))];
        
        if (welleIds.length === 0) {
          return {
            chainName: 'Billa',
            chainColor: 'linear-gradient(135deg, #FED304, #F9C80E)',
            goalType: 'percentage' as const,
            goalPercentage: 80,
            totalMarkets,
            marketsWithProgress: 0,
            currentPercentage: 0
          };
        }
        
        // Get displays and kartonware for these wellen (filtered by item type)
        let displays: any[] = [];
        let kartonware: any[] = [];
        
        if (!itemType || itemType === 'displays') {
          const { data } = await freshClient
            .from('wellen_displays')
            .select('id, target_number, welle_id')
            .in('welle_id', welleIds);
          displays = data || [];
        }
        
        if (!itemType || itemType === 'kartonware') {
          const { data } = await freshClient
            .from('wellen_kartonware')
            .select('id, target_number, welle_id')
            .in('welle_id', welleIds);
          kartonware = data || [];
        }
        
        // Get progress (filtered by GL and item type)
        let displayProgress: any[] = [];
        let kartonwareProgress: any[] = [];
        
        {
          let query = freshClient
            .from('wellen_submissions')
            .select('welle_id, gebietsleiter_id, item_type, item_id, quantity, value_per_unit, artikel_nr, order_quantity, order_unit, order_unit_price, ve_size, price_year, price_quarter, price_source_id')
            .in('welle_id', welleIds)
            .in('item_type', ['display', 'kartonware']);
          
          if (glFilter.length > 0) {
            query = query.in('gebietsleiter_id', glFilter);
          }
          
          const { data } = await query;
          const aggregated = aggregateSubmissions(data || []);
          if (!itemType || itemType === 'displays') {
            displayProgress = aggregated.filter(p => p.item_type === 'display');
          }
          if (!itemType || itemType === 'kartonware') {
            kartonwareProgress = aggregated.filter(p => p.item_type === 'kartonware');
          }
        }
        
        // Calculate totals
        const totalTarget = 
          displays.reduce((sum, d) => sum + d.target_number, 0) +
          kartonware.reduce((sum, k) => sum + k.target_number, 0);
        
        const totalCurrent = 
          displayProgress.reduce((sum, p) => sum + p.current_number, 0) +
          kartonwareProgress.reduce((sum, p) => sum + p.current_number, 0);
        
        // Count unique markets with progress
        const marketsWithProgressSet = new Set<string>();
        for (const progress of [...displayProgress, ...kartonwareProgress]) {
          const display = displays.find(d => d.id === progress.item_id);
          const kw = kartonware.find(k => k.id === progress.item_id);
          const welleId = display?.welle_id || kw?.welle_id;
          
          if (welleId) {
            const welleMarketsForProgress = (welleMarkets || [])
              .filter(wm => wm.welle_id === welleId)
              .map(wm => wm.market_id);
            welleMarketsForProgress.forEach(mid => marketsWithProgressSet.add(mid));
          }
        }
        
        const currentPercentage = totalTarget > 0 
          ? Math.round((totalCurrent / totalTarget) * 100 * 100) / 100 
          : 0;
        
        return {
          chainName: 'Billa',
          chainColor: 'linear-gradient(135deg, #FED304, #F9C80E)',
          goalType: 'percentage' as const,
          goalPercentage: 80,
          totalMarkets,
          marketsWithProgress: marketsWithProgressSet.size,
          currentPercentage
        };
      })(),
      
      // SPAR AVERAGE
      (async () => {
        const chainTypes = chains.spar;
        
        // If no GLs selected, return 0 progress
        if (isNoneSelected) {
          return {
            chainName: 'Spar',
            chainColor: 'linear-gradient(135deg, #EF4444, #DC2626)',
            goalType: 'percentage' as const,
            goalPercentage: 60,
            totalMarkets: 0,
            marketsWithProgress: 0,
            currentPercentage: 0
          };
        }
        
        const { data: markets, error: marketsError } = await freshClient
          .from('markets')
          .select('id, gebietsleiter_id')
          .in('chain', chainTypes);
        
        if (marketsError) throw marketsError;
        
        // Exclude test GL markets from totals
        const realMarkets = chainFilterIncludesOnlyTestGLs
          ? (markets || [])
          : (markets || []).filter(m => !testGLIdsChain.has(m.gebietsleiter_id));
        const marketIds = realMarkets.map(m => m.id);
        const totalMarkets = marketIds.length;
        
        if (totalMarkets === 0) {
          return {
            chainName: 'Spar',
            chainColor: 'linear-gradient(135deg, #EF4444, #DC2626)',
            goalType: 'percentage' as const,
            goalPercentage: 60,
            totalMarkets: 0,
            marketsWithProgress: 0,
            currentPercentage: 0
          };
        }
        
        // Get wellen filtered by date range
        let wellenQuery = freshClient.from('wellen').select('id').eq('no_limit_welle', false).eq('is_deleted', false);
        if (startDate) wellenQuery = wellenQuery.gte('end_date', startDate);
        if (endDate) wellenQuery = wellenQuery.lte('start_date', endDate);
        wellenQuery = applyWaveArchiveScope(wellenQuery, chainArchiveScope);
        const { data: filteredWellen } = await wellenQuery;
        const filteredWellenIds = (filteredWellen || []).map(w => w.id);
        
        if (filteredWellenIds.length === 0) {
          return {
            chainName: 'Spar',
            chainColor: 'linear-gradient(135deg, #EF4444, #DC2626)',
            goalType: 'percentage' as const,
            goalPercentage: 60,
            totalMarkets,
            marketsWithProgress: 0,
            currentPercentage: 0
          };
        }
        
        const welleMarkets = await fetchAllWelleMarketsByMarketAndWelleIds(
          freshClient,
          marketIds,
          filteredWellenIds
        );
        
        const welleIds = [...new Set((welleMarkets || []).map(wm => wm.welle_id))];
        
        if (welleIds.length === 0) {
          return {
            chainName: 'Spar',
            chainColor: 'linear-gradient(135deg, #EF4444, #DC2626)',
            goalType: 'percentage' as const,
            goalPercentage: 60,
            totalMarkets,
            marketsWithProgress: 0,
            currentPercentage: 0
          };
        }
        
        // Get items filtered by type
        let displays: any[] = [];
        let kartonware: any[] = [];
        
        if (!itemType || itemType === 'displays') {
          const { data } = await freshClient.from('wellen_displays').select('id, target_number, welle_id').in('welle_id', welleIds);
          displays = data || [];
        }
        if (!itemType || itemType === 'kartonware') {
          const { data } = await freshClient.from('wellen_kartonware').select('id, target_number, welle_id').in('welle_id', welleIds);
          kartonware = data || [];
        }
        
        // Get progress
        let displayProgress: any[] = [];
        let kartonwareProgress: any[] = [];
        
        {
          let query = freshClient.from('wellen_submissions').select('welle_id, gebietsleiter_id, item_type, item_id, quantity, value_per_unit, artikel_nr, order_quantity, order_unit, order_unit_price, ve_size, price_year, price_quarter, price_source_id').in('welle_id', welleIds).in('item_type', ['display', 'kartonware']);
          if (glFilter.length > 0) query = query.in('gebietsleiter_id', glFilter);
          const { data } = await query;
          const aggregated = aggregateSubmissions(data || []);
          if (!itemType || itemType === 'displays') displayProgress = aggregated.filter(p => p.item_type === 'display');
          if (!itemType || itemType === 'kartonware') kartonwareProgress = aggregated.filter(p => p.item_type === 'kartonware');
        }
        
        const totalTarget = displays.reduce((sum, d) => sum + d.target_number, 0) + kartonware.reduce((sum, k) => sum + k.target_number, 0);
        const totalCurrent = displayProgress.reduce((sum, p) => sum + p.current_number, 0) + kartonwareProgress.reduce((sum, p) => sum + p.current_number, 0);
        
        const marketsWithProgressSet = new Set<string>();
        for (const progress of [...displayProgress, ...kartonwareProgress]) {
          const display = displays.find(d => d.id === progress.item_id);
          const kw = kartonware.find(k => k.id === progress.item_id);
          const welleId = display?.welle_id || kw?.welle_id;
          if (welleId) {
            (welleMarkets || []).filter(wm => wm.welle_id === welleId).forEach(wm => marketsWithProgressSet.add(wm.market_id));
          }
        }
        
        const currentPercentage = totalTarget > 0 ? Math.round((totalCurrent / totalTarget) * 100 * 100) / 100 : 0;
        
        return {
          chainName: 'Spar',
          chainColor: 'linear-gradient(135deg, #EF4444, #DC2626)',
          goalType: 'percentage' as const,
          goalPercentage: 60,
          totalMarkets,
          marketsWithProgress: marketsWithProgressSet.size,
          currentPercentage
        };
      })(),
      
      // ZOOFACHHANDEL AVERAGE
      (async () => {
        const chainTypes = chains.zoofachhandel;
        
        // If no GLs selected, return 0 progress
        if (isNoneSelected) {
          return {
            chainName: 'Zoofachhandel',
            chainColor: 'linear-gradient(135deg, #EC4899, #DB2777)',
            goalType: 'value' as const,
            goalValue: 0,
            currentValue: 0,
            totalValue: 0,
            totalMarkets: 0,
            marketsWithProgress: 0
          };
        }
        
        // Get ALL markets of this chain type (for total count)
        const { data: markets, error: marketsError } = await freshClient
          .from('markets')
          .select('id, gebietsleiter_id')
          .in('chain', chainTypes);
        
        if (marketsError) throw marketsError;
        
        // Exclude test GL markets from totals
        const realMarketsZoo = chainFilterIncludesOnlyTestGLs
          ? (markets || [])
          : (markets || []).filter(m => !testGLIdsChain.has(m.gebietsleiter_id));
        const marketIds = realMarketsZoo.map(m => m.id);
        const totalMarkets = marketIds.length;
        
        if (totalMarkets === 0) {
          return {
            chainName: 'Zoofachhandel',
            chainColor: 'linear-gradient(135deg, #EC4899, #DB2777)',
            goalType: 'value' as const,
            goalValue: 0,
            currentValue: 0,
            totalValue: 0,
            totalMarkets: 0,
            marketsWithProgress: 0
          };
        }
        
        // Get wellen filtered by date range
        let wellenQuery = freshClient.from('wellen').select('id, goal_value, goal_type').eq('no_limit_welle', false).eq('is_deleted', false);
        if (startDate) wellenQuery = wellenQuery.gte('end_date', startDate);
        if (endDate) wellenQuery = wellenQuery.lte('start_date', endDate);
        wellenQuery = applyWaveArchiveScope(wellenQuery, chainArchiveScope);
        const { data: filteredWellen } = await wellenQuery;
        const filteredWellenIds = (filteredWellen || []).map(w => w.id);
        
        if (filteredWellenIds.length === 0) {
          return {
            chainName: 'Zoofachhandel',
            chainColor: 'linear-gradient(135deg, #EC4899, #DB2777)',
            goalType: 'value' as const,
            goalValue: 0,
            currentValue: 0,
            totalValue: 0,
            totalMarkets,
            marketsWithProgress: 0
          };
        }
        
        const welleMarkets = await fetchAllWelleMarketsByMarketAndWelleIds(
          freshClient,
          marketIds,
          filteredWellenIds
        );
        
        const welleIds = [...new Set((welleMarkets || []).map(wm => wm.welle_id))];
        
        if (welleIds.length === 0) {
          return {
            chainName: 'Zoofachhandel',
            chainColor: 'linear-gradient(135deg, #EC4899, #DB2777)',
            goalType: 'value' as const,
            goalValue: 0,
            currentValue: 0,
            totalValue: 0,
            totalMarkets,
            marketsWithProgress: 0
          };
        }
        
        // Get unique market IDs that are in the waves (wave markets)
        const waveMarketIds = [...new Set((welleMarkets || []).map(wm => wm.market_id))];
        
        // Exclude test GL markets from proportional goal denominator
        const realWaveMarketIdsZoo = chainFilterIncludesOnlyTestGLs
          ? waveMarketIds
          : waveMarketIds.filter(marketId => {
              const market = markets?.find(m => m.id === marketId);
              return market && !testGLIdsChain.has(market.gebietsleiter_id);
            });
        const totalWaveMarkets = realWaveMarketIdsZoo.length;
        
        // Calculate GL's markets that are in the wave
        let glWaveMarketCount = totalWaveMarkets; // Default to all if no GL filter
        if (glFilter.length > 0) {
          // Find markets in the wave that belong to this GL
          const glWaveMarkets = waveMarketIds.filter(marketId => {
            const market = markets?.find(m => m.id === marketId);
            return market && glFilter.includes(market.gebietsleiter_id);
          });
          glWaveMarketCount = glWaveMarkets.length;
        }
        
        // Sum goal values from filtered wellen (total goal)
        const totalGoalValue = (filteredWellen || [])
          .filter(w => welleIds.includes(w.id) && w.goal_type === 'value')
          .reduce((sum, w) => sum + (w.goal_value || 0), 0);
        
        // Calculate GL's proportional goal based on their market share IN THE WAVE
        // Formula: GL Goal = Wave Goal × (GL's Markets in Wave / Total Markets in Wave)
        const glGoalRatio = totalWaveMarkets > 0 ? glWaveMarketCount / totalWaveMarkets : 0;
        const goalValue = glFilter.length > 0 ? totalGoalValue * glGoalRatio : totalGoalValue;
        
        // Get items filtered by type
        let displays: any[] = [];
        let kartonware: any[] = [];
        
        if (!itemType || itemType === 'displays') {
          const { data } = await freshClient.from('wellen_displays').select('id, target_number, item_value, welle_id').in('welle_id', welleIds);
          displays = data || [];
        }
        if (!itemType || itemType === 'kartonware') {
          const { data } = await freshClient.from('wellen_kartonware').select('id, target_number, item_value, welle_id').in('welle_id', welleIds);
          kartonware = data || [];
        }
        
        // Get palette and schuette products for value calculation
        const { data: paletteProductsZoo } = await freshClient
          .from('wellen_paletten_products')
          .select('id, value_per_ve, palette_id')
          .in('palette_id', (await freshClient.from('wellen_paletten').select('id').in('welle_id', welleIds)).data?.map((p: any) => p.id) || []);
        
        const { data: schutteProductsZoo } = await freshClient
          .from('wellen_schuetten_products')
          .select('id, value_per_ve, schuette_id')
          .in('schuette_id', (await freshClient.from('wellen_schuetten').select('id').in('welle_id', welleIds)).data?.map((s: any) => s.id) || []);
        
        // Get einzelprodukte for value calculation
        const { data: einzelprodukteZoo } = await freshClient
          .from('wellen_einzelprodukte')
          .select('id, item_value, welle_id')
          .in('welle_id', welleIds);

        // Get progress (paginated, including einzelprodukt)
        let displayProgress: any[] = [];
        let kartonwareProgress: any[] = [];
        let paletteProgressZoo: any[] = [];
        let schutteProgressZoo: any[] = [];
        let einzelproduktProgressZoo: any[] = [];
        
        {
          let allChainSubs: any[] = [];
          let chainSubFrom = 0;
          const chainPageSize = 1000;
          let chainHasMore = true;
          while (chainHasMore) {
            let query = freshClient.from('wellen_submissions')
              .select('welle_id, gebietsleiter_id, item_type, item_id, quantity, value_per_unit, artikel_nr, order_quantity, order_unit, order_unit_price, ve_size, price_year, price_quarter, price_source_id')
              .in('welle_id', welleIds);
            if (glFilter.length > 0) query = query.in('gebietsleiter_id', glFilter);
            const { data } = await query.range(chainSubFrom, chainSubFrom + chainPageSize - 1);
            if (data && data.length > 0) {
              allChainSubs = [...allChainSubs, ...data];
              chainSubFrom += chainPageSize;
              chainHasMore = data.length === chainPageSize;
            } else {
              chainHasMore = false;
            }
          }
          const aggregated = aggregateSubmissions(allChainSubs);
          if (!itemType || itemType === 'displays') displayProgress = aggregated.filter(p => p.item_type === 'display');
          if (!itemType || itemType === 'kartonware') kartonwareProgress = aggregated.filter(p => p.item_type === 'kartonware');
          paletteProgressZoo = aggregated.filter(p => p.item_type === 'palette');
          schutteProgressZoo = aggregated.filter(p => p.item_type === 'schuette');
          einzelproduktProgressZoo = aggregated.filter(p => p.item_type === 'einzelprodukt');
        }
        
        // Calculate total value (target * item_value)
        const totalValue = 
          displays.reduce((sum, d) => sum + (d.target_number * (d.item_value || 0)), 0) +
          kartonware.reduce((sum, k) => sum + (k.target_number * (k.item_value || 0)), 0);
        
        // Calculate current value using dashboard-identical logic
        let currentValue = 0;
        for (const progress of displayProgress) {
          const display = displays.find(d => d.id === progress.item_id);
          if (display) currentValue += aggregateValue(progress, display.item_value);
        }
        for (const progress of kartonwareProgress) {
          const kw = kartonware.find(k => k.id === progress.item_id);
          if (kw) currentValue += aggregateValue(progress, kw.item_value);
        }
        
        for (const progress of paletteProgressZoo) {
          const product = (paletteProductsZoo || []).find((p: any) => p.id === progress.item_id);
          const valuePerUnit = progress.value_per_unit || product?.value_per_ve || 0;
          currentValue += progress.current_number * valuePerUnit;
        }
        
        for (const progress of schutteProgressZoo) {
          const product = (schutteProductsZoo || []).find((p: any) => p.id === progress.item_id);
          const valuePerUnit = progress.value_per_unit || product?.value_per_ve || 0;
          currentValue += progress.current_number * valuePerUnit;
        }

        for (const progress of einzelproduktProgressZoo) {
          const ep = (einzelprodukteZoo || []).find((e: any) => e.id === progress.item_id);
          if (ep) currentValue += aggregateValue(progress, ep.item_value);
        }
        
        const marketsWithProgressSet = new Set<string>();
        for (const progress of [...displayProgress, ...kartonwareProgress, ...paletteProgressZoo, ...schutteProgressZoo]) {
          const display = displays.find(d => d.id === progress.item_id);
          const kw = kartonware.find(k => k.id === progress.item_id);
          const welleId = display?.welle_id || kw?.welle_id || (progress as any).welle_id;
          if (welleId) {
            (welleMarkets || []).filter(wm => wm.welle_id === welleId).forEach(wm => marketsWithProgressSet.add(wm.market_id));
          }
        }
        
        return {
          chainName: 'Zoofachhandel',
          chainColor: 'linear-gradient(135deg, #EC4899, #DB2777)',
          goalType: 'value' as const,
          goalValue: Math.round(goalValue * 100) / 100,
          currentValue: Math.round(currentValue * 100) / 100,
          totalValue: Math.round(totalValue * 100) / 100,
          totalMarkets: glFilter.length > 0 ? glWaveMarketCount : totalWaveMarkets,
          marketsWithProgress: marketsWithProgressSet.size
        };
      })(),
      
      // HAGEBAU AVERAGE
      (async () => {
        const chainTypes = chains.hagebau;
        
        // If no GLs selected, return 0 progress
        if (isNoneSelected) {
          return {
            chainName: 'Hagebau',
            chainColor: 'linear-gradient(135deg, #06B6D4, #0891B2)',
            goalType: 'value' as const,
            goalValue: 0,
            currentValue: 0,
            totalValue: 0,
            totalMarkets: 0,
            marketsWithProgress: 0
          };
        }
        
        // Get ALL markets of this chain type (including gebietsleiter_id for GL filtering)
        const { data: markets, error: marketsError } = await freshClient
          .from('markets')
          .select('id, gebietsleiter_id')
          .in('chain', chainTypes);
        
        if (marketsError) throw marketsError;
        
        // Exclude test GL markets from totals
        const realMarketsHage = chainFilterIncludesOnlyTestGLs
          ? (markets || [])
          : (markets || []).filter(m => !testGLIdsChain.has(m.gebietsleiter_id));
        const marketIds = realMarketsHage.map(m => m.id);
        const totalMarkets = marketIds.length;
        
        if (totalMarkets === 0) {
          return {
            chainName: 'Hagebau',
            chainColor: 'linear-gradient(135deg, #06B6D4, #0891B2)',
            goalType: 'value' as const,
            goalValue: 0,
            currentValue: 0,
            totalValue: 0,
            totalMarkets: 0,
            marketsWithProgress: 0
          };
        }
        
        // Get wellen filtered by date range
        let wellenQuery = freshClient.from('wellen').select('id, goal_value, goal_type').eq('no_limit_welle', false).eq('is_deleted', false);
        if (startDate) wellenQuery = wellenQuery.gte('end_date', startDate);
        if (endDate) wellenQuery = wellenQuery.lte('start_date', endDate);
        wellenQuery = applyWaveArchiveScope(wellenQuery, chainArchiveScope);
        const { data: filteredWellen } = await wellenQuery;
        const filteredWellenIds = (filteredWellen || []).map(w => w.id);
        
        if (filteredWellenIds.length === 0) {
          return {
            chainName: 'Hagebau',
            chainColor: 'linear-gradient(135deg, #06B6D4, #0891B2)',
            goalType: 'value' as const,
            goalValue: 0,
            currentValue: 0,
            totalValue: 0,
            totalMarkets,
            marketsWithProgress: 0
          };
        }
        
        const welleMarkets = await fetchAllWelleMarketsByMarketAndWelleIds(
          freshClient,
          marketIds,
          filteredWellenIds
        );
        
        const welleIds = [...new Set((welleMarkets || []).map(wm => wm.welle_id))];
        
        if (welleIds.length === 0) {
          return {
            chainName: 'Hagebau',
            chainColor: 'linear-gradient(135deg, #06B6D4, #0891B2)',
            goalType: 'value' as const,
            goalValue: 0,
            currentValue: 0,
            totalValue: 0,
            totalMarkets,
            marketsWithProgress: 0
          };
        }
        
        // Get unique market IDs that are in the waves (wave markets)
        const waveMarketIds = [...new Set((welleMarkets || []).map(wm => wm.market_id))];
        
        // Exclude test GL markets from proportional goal denominator
        const realWaveMarketIdsHage = chainFilterIncludesOnlyTestGLs
          ? waveMarketIds
          : waveMarketIds.filter(marketId => {
              const market = markets?.find(m => m.id === marketId);
              return market && !testGLIdsChain.has(market.gebietsleiter_id);
            });
        const totalWaveMarkets = realWaveMarketIdsHage.length;
        
        // Calculate GL's markets that are in the wave
        let glWaveMarketCount = totalWaveMarkets; // Default to all if no GL filter
        if (glFilter.length > 0) {
          // Find markets in the wave that belong to this GL
          const glWaveMarkets = waveMarketIds.filter(marketId => {
            const market = markets?.find(m => m.id === marketId);
            return market && glFilter.includes(market.gebietsleiter_id);
          });
          glWaveMarketCount = glWaveMarkets.length;
        }
        
        // Sum goal values from filtered wellen (total goal)
        const totalGoalValue = (filteredWellen || [])
          .filter(w => welleIds.includes(w.id) && w.goal_type === 'value')
          .reduce((sum, w) => sum + (w.goal_value || 0), 0);
        
        // Calculate GL's proportional goal based on their market share IN THE WAVE
        // Formula: GL Goal = Wave Goal × (GL's Markets in Wave / Total Markets in Wave)
        const glGoalRatio = totalWaveMarkets > 0 ? glWaveMarketCount / totalWaveMarkets : 0;
        const goalValue = glFilter.length > 0 ? totalGoalValue * glGoalRatio : totalGoalValue;
        
        // Get items filtered by type
        let displays: any[] = [];
        let kartonware: any[] = [];
        
        if (!itemType || itemType === 'displays') {
          const { data } = await freshClient.from('wellen_displays').select('id, target_number, item_value, welle_id').in('welle_id', welleIds);
          displays = data || [];
        }
        if (!itemType || itemType === 'kartonware') {
          const { data } = await freshClient.from('wellen_kartonware').select('id, target_number, item_value, welle_id').in('welle_id', welleIds);
          kartonware = data || [];
        }
        
        // Get palette and schuette products for value calculation
        const { data: paletteProducts } = await freshClient
          .from('wellen_paletten_products')
          .select('id, value_per_ve, palette_id')
          .in('palette_id', (await freshClient.from('wellen_paletten').select('id').in('welle_id', welleIds)).data?.map((p: any) => p.id) || []);
        
        const { data: schutteProducts } = await freshClient
          .from('wellen_schuetten_products')
          .select('id, value_per_ve, schuette_id')
          .in('schuette_id', (await freshClient.from('wellen_schuetten').select('id').in('welle_id', welleIds)).data?.map((s: any) => s.id) || []);
        
        // Get einzelprodukte for value calculation
        const { data: einzelprodukteHage } = await freshClient
          .from('wellen_einzelprodukte')
          .select('id, item_value, welle_id')
          .in('welle_id', welleIds);

        // Get progress (paginated, including einzelprodukt)
        let displayProgress: any[] = [];
        let kartonwareProgress: any[] = [];
        let paletteProgress: any[] = [];
        let schutteProgress: any[] = [];
        let einzelproduktProgress: any[] = [];
        
        {
          let allChainSubs: any[] = [];
          let chainSubFrom = 0;
          const chainPageSize = 1000;
          let chainHasMore = true;
          while (chainHasMore) {
            let query = freshClient.from('wellen_submissions')
              .select('welle_id, gebietsleiter_id, item_type, item_id, quantity, value_per_unit, artikel_nr, order_quantity, order_unit, order_unit_price, ve_size, price_year, price_quarter, price_source_id')
              .in('welle_id', welleIds);
            if (glFilter.length > 0) query = query.in('gebietsleiter_id', glFilter);
            const { data } = await query.range(chainSubFrom, chainSubFrom + chainPageSize - 1);
            if (data && data.length > 0) {
              allChainSubs = [...allChainSubs, ...data];
              chainSubFrom += chainPageSize;
              chainHasMore = data.length === chainPageSize;
            } else {
              chainHasMore = false;
            }
          }
          const aggregated = aggregateSubmissions(allChainSubs);
          if (!itemType || itemType === 'displays') displayProgress = aggregated.filter(p => p.item_type === 'display');
          if (!itemType || itemType === 'kartonware') kartonwareProgress = aggregated.filter(p => p.item_type === 'kartonware');
          paletteProgress = aggregated.filter(p => p.item_type === 'palette');
          schutteProgress = aggregated.filter(p => p.item_type === 'schuette');
          einzelproduktProgress = aggregated.filter(p => p.item_type === 'einzelprodukt');
        }
        
        const totalValue = 
          displays.reduce((sum, d) => sum + (d.target_number * (d.item_value || 0)), 0) +
          kartonware.reduce((sum, k) => sum + (k.target_number * (k.item_value || 0)), 0);
        
        let currentValue = 0;
        for (const progress of displayProgress) {
          const display = displays.find(d => d.id === progress.item_id);
          if (display) currentValue += aggregateValue(progress, display.item_value);
        }
        for (const progress of kartonwareProgress) {
          const kw = kartonware.find(k => k.id === progress.item_id);
          if (kw) currentValue += aggregateValue(progress, kw.item_value);
        }
        
        for (const progress of paletteProgress) {
          const product = (paletteProducts || []).find((p: any) => p.id === progress.item_id);
          const valuePerUnit = progress.value_per_unit || product?.value_per_ve || 0;
          currentValue += progress.current_number * valuePerUnit;
        }
        
        for (const progress of schutteProgress) {
          const product = (schutteProducts || []).find((p: any) => p.id === progress.item_id);
          const valuePerUnit = progress.value_per_unit || product?.value_per_ve || 0;
          currentValue += progress.current_number * valuePerUnit;
        }

        for (const progress of einzelproduktProgress) {
          const ep = (einzelprodukteHage || []).find((e: any) => e.id === progress.item_id);
          if (ep) currentValue += aggregateValue(progress, ep.item_value);
        }
        
        const marketsWithProgressSet = new Set<string>();
        for (const progress of [...displayProgress, ...kartonwareProgress, ...paletteProgress, ...schutteProgress]) {
          const display = displays.find(d => d.id === progress.item_id);
          const kw = kartonware.find(k => k.id === progress.item_id);
          const welleId = display?.welle_id || kw?.welle_id || (progress as any).welle_id;
          if (welleId) {
            (welleMarkets || []).filter(wm => wm.welle_id === welleId).forEach(wm => marketsWithProgressSet.add(wm.market_id));
          }
        }
        
        return {
          chainName: 'Hagebau',
          chainColor: 'linear-gradient(135deg, #06B6D4, #0891B2)',
          goalType: 'value' as const,
          goalValue: Math.round(goalValue * 100) / 100,
          currentValue: Math.round(currentValue * 100) / 100,
          totalValue: Math.round(totalValue * 100) / 100,
          totalMarkets: glFilter.length > 0 ? glWaveMarketCount : totalWaveMarkets,
          marketsWithProgress: marketsWithProgressSet.size
        };
      })()
    ]);

    console.log(`✅ Fetched chain averages for ${chainAverages.length} chains`);
    res.json(chainAverages);
  } catch (error: any) {
    if (sendArchiveScopeError(res, error)) return;
    console.error('❌ Error fetching chain averages:');
    sendInternalError(res);
  }
});

// ============================================================================
// DASHBOARD: GET WAVES PROGRESS
// ============================================================================
router.get('/dashboard/waves', async (req: AuthRequest, res: Response) => {
  try {
    // Get filters from query params
    const glIdsParam = req.query.glIds as string | undefined;
    const itemType = req.query.itemType as 'displays' | 'kartonware' | undefined;
    
    const glFilter = hasAdminReadAccess(req)
      ? (glIdsParam ? glIdsParam.split(',').filter(Boolean) : [])
      : [getAuthenticatedGlId(req.user)].filter(Boolean) as string[];
    const isNoneSelected = glFilter.includes('__none__');
    
    console.log('Fetching waves for dashboard...', {
      glFilter: glFilter.length > 0 ? (isNoneSelected ? 'NONE' : glFilter.join(', ')) : 'ALL',
      itemType: itemType || 'ALL'
    });
    
    // If no GLs selected, return empty waves (or waves with 0 progress)
    if (isNoneSelected) {
      res.json([]);
      return;
    }

    const today = new Date();
    const threeDaysAgo = new Date(today.getTime() - 3 * 24 * 60 * 60 * 1000);

    // Use fresh client to avoid caching issues
    const freshClient = createFreshClient();

    // Fetch test GL IDs to exclude from statistics
    const { data: testGLsData } = await freshClient
      .from('gebietsleiter')
      .select('id')
      .eq('is_test', true);
    const testGLIds = new Set((testGLsData || []).map((g: any) => g.id));

    // Check if the active filter includes ONLY test GLs (show their data) or real GLs
    const filterIncludesOnlyTestGLs = glFilter.length > 0 && glFilter.every(id => testGLIds.has(id));

    // Fetch active, upcoming, and recently finished waves. With ?archive=<id>
    // the waves of that closed year are returned instead; closed years are
    // otherwise left out (GL requests are never filtered).
    const archiveScope = await resolveArchiveScope(req, freshClient);
    const isArchiveView = archiveScope.kind === 'archive';
    let wavesQuery = freshClient
      .from('wellen')
      .select(WELLE_SELECT_COLUMNS)
      .eq('is_deleted', false);
    if (!isArchiveView) {
      wavesQuery = wavesQuery.or(`status.eq.active,status.eq.upcoming,and(status.eq.past,end_date.gte.${threeDaysAgo.toISOString().split('T')[0]})`);
    }
    const { data: wellen, error: wellenError } = await applyWaveArchiveScope(wavesQuery, archiveScope)
      .order(isArchiveView ? 'end_date' : 'start_date', { ascending: false });


    if (wellenError) throw wellenError;

    // An archived year can hold ~100 waves with ~10 queries each; those are
    // computed a few waves at a time instead of all at once.
    const wavesProgress = await mapInBatches(
      wellen || [], isArchiveView ? 4 : Number.MAX_SAFE_INTEGER, async (welle) => {
        // Fetch displays (conditionally based on item type filter) - use fresh client
        let displays: any[] = [];
        if (!itemType || itemType === 'displays') {
          const { data } = await freshClient
            .from('wellen_displays')
            .select('id, target_number, item_value')
            .eq('welle_id', welle.id);
          displays = data || [];
        }

        // Fetch kartonware (conditionally based on item type filter) - use fresh client
        let kartonware: any[] = [];
        if (!itemType || itemType === 'kartonware') {
          const { data } = await freshClient
            .from('wellen_kartonware')
            .select('id, target_number, item_value')
            .eq('welle_id', welle.id);
          kartonware = data || [];
        }

        // Fetch einzelprodukte for value calculation
        const { data: einzelprodukteData } = await freshClient
          .from('wellen_einzelprodukte')
          .select('id, target_number, item_value')
          .eq('welle_id', welle.id);
        const einzelprodukte = einzelprodukteData || [];

        // Fetch KW days for this wave (for Vorbesteller status calculation)
        const { data: kwDaysData } = await freshClient
          .from('wellen_kw_days')
          .select('kw, days')
          .eq('welle_id', welle.id)
          .order('kw_order', { ascending: true });
        
        // Fetch assigned markets with gebietsleiter info - use fresh client
        const welleMarkets = await fetchAllWelleMarketsByWelleId(freshClient, welle.id);
        
        const waveMarketIds = (welleMarkets || []).map(wm => wm.market_id);
        
        // Fetch market details to identify which belong to test GLs
        let marketsWithGL: any[] = [];
        if (waveMarketIds.length > 0) {
          const { data: marketsData } = await freshClient
            .from('markets')
            .select('id, gebietsleiter_id')
            .in('id', waveMarketIds);
          marketsWithGL = marketsData || [];
        }
        
        // For proportional goal calculations, exclude test GL markets from denominator
        // (unless the filter explicitly targets only test GLs)
        const realWaveMarkets = filterIncludesOnlyTestGLs
          ? marketsWithGL
          : marketsWithGL.filter(m => !testGLIds.has(m.gebietsleiter_id));
        const totalWaveMarkets = realWaveMarkets.length;
        
        // Get GL's markets in the wave for proportional goal calculation
        let glWaveMarketCount = totalWaveMarkets; // Default to all if no GL filter
        if (glFilter.length > 0) {
          const glWaveMarkets = marketsWithGL.filter(m => 
            glFilter.includes(m.gebietsleiter_id)
          );
          glWaveMarketCount = glWaveMarkets.length;
        }
        
        // For assigned markets count, use the full (unfiltered) count
        const allWaveMarketsCount = waveMarketIds.length;
        
        // Calculate GL's proportional ratio
        const glGoalRatio = totalWaveMarkets > 0 ? glWaveMarketCount / totalWaveMarkets : 0;

        // Fetch progress from submissions (single source of truth)
        let progressQuery = freshClient
          .from('wellen_submissions')
          .select('welle_id, gebietsleiter_id, item_type, item_id, quantity, value_per_unit, artikel_nr, order_quantity, order_unit, order_unit_price, ve_size, price_year, price_quarter, price_source_id')
          .eq('welle_id', welle.id);
        
        if (glFilter.length > 0) {
          progressQuery = progressQuery.in('gebietsleiter_id', glFilter);
        }
        
        const { data: rawProgress } = await progressQuery;
        const allAggregated = aggregateSubmissions(rawProgress || []);
        
        let progressData: any[] = [];
        if (!itemType || itemType === 'displays') {
          progressData = [...progressData, ...allAggregated.filter(p => p.item_type === 'display')];
        }
        if (!itemType || itemType === 'kartonware') {
          progressData = [...progressData, ...allAggregated.filter(p => p.item_type === 'kartonware')];
        }
        progressData = [...progressData, ...allAggregated.filter(p => ['palette', 'schuette', 'einzelprodukt'].includes(p.item_type))];

        // Calculate display aggregates
        let displayCount = 0;
        let displayTarget = 0;
        for (const display of displays) {
          displayTarget += display.target_number;
          const progress = progressData
            .filter(p => p.item_type === 'display' && p.item_id === display.id)
            .reduce((sum, p) => sum + p.current_number, 0);
          displayCount += progress;
        }

        // Calculate kartonware aggregates
        let kartonwareCount = 0;
        let kartonwareTarget = 0;
        for (const kw of kartonware) {
          kartonwareTarget += kw.target_number;
          const progress = progressData
            .filter(p => p.item_type === 'kartonware' && p.item_id === kw.id)
            .reduce((sum, p) => sum + p.current_number, 0);
          kartonwareCount += progress;
        }

        // Calculate current value for value-based goals using wellen_submissions (source of truth)
        let currentValue = 0;
        if (welle.goal_type === 'value') {
          let submissionsQuery = freshClient
            .from('wellen_submissions')
            .select('quantity, item_type, item_id, value_per_unit, artikel_nr, order_quantity, order_unit, order_unit_price, ve_size, price_year, price_quarter, price_source_id')
            .eq('welle_id', welle.id);
          
          if (glFilter.length > 0) {
            submissionsQuery = submissionsQuery.in('gebietsleiter_id', glFilter);
          }
          
          // Paginated fetch to avoid 1000-row limit
          let allSubmissionsData: any[] = [];
          let subPageFrom = 0;
          const subPageSize = 1000;
          let subHasMore = true;
          while (subHasMore) {
            let pageQuery = freshClient
              .from('wellen_submissions')
              .select('quantity, item_type, item_id, value_per_unit, artikel_nr, order_quantity, order_unit, order_unit_price, ve_size, price_year, price_quarter, price_source_id')
              .eq('welle_id', welle.id);
            if (glFilter.length > 0) {
              pageQuery = pageQuery.in('gebietsleiter_id', glFilter);
            }
            const { data: pageData } = await pageQuery.range(subPageFrom, subPageFrom + subPageSize - 1);
            if (pageData && pageData.length > 0) {
              allSubmissionsData = [...allSubmissionsData, ...pageData];
              subPageFrom += subPageSize;
              subHasMore = pageData.length === subPageSize;
            } else {
              subHasMore = false;
            }
          }
          
          for (const sub of allSubmissionsData) {
            if (sub.item_type === 'display') {
              const display = displays.find(d => d.id === sub.item_id);
              if (display) {
                currentValue += sub.quantity * (sub.value_per_unit ?? display.item_value ?? 0);
              }
            } else if (sub.item_type === 'kartonware') {
              const kw = kartonware.find(k => k.id === sub.item_id);
              if (kw) {
                currentValue += sub.quantity * (sub.value_per_unit ?? kw.item_value ?? 0);
              }
            } else if (sub.item_type === 'palette' || sub.item_type === 'schuette') {
              currentValue += sub.quantity * (sub.value_per_unit || 0);
            } else if (sub.item_type === 'einzelprodukt') {
              const ep = einzelprodukte.find(e => e.id === sub.item_id);
              // For wave-local items use item_value; for master products fall back to submitted value_per_unit
              currentValue += sub.quantity * (ep?.item_value || sub.value_per_unit || 0);
            }
          }
        }

        // Count unique participating GLs (exclude test GLs from count)
        const participatingGLs = new Set(
          (progressData || [])
            .filter(p => !testGLIds.has(p.gebietsleiter_id))
            .map(p => p.gebietsleiter_id)
        ).size;

        // Determine status - for Vorbesteller waves with kw_days, use KW-based status
        let status = welle.status === 'past' ? 'finished' : welle.status;
        
        // If wave has kw_days (Vorbesteller), override status based on KW selling period.
        // Archived waves ended in a closed year; their week numbers carry no year.
        if (isArchiveView) {
          status = 'finished';
        } else if (kwDaysData && Array.isArray(kwDaysData) && kwDaysData.length > 0) {
          const kwStatus = isWaveInKWSellPeriod(kwDaysData);
          if (kwStatus === 'before') {
            status = 'upcoming';
          } else if (kwStatus === 'active') {
            status = 'active';
          } else if (kwStatus === 'after') {
            status = 'finished';
          }
        }
        
        // Apply proportional goals when GL filter is active
        // Formula: GL Target = Total Target × (GL's Markets in Wave / Total Markets in Wave)
        const proportionalDisplayTarget = glFilter.length > 0 
          ? Math.ceil(displayTarget * glGoalRatio) 
          : displayTarget;
        const proportionalKartonwareTarget = glFilter.length > 0 
          ? Math.ceil(kartonwareTarget * glGoalRatio) 
          : kartonwareTarget;
        const proportionalGoalValue = glFilter.length > 0 && welle.goal_value
          ? Math.round(welle.goal_value * glGoalRatio * 100) / 100
          : welle.goal_value;

        // For foto-only waves, count uploaded photos
        let photoCount = 0;
        if (welle.foto_only) {
          let photoQuery = freshClient
            .from('wellen_photos')
            .select('id', { count: 'exact', head: true })
            .eq('welle_id', welle.id);
          if (glFilter.length > 0) {
            photoQuery = photoQuery.in('gebietsleiter_id', glFilter);
          }
          const { count: pCount } = await photoQuery;
          photoCount = pCount || 0;
        }

        return {
          id: welle.id,
          name: welle.name,
          startDate: welle.start_date,
          endDate: welle.end_date,
          status,
          goalType: welle.goal_type,
          goalPercentage: welle.goal_percentage,
          goalValue: proportionalGoalValue,
          currentValue: Math.round(currentValue * 100) / 100,
          displayCount,
          displayTarget: proportionalDisplayTarget,
          kartonwareCount,
          kartonwareTarget: proportionalKartonwareTarget,
          assignedMarkets: glFilter.length > 0 ? glWaveMarketCount : allWaveMarketsCount,
          participatingGLs,
          fotoOnly: welle.foto_only || false,
          noLimitWelle: welle.no_limit_welle || false,
          fotoEnabled: welle.foto_enabled || false,
          photoCount
        };
      }
    );

    console.log(`✅ Fetched ${wavesProgress.length} waves for dashboard`);
    res.json(wavesProgress);
  } catch (error: any) {
    if (sendArchiveScopeError(res, error)) return;
    console.error('❌ Error fetching waves:');
    sendInternalError(res);
  }
});

// ============================================================================
// GET ALL WELLEN
// ============================================================================
router.get('/', async (req: AuthRequest, res: Response) => {
  try {
    // Use a fresh client to avoid any potential caching issues
    const freshClient = createFreshClient();
    // Admin lists leave waves of closed years out; ?archive=<id> returns
    // exactly the waves of that year. GL requests are never filtered.
    const archiveScope = await resolveArchiveScope(req, freshClient);
    const isArchiveView = archiveScope.kind === 'archive';
    
    // Fetch all wellen
    const { data: wellen, error: wellenError } = await applyWaveArchiveScope(freshClient
      .from('wellen')
      .select(WELLE_SELECT_COLUMNS)
      .eq('is_deleted', false), archiveScope)
      .order('created_at', { ascending: false });

    if (wellenError) {
      console.error('❌ Wellen query error:');
      throw wellenError;
    }
    
    console.log(`✅ Fetched ${wellen?.length || 0} wellen`);

    // For each welle, fetch related data (all using fresh client)
    const wellenWithDetails = await mapInBatches(
      wellen || [], isArchiveView ? 4 : Number.MAX_SAFE_INTEGER, async (welle) => {
        // Fetch displays
        const { data: displays } = await freshClient
          .from('wellen_displays')
          .select(WELLE_DISPLAY_SELECT_COLUMNS)
          .eq('welle_id', welle.id)
          .order('display_order', { ascending: true });

        // Fetch kartonware
        const { data: kartonware } = await freshClient
          .from('wellen_kartonware')
          .select(WELLE_KARTONWARE_SELECT_COLUMNS)
          .eq('welle_id', welle.id)
          .order('kartonware_order', { ascending: true });

        // Fetch einzelprodukte
        const { data: einzelprodukte } = await freshClient
          .from('wellen_einzelprodukte')
          .select(WELLE_EINZELPRODUKT_SELECT_COLUMNS)
          .eq('welle_id', welle.id)
          .order('einzelprodukt_order', { ascending: true });

        // Fetch foto tags
        const { data: fotoTagsData } = await freshClient
          .from('wellen_photo_tags')
          .select(WELLE_PHOTO_TAG_SELECT_COLUMNS)
          .eq('welle_id', welle.id);

        // Fetch palettes with their products
        const { data: paletten, error: palError } = await freshClient
          .from('wellen_paletten')
          .select(WELLE_PALETTE_SELECT_COLUMNS)
          .eq('welle_id', welle.id)
          .order('palette_order', { ascending: true });
        console.log(`Fetched palettes for welle ${welle.id}:`, paletten?.length || 0);
        if (palError) {
          console.error(`Palette fetch failed for welle ${welle.id}:`);
        }

        // Fetch palette products for each palette
        const palettenWithProducts = await Promise.all(
          (paletten || []).map(async (palette) => {
            const { data: products } = await freshClient
              .from('wellen_paletten_products')
              .select(WELLE_PALETTE_PRODUCT_SELECT_COLUMNS)
              .eq('palette_id', palette.id)
              .order('product_order', { ascending: true });
            
            return {
              ...palette,
              products: products || []
            };
          })
        );

        // Fetch schütten with their products
        const { data: schuetten, error: schError } = await freshClient
          .from('wellen_schuetten')
          .select(WELLE_SCHUETTE_SELECT_COLUMNS)
          .eq('welle_id', welle.id)
          .order('schuette_order', { ascending: true });
        console.log(`Fetched schuetten for welle ${welle.id}:`, schuetten?.length || 0);
        if (schError) {
          console.error(`Schuetten fetch failed for welle ${welle.id}:`);
        }

        // Fetch schütte products for each schütte
        const schuettenWithProducts = await Promise.all(
          (schuetten || []).map(async (schuette) => {
            const { data: products } = await freshClient
              .from('wellen_schuetten_products')
              .select(WELLE_SCHUETTE_PRODUCT_SELECT_COLUMNS)
              .eq('schuette_id', schuette.id)
              .order('product_order', { ascending: true });
            
            return {
              ...schuette,
              products: products || []
            };
          })
        );

        // Fetch KW days
        const { data: kwDays } = await freshClient
          .from('wellen_kw_days')
          .select(WELLE_KW_DAY_SELECT_COLUMNS)
          .eq('welle_id', welle.id)
          .order('kw_order', { ascending: true });

        // Fetch assigned market IDs
        const welleMarkets = await fetchAllWelleMarketsByWelleId(freshClient, welle.id);
        
        // Count unique GLs that have markets assigned in this wave
        let glsWithMarketsInWave = 0;
        const waveMarketIds = (welleMarkets || []).map(wm => wm.market_id);
        if (waveMarketIds.length > 0) {
          const { data: marketsWithGL } = await freshClient
            .from('markets')
            .select('gebietsleiter_id')
            .in('id', waveMarketIds)
            .not('gebietsleiter_id', 'is', null);
          
          const uniqueGLsInWave = new Set((marketsWithGL || []).map(m => m.gebietsleiter_id));
          glsWithMarketsInWave = uniqueGLsInWave.size;
        }

        // Calculate progress aggregates from submissions
        const { data: rawProgressData } = await freshClient
          .from('wellen_submissions')
          .select('welle_id, gebietsleiter_id, item_type, item_id, quantity, value_per_unit, artikel_nr, order_quantity, order_unit, order_unit_price, ve_size, price_year, price_quarter, price_source_id')
          .eq('welle_id', welle.id);

        const progressData = aggregateSubmissions(rawProgressData || []);
        const uniqueGLs = new Set(progressData.map(p => p.gebietsleiter_id)).size;

        // Use stored types if available, otherwise derive from what items exist (backward compatibility)
        let types: ('display' | 'kartonware' | 'palette' | 'schuette' | 'einzelprodukt')[] = [];
        if (welle.types && Array.isArray(welle.types) && welle.types.length > 0) {
          // Use stored types from database
          types = welle.types;
        } else {
          // Fallback: derive types based on what items exist
          if (displays && displays.length > 0) types.push('display');
          if (kartonware && kartonware.length > 0) types.push('kartonware');
          if (palettenWithProducts && palettenWithProducts.length > 0) types.push('palette');
          if (schuettenWithProducts && schuettenWithProducts.length > 0) types.push('schuette');
          if (einzelprodukte && einzelprodukte.length > 0) types.push('einzelprodukt');
        }

        // Determine status - for Vorbesteller waves with kw_days, use KW-based status (same logic as dashboard)
        let finalStatus = welle.status;
        if (isArchiveView) {
          // Archived waves ended in a closed year; their week numbers carry no year.
          finalStatus = 'past';
        } else if (kwDays && Array.isArray(kwDays) && kwDays.length > 0) {
          const kwStatus = isWaveInKWSellPeriod(kwDays);
          if (kwStatus === 'before') {
            finalStatus = 'upcoming';
          } else if (kwStatus === 'active') {
            finalStatus = 'active';
          } else if (kwStatus === 'after') {
            finalStatus = 'past';
          }
        }

        return {
          id: welle.id,
          name: welle.name,
          image: welle.image_url,
          startDate: welle.start_date,
          endDate: welle.end_date,
          types, // Derived from displays/kartonware/palettes/schuetten
          status: finalStatus,
          goalType: welle.goal_type,
          goalPercentage: welle.goal_percentage,
          goalValue: welle.goal_value,
          displayCount: displays?.length || 0,
          kartonwareCount: kartonware?.length || 0,
          paletteCount: palettenWithProducts?.length || 0,
          schutteCount: schuettenWithProducts?.length || 0,
          einzelproduktCount: einzelprodukte?.length || 0,
          displays: (displays || []).map(d => ({
            id: d.id,
            name: d.name,
            targetNumber: d.target_number,
            currentNumber: (progressData || [])
              .filter(p => p.item_type === 'display' && p.item_id === d.id)
              .reduce((sum, p) => sum + p.current_number, 0),
            picture: d.picture_url,
            ...catalogItemMeta(d),
            currentValue: (progressData || []).filter(p => p.item_type === 'display' && p.item_id === d.id).reduce((sum,p)=>sum+aggregateValue(p,d.item_value),0),
            itemValue: d.item_value,
            ve: d.ve ?? d.ve_size ?? d.vpe ?? null
          })),
          kartonwareItems: (kartonware || []).map(k => ({
            id: k.id,
            name: k.name,
            targetNumber: k.target_number,
            currentNumber: (progressData || [])
              .filter(p => p.item_type === 'kartonware' && p.item_id === k.id)
              .reduce((sum, p) => sum + p.current_number, 0),
            picture: k.picture_url,
            ...catalogItemMeta(k),
            currentValue: (progressData || []).filter(p => p.item_type === 'kartonware' && p.item_id === k.id).reduce((sum,p)=>sum+aggregateValue(p,k.item_value),0),
            itemValue: k.item_value,
            ve: k.ve ?? k.ve_size ?? k.vpe ?? null
          })),
          paletteItems: palettenWithProducts.map(p => ({
            id: p.id,
            name: p.name,
            size: p.size,
            picture: p.picture_url,
            products: p.products.map((prod: any) => ({
              id: prod.id,
              name: prod.name,
              valuePerVE: prod.value_per_ve,
              ve: prod.ve,
              ean: prod.ean
            }))
          })),
          schutteItems: schuettenWithProducts.map(s => ({
            id: s.id,
            name: s.name,
            size: s.size,
            picture: s.picture_url,
            products: s.products.map((prod: any) => ({
              id: prod.id,
              name: prod.name,
              valuePerVE: prod.value_per_ve,
              ve: prod.ve,
              ean: prod.ean
            }))
          })),
          einzelproduktItems: (einzelprodukte || []).map(e => ({
            id: e.id,
            name: e.name,
            targetNumber: e.target_number,
            currentNumber: (progressData || [])
              .filter(p => p.item_type === 'einzelprodukt' && p.item_id === e.id)
              .reduce((sum, p) => sum + p.current_number, 0),
            picture: e.picture_url,
            ...catalogItemMeta(e),
            currentValue: (progressData || []).filter(p => p.item_type === 'einzelprodukt' && p.item_id === e.id).reduce((sum,p)=>sum+aggregateValue(p,e.item_value),0),
            itemValue: e.item_value,
            artikelNr: e.artikel_nr || null,
            ve: e.ve ?? e.ve_size ?? e.vpe ?? null
          })),
          kwDays: (kwDays || []).map(kw => ({
            kw: kw.kw,
            days: kw.days
          })),
          assignedMarketIds: (welleMarkets || []).map(wm => wm.market_id),
          assignedMarketCount: (welleMarkets || []).length,
          participatingGLs: uniqueGLs,
          totalGLs: glsWithMarketsInWave,
          fotoEnabled: welle.foto_enabled || false,
          fotoHeader: welle.foto_header || null,
          fotoDescription: welle.foto_description || null,
          fotoTags: (fotoTagsData || []).map(t => ({ id: t.id, name: t.tag_name, type: t.tag_type })),
          fotoOnly: welle.foto_only || false,
          catalogPricingRequired: welle.catalog_pricing_required,
          noLimitWelle: welle.no_limit_welle || false,
          // Value from submissions for items no longer present in wellen_displays / kartonware / einzelprodukte
          // (products hard-deleted before soft-delete was introduced)
          orphanedValueCurrent: (() => {
            const knownIds = new Set([
              ...(displays || []).map((d: any) => d.id),
              ...(kartonware || []).map((k: any) => k.id),
              ...(einzelprodukte || []).map((e: any) => e.id),
            ]);
            return (progressData || [])
              .filter(p => ['display', 'kartonware', 'einzelprodukt'].includes(p.item_type) && !knownIds.has(p.item_id))
              .reduce((sum, p) => sum + (aggregateValue(p)), 0);
          })()
        };
      }
    );

    res.json(wellenWithDetails);
  } catch (error: any) {
    if (sendArchiveScopeError(res, error)) return;
    console.error('❌ Error fetching wellen:');
    sendInternalError(res);
  }
});

// ============================================================================
// PHOTOS: Upload, list, delete welle photos
// (Must be before /:id to avoid matching "photos" as an ID)
// ============================================================================

type AdminPhotoSource = 'fotowelle' | 'fotofragen';

type AdminPhotoFilters = {
  source: 'all' | AdminPhotoSource;
  welleId?: string;
  fragebogenId?: string;
  glId?: string;
  marketId?: string;
  tags: string[];
  startDate?: string;
  endDate?: string;
};

type AdminPhotoRow = {
  id: string;
  source: AdminPhotoSource;
  welleId: string;
  welleName: string;
  fragebogenId: string;
  fragebogenName: string;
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
  tags: string[];
  comment: string | null;
  createdAt: string;
};

const ADMIN_PHOTO_PAGE_SIZE = 1000;
const ADMIN_PHOTO_LOOKUP_CHUNK_SIZE = 250;

function parseAdminPhotoSource(value: unknown): 'all' | AdminPhotoSource {
  const source = String(value || '').trim().toLowerCase();
  if (source === 'fotowelle' || source === 'fotofragen' || source === 'all') return source;
  return 'all';
}

function parsePhotoTagFilter(tagsValue: unknown, singleTagValue: unknown): string[] {
  const fromTags = String(tagsValue || '')
    .split(',')
    .map(t => t.trim())
    .filter(Boolean);
  if (fromTags.length > 0) return Array.from(new Set(fromTags));
  const single = String(singleTagValue || '').trim();
  return single ? [single] : [];
}

function sanitizePhotoExportSegment(value: string, maxLength: number = 80): string {
  return String(value || '')
    .trim()
    .replace(/[^a-zA-Z0-9äöüÄÖÜß\-_. ]/g, '_')
    .replace(/\s+/g, ' ')
    .slice(0, maxLength);
}

function inferPhotoExportExtension(photoUrl: string, contentType?: string | null): string {
  try {
    const pathname = new URL(photoUrl).pathname;
    const ext = pathname.split('.').pop()?.toLowerCase()?.replace(/[^a-z0-9]/g, '');
    if (ext) return ext;
  } catch {
    // ignore malformed URLs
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

async function fetchPhotoForExport(
  photoUrl: string,
  timeoutMs: number = 15000
): Promise<{ buffer: Buffer; contentType: string | null } | null> {
  let parsedUrl: URL;
  try {
    parsedUrl = new URL(photoUrl);
  } catch {
    return null;
  }

  if (parsedUrl.protocol !== 'http:' && parsedUrl.protocol !== 'https:') {
    return null;
  }

  const controller = new AbortController();
  const timeoutHandle = setTimeout(() => controller.abort(), timeoutMs);

  try {
    const response = await fetch(parsedUrl.toString(), { signal: controller.signal });
    if (!response.ok) {
      return null;
    }

    const contentType = response.headers.get('content-type');
    const buffer = Buffer.from(await response.arrayBuffer());
    if (buffer.length === 0) {
      return null;
    }

    return { buffer, contentType };
  } catch {
    return null;
  } finally {
    clearTimeout(timeoutHandle);
  }
}

function buildAdminPhotoExportFileName(photo: AdminPhotoRow, sequence: number, extension: string): string {
  const safeExt = sanitizePhotoExportSegment(extension || 'jpg') || 'jpg';
  const baseName = buildAdminPhotoExportBaseName(photo);
  const sequencePart = sequence > 1 ? `_${sequence}` : '';
  return `${baseName}${sequencePart}.${safeExt}`;
}

function buildAdminPhotoExportBaseName(photo: AdminPhotoRow): string {
  const glPart = getAdminPhotoGlNameSegment(photo.glName);
  const marketPart = sanitizePhotoExportSegment(photo.marketName || photo.marketAddressLine || 'Unbekannt', 45);
  const postalCodePart = sanitizePhotoExportSegment(photo.marketPostalCode || '', 12);
  const streetPart = sanitizePhotoExportSegment(photo.marketAddressLine || photo.marketAddress || '', 45);

  return [glPart, marketPart, postalCodePart, streetPart]
    .filter(Boolean)
    .join('_') || 'Foto';
}

function getAdminPhotoGlNameSegment(glName: string): string {
  const parts = String(glName || '').trim().split(/\s+/).filter(Boolean);
  const lastName = parts.length > 1 ? parts[parts.length - 1] : parts[0];
  return sanitizePhotoExportSegment(lastName || 'Unbekannt', 32);
}

function hasAllTags(photoTags: string[] | null | undefined, selectedTags: string[]): boolean {
  if (selectedTags.length === 0) return true;
  if (!photoTags || photoTags.length === 0) return false;
  const normalized = new Set(photoTags.map(tag => String(tag).toLowerCase()));
  return selectedTags.every(tag => normalized.has(String(tag).toLowerCase()));
}

async function createZipArchiver() {
  // Keep ESM dynamic import at runtime even though backend compiles to CommonJS.
  const archiverModule = await (new Function('specifier', 'return import(specifier)') as (specifier: string) => Promise<any>)('archiver');
  const ZipArchive = (archiverModule as any).ZipArchive;
  return new ZipArchive({ zlib: { level: 0 } });
}

async function fetchAdminRowsByIdChunks(
  freshClient: ReturnType<typeof createFreshClient>,
  table: string,
  selectCols: string,
  ids: string[]
): Promise<any[]> {
  const rows: any[] = [];
  const uniqueIds = Array.from(new Set(ids.filter(Boolean)));

  for (const idChunk of chunkArray(uniqueIds, ADMIN_PHOTO_LOOKUP_CHUNK_SIZE)) {
    const { data, error } = await freshClient
      .from(table)
      .select(selectCols)
      .in('id', idChunk);
    if (error) throw error;
    rows.push(...(data || []));
  }

  return rows;
}

async function fetchPagedWellenPhotoRows(
  freshClient: ReturnType<typeof createFreshClient>,
  filters: AdminPhotoFilters,
  includeAllDates: boolean = false
): Promise<any[]> {
  const rows: any[] = [];

  for (let offset = 0; ; offset += ADMIN_PHOTO_PAGE_SIZE) {
    let query = freshClient
      .from('wellen_photos')
      .select('id, welle_id, gebietsleiter_id, market_id, photo_url, tags, comment, created_at')
      .order('created_at', { ascending: false })
      .order('id', { ascending: false })
      .range(offset, offset + ADMIN_PHOTO_PAGE_SIZE - 1);

    if (filters.welleId) query = query.eq('welle_id', filters.welleId);
    if (filters.glId) query = query.eq('gebietsleiter_id', filters.glId);
    if (filters.marketId) query = query.eq('market_id', filters.marketId);
    if (filters.tags.length > 0) query = query.contains('tags', filters.tags);
    if (filters.startDate) query = query.gte('created_at', `${filters.startDate}T00:00:00`);
    if (filters.endDate) query = query.lte('created_at', `${filters.endDate}T23:59:59`);

    if (!includeAllDates && !filters.welleId && !filters.startDate && !filters.endDate) {
      const sixMonthsAgo = new Date();
      sixMonthsAgo.setMonth(sixMonthsAgo.getMonth() - 6);
      query = query.gte('created_at', sixMonthsAgo.toISOString());
    }

    const { data, error } = await query;
    if (error) throw error;

    const pageRows = data || [];
    rows.push(...pageRows);
    if (pageRows.length < ADMIN_PHOTO_PAGE_SIZE) break;
  }

  return rows;
}

async function fetchWellenPhotoPage(
  freshClient: ReturnType<typeof createFreshClient>,
  filters: AdminPhotoFilters,
  offset: number,
  limit: number
): Promise<{ rows: any[]; total: number }> {
  let query = freshClient
    .from('wellen_photos')
    .select('id, welle_id, gebietsleiter_id, market_id, photo_url, tags, comment, created_at', { count: 'exact' })
    .order('created_at', { ascending: false })
    .order('id', { ascending: false })
    .range(offset, offset + limit - 1);

  if (filters.welleId) query = query.eq('welle_id', filters.welleId);
  if (filters.glId) query = query.eq('gebietsleiter_id', filters.glId);
  if (filters.marketId) query = query.eq('market_id', filters.marketId);
  if (filters.tags.length > 0) query = query.contains('tags', filters.tags);
  if (filters.startDate) query = query.gte('created_at', `${filters.startDate}T00:00:00`);
  if (filters.endDate) query = query.lte('created_at', `${filters.endDate}T23:59:59`);
  if (!filters.welleId && !filters.startDate && !filters.endDate) {
    const sixMonthsAgo = new Date();
    sixMonthsAgo.setMonth(sixMonthsAgo.getMonth() - 6);
    query = query.gte('created_at', sixMonthsAgo.toISOString());
  }

  const { data, count, error } = await query;
  if (error) throw error;
  return { rows: data || [], total: count || 0 };
}

async function fetchWellenPhotoRowsForAdmin(
  freshClient: ReturnType<typeof createFreshClient>,
  filters: AdminPhotoFilters,
  selectedRows?: any[],
  signUrls: boolean = true
): Promise<AdminPhotoRow[]> {
  const data = selectedRows ?? await fetchPagedWellenPhotoRows(freshClient, filters);

  const welleIds = Array.from(new Set((data || []).map((p: any) => p.welle_id).filter(Boolean)));
  const glIds = Array.from(new Set((data || []).map((p: any) => p.gebietsleiter_id).filter(Boolean)));
  const marketIds = Array.from(new Set((data || []).map((p: any) => p.market_id).filter(Boolean)));

  const [wellenData, glData, marketData] = await Promise.all([
    welleIds.length > 0
      ? fetchAdminRowsByIdChunks(freshClient, 'wellen', 'id,name', welleIds)
      : Promise.resolve([] as any[]),
    glIds.length > 0
      ? fetchAdminRowsByIdChunks(freshClient, 'gebietsleiter', 'id,name', glIds)
      : Promise.resolve([] as any[]),
    marketIds.length > 0
      ? fetchAdminRowsByIdChunks(freshClient, 'markets', 'id,name,chain,address,city,postal_code', marketIds)
      : Promise.resolve([] as any[])
  ]);

  const welleMap = new Map((wellenData || []).map((w: any) => [w.id, w.name]));
  const glMap = new Map((glData || []).map((g: any) => [g.id, g.name]));
  const marketMap = new Map((marketData || []).map((m: any) => [m.id, m]));

  return Promise.all((data || []).map(async (photo: any) => {
    const market = marketMap.get(photo.market_id) || {};
    const marketAddressLine = String((market as any).address || '');
    const marketPostalCode = String((market as any).postal_code || '');
    const marketCity = String((market as any).city || '');
    const marketAddress = [marketAddressLine, [marketPostalCode, marketCity].filter(Boolean).join(' ')].filter(Boolean).join(', ');
    const signedPhoto = signUrls
      ? await createSignedWellenPhotoUrl(freshClient, photo.photo_url)
      : { url: String(photo.photo_url || '') };

    return {
      id: photo.id,
      source: 'fotowelle',
      welleId: photo.welle_id || '',
      welleName: welleMap.get(photo.welle_id) || '',
      fragebogenId: '',
      fragebogenName: '',
      glId: photo.gebietsleiter_id || '',
      glName: glMap.get(photo.gebietsleiter_id) || '',
      marketId: photo.market_id || '',
      marketName: String((market as any).name || ''),
      marketChain: String((market as any).chain || ''),
      marketAddressLine,
      marketPostalCode,
      marketCity,
      marketAddress,
      photoUrl: signedPhoto.url,
      tags: photo.tags || [],
      comment: photo.comment || null,
      createdAt: photo.created_at
    };
  }));
}

async function fetchFragebogenPhotoRowsForAdmin(
  freshClient: ReturnType<typeof createFreshClient>,
  filters: AdminPhotoFilters
): Promise<AdminPhotoRow[]> {
  const answerRows: any[] = [];
  const sixMonthsAgo = new Date();
  sixMonthsAgo.setMonth(sixMonthsAgo.getMonth() - 6);
  for (let offset = 0; ; offset += ADMIN_PHOTO_PAGE_SIZE) {
    let answersQuery = freshClient
      .from('fb_response_answers')
      .select('id,question_id,answer_file_url,answer_json,answered_at,response:fb_responses!inner(id,fragebogen_id,gebietsleiter_id,market_id)')
      .eq('question_type', 'photo_upload')
      .gte('answered_at', sixMonthsAgo.toISOString())
      .order('answered_at', { ascending: false })
      .order('id', { ascending: false })
      .range(offset, offset + ADMIN_PHOTO_PAGE_SIZE - 1);

    if (filters.fragebogenId) answersQuery = answersQuery.eq('response.fragebogen_id', filters.fragebogenId);
    if (filters.glId) answersQuery = answersQuery.eq('response.gebietsleiter_id', filters.glId);
    if (filters.marketId) answersQuery = answersQuery.eq('response.market_id', filters.marketId);
    if (filters.startDate) answersQuery = answersQuery.gte('answered_at', `${filters.startDate}T00:00:00`);
    if (filters.endDate) answersQuery = answersQuery.lte('answered_at', `${filters.endDate}T23:59:59`);

    const { data, error } = await answersQuery;
    if (error) throw error;
    answerRows.push(...(data || []).filter((answer: any) =>
      (Array.isArray(answer.answer_json) && answer.answer_json.some((url: unknown) => typeof url === 'string' && url.trim()))
      || (typeof answer.answer_file_url === 'string' && answer.answer_file_url.trim())
    ));
    if (!data || data.length < ADMIN_PHOTO_PAGE_SIZE) break;
  }

  if (answerRows.length === 0) return [];
  const responses = answerRows.map((answer: any) => answer.response).filter(Boolean);
  const fragebogenIds = Array.from(new Set(responses.map((r: any) => r.fragebogen_id).filter(Boolean)));
  const glIds = Array.from(new Set(responses.map((r: any) => r.gebietsleiter_id).filter(Boolean)));
  const marketIds = Array.from(new Set(responses.map((r: any) => r.market_id).filter(Boolean)));

  const [frageboegen, users, markets] = await Promise.all([
    fragebogenIds.length > 0
      ? fetchAdminRowsByIdChunks(freshClient, 'fb_fragebogen', 'id,name', fragebogenIds)
      : Promise.resolve([] as any[]),
    glIds.length > 0
      ? fetchAdminRowsByIdChunks(freshClient, 'users', 'id,first_name,last_name', glIds)
      : Promise.resolve([] as any[]),
    marketIds.length > 0
      ? fetchAdminRowsByIdChunks(freshClient, 'markets', 'id,name,chain,address,city,postal_code', marketIds)
      : Promise.resolve([] as any[])
  ]);

  const fragebogenMap = new Map(frageboegen.map((fb: any) => [fb.id, fb.name]));
  const userMap = new Map(
    users.map((u: any) => [u.id, `${u.first_name || ''} ${u.last_name || ''}`.trim() || 'Unbekannt'])
  );
  const marketMap = new Map(markets.map((m: any) => [m.id, m]));

  return answerRows.flatMap((answer: any) => {
    const response = answer.response || {};
    const market = marketMap.get((response as any).market_id) || {};
    const marketAddressLine = String((market as any).address || '');
    const marketPostalCode = String((market as any).postal_code || '');
    const marketCity = String((market as any).city || '');
    const marketAddress = [marketAddressLine, [marketPostalCode, marketCity].filter(Boolean).join(' ')].filter(Boolean).join(', ');

    const photoUrls = Array.isArray(answer.answer_json) && answer.answer_json.length > 0
      ? answer.answer_json.filter((url: unknown): url is string => typeof url === 'string' && url.trim().length > 0)
      : [String(answer.answer_file_url || '')].filter(Boolean);
    return photoUrls.map((photoUrl: string, index: number) => ({
      id: `${answer.id}:${index}`,
      source: 'fotofragen',
      welleId: '',
      welleName: '',
      fragebogenId: (response as any).fragebogen_id || '',
      fragebogenName: fragebogenMap.get((response as any).fragebogen_id) || '',
      glId: (response as any).gebietsleiter_id || '',
      glName: userMap.get((response as any).gebietsleiter_id) || 'Unbekannt',
      marketId: (response as any).market_id || '',
      marketName: String((market as any).name || ''),
      marketChain: String((market as any).chain || ''),
      marketAddressLine,
      marketPostalCode,
      marketCity,
      marketAddress,
      photoUrl,
      tags: [],
      comment: null,
      createdAt: answer.answered_at || ''
    } as AdminPhotoRow));
  });
}

async function fetchAdminPhotoRows(
  freshClient: ReturnType<typeof createFreshClient>,
  filters: AdminPhotoFilters
): Promise<AdminPhotoRow[]> {
  const loadWellen = filters.source === 'all' || filters.source === 'fotowelle';
  const loadFragebogen = !filters.welleId && filters.tags.length === 0
    && (filters.source === 'all' || filters.source === 'fotofragen');

  const [wellenRows, fragebogenRows] = await Promise.all([
    loadWellen ? fetchWellenPhotoRowsForAdmin(freshClient, filters) : Promise.resolve([] as AdminPhotoRow[]),
    loadFragebogen ? fetchFragebogenPhotoRowsForAdmin(freshClient, filters) : Promise.resolve([] as AdminPhotoRow[])
  ]);

  const merged = [...wellenRows, ...fragebogenRows]
    .filter(row => hasAllTags(row.tags, filters.tags))
    .sort((a, b) => {
      const tA = new Date(a.createdAt).getTime();
      const tB = new Date(b.createdAt).getTime();
      return tB - tA;
    });

  const selected = filters.source === 'all' ? merged : merged.filter(row => row.source === filters.source);
  return Promise.all(selected.map(async row => row.source === 'fotofragen'
    ? { ...row, photoUrl: await createSignedAdminFragebogenPhotoUrl(freshClient, row.photoUrl) }
    : row));
}

async function signAdminPhotoPage(
  freshClient: ReturnType<typeof createFreshClient>,
  rows: AdminPhotoRow[]
): Promise<AdminPhotoRow[]> {
  return Promise.all(rows.map(async row => {
    if (row.source === 'fotofragen') {
      return { ...row, photoUrl: await createSignedAdminFragebogenPhotoUrl(freshClient, row.photoUrl) };
    }
    const signed = await createSignedWellenPhotoUrl(freshClient, row.photoUrl, true);
    return { ...row, photoUrl: signed.url };
  }));
}

async function fetchAdminPhotoPage(
  freshClient: ReturnType<typeof createFreshClient>,
  filters: AdminPhotoFilters,
  offset: number,
  limit: number
): Promise<{ photos: AdminPhotoRow[]; total: number }> {
  const loadWellen = filters.source !== 'fotofragen';
  // A selected Fotowelle or photo tag can never match Fotofragen.
  const loadFragebogen = !filters.welleId && filters.tags.length === 0 && filters.source !== 'fotowelle';
  const fragebogenPromise = loadFragebogen
    ? fetchFragebogenPhotoRowsForAdmin(freshClient, filters)
    : Promise.resolve([] as AdminPhotoRow[]);
  const prefixLength = offset + limit;
  let waveRows: any[] = [];
  let waveTotal = 0;
  if (loadWellen) {
    if (filters.source === 'fotowelle' || filters.welleId || !loadFragebogen) {
      const page = await fetchWellenPhotoPage(freshClient, filters, offset, limit);
      waveRows = page.rows;
      waveTotal = page.total;
    } else {
      for (let from = 0; from < prefixLength; from += ADMIN_PHOTO_PAGE_SIZE) {
        const page = await fetchWellenPhotoPage(
          freshClient, filters, from, Math.min(ADMIN_PHOTO_PAGE_SIZE, prefixLength - from)
        );
        waveRows.push(...page.rows);
        waveTotal = page.total;
        if (page.rows.length < Math.min(ADMIN_PHOTO_PAGE_SIZE, prefixLength - from)) break;
      }
    }
  }

  const [wellenRows, fragebogenRows] = await Promise.all([
    waveRows.length ? fetchWellenPhotoRowsForAdmin(freshClient, filters, waveRows, false) : Promise.resolve([]),
    fragebogenPromise,
  ]);

  fragebogenRows.sort((a, b) => new Date(b.createdAt).getTime() - new Date(a.createdAt).getTime());
  const total = waveTotal + fragebogenRows.length;
  const selectedRows = loadFragebogen && loadWellen
    ? [...wellenRows, ...fragebogenRows]
        .sort((a, b) => new Date(b.createdAt).getTime() - new Date(a.createdAt).getTime())
        .slice(offset, prefixLength)
    : loadFragebogen ? fragebogenRows.slice(offset, prefixLength) : wellenRows;
  return { photos: await signAdminPhotoPage(freshClient, selectedRows), total };
}

async function fetchAdminPhotoFacets(freshClient: ReturnType<typeof createFreshClient>) {
  const filters: AdminPhotoFilters = { source: 'all', tags: [] };
  const [rawWellen, fragebogenRows, waveOptionsResult] = await Promise.all([
    fetchPagedWellenPhotoRows(freshClient, filters, true),
    fetchFragebogenPhotoRowsForAdmin(freshClient, filters),
    freshClient.from('wellen').select('id,name,start_date,end_date')
      .eq('foto_enabled', true).eq('is_deleted', false)
      .order('start_date', { ascending: false }),
  ]);
  if (waveOptionsResult.error) throw waveOptionsResult.error;
  const wellenRows = await fetchWellenPhotoRowsForAdmin(freshClient, filters, rawWellen, false);
  const allRows = [...wellenRows, ...fragebogenRows];
  const gls = new Map<string, string>();
  const markets = new Map<string, { id: string; name: string; fullAddress: string }>();
  const frageboegen = new Map<string, string>();
  const tags = new Set<string>();
  const glsBySource: Record<AdminPhotoSource, Map<string, string>> = {
    fotowelle: new Map(), fotofragen: new Map(),
  };
  for (const row of allRows) {
    if (row.glId && row.glName) {
      gls.set(row.glId, row.glName);
      glsBySource[row.source].set(row.glId, row.glName);
    }
    if (row.marketId && row.marketName) {
      markets.set(row.marketId, { id: row.marketId, name: row.marketName, fullAddress: row.marketAddress });
    }
    if (row.fragebogenId && row.fragebogenName) frageboegen.set(row.fragebogenId, row.fragebogenName);
    for (const tag of row.tags) tags.add(tag);
  }
  const mapGl = (items: Map<string, string>) => Array.from(items, ([id, name]) => ({ id, name }))
    .sort((a, b) => a.name.localeCompare(b.name, 'de'));
  return {
    waves: (waveOptionsResult.data || []).map((wave: any) => ({
      id: wave.id, name: wave.name, startDate: wave.start_date, endDate: wave.end_date,
    })),
    gls: mapGl(gls),
    glsBySource: { fotowelle: mapGl(glsBySource.fotowelle), fotofragen: mapGl(glsBySource.fotofragen) },
    markets: Array.from(markets.values()).sort((a, b) => a.name.localeCompare(b.name, 'de')),
    tags: Array.from(tags).sort((a, b) => a.localeCompare(b, 'de')),
    frageboegen: Array.from(frageboegen, ([id, name]) => ({ id, name }))
      .sort((a, b) => a.name.localeCompare(b.name, 'de')),
  };
}

router.post('/photos/upload', async (req: AuthRequest, res: Response) => {
  try {
    const { welle_id, gebietsleiter_id, market_id, photos, submission_batch_id } = req.body;
    const effectiveGlId = req.user?.role === 'admin' ? gebietsleiter_id : getAuthenticatedGlId(req.user);

    if (!welle_id || !effectiveGlId || !market_id || !photos || !Array.isArray(photos) || photos.length === 0) {
      return res.status(400).json({ error: 'Missing required fields: welle_id, gebietsleiter_id, market_id, photos' });
    }

    console.log(`Uploading ${photos.length} photos for welle ${welle_id}...`);
    const uploadedPhotos: any[] = [];

    for (const photo of photos) {
      let parsedPhoto;
      try {
        parsedPhoto = parseWellenPhotoImageData(photo.image);
      } catch {
        return res.status(400).json({ error: 'Unsupported wellen photo type' });
      }
      const { base64Data, mimeType, extension } = parsedPhoto;
      const buffer = Buffer.from(base64Data, 'base64');
      if (!buffer.length || buffer.length > WELLEN_PHOTO_MAX_BYTES) {
        return res.status(400).json({ error: 'Wellen photo is empty or too large' });
      }
      const today = new Date().toISOString().slice(0, 10);
      const filePath = `photos/${welle_id}/${today}/${randomUUID()}.${extension}`;

      const photoClient = createFreshClient();
      let { data: uploadData, error: uploadError } = await photoClient.storage
        .from(WELLEN_PHOTOS_BUCKET).upload(filePath, buffer, { contentType: mimeType, upsert: false });

      if (uploadError && isMissingBucketError(uploadError)) {
        await ensureWellenPhotosBucket(photoClient);
        const retryUpload = await photoClient.storage
          .from(WELLEN_PHOTOS_BUCKET).upload(filePath, buffer, { contentType: mimeType, upsert: false });
        uploadData = retryUpload.data;
        uploadError = retryUpload.error;
      }

      if (uploadError) { console.error('Photo upload error'); continue; }

      if (!uploadData?.path) { console.error('Photo upload returned no storage path'); continue; }
      const uploadedPath = uploadData.path;

      const { data: photoRecord, error: dbError } = await photoClient
        .from('wellen_photos')
        .insert({ welle_id, gebietsleiter_id: effectiveGlId, market_id, photo_url: uploadedPath, tags: photo.tags || [], comment: photo.comment || null, submission_batch_id: submission_batch_id || null })
        .select(WELLEN_PHOTO_SELECT_COLUMNS).single();

      if (dbError) { console.warn('Could not save photo record'); }
      else {
        const signedPhoto = await createSignedWellenPhotoUrl(photoClient, uploadedPath);
        uploadedPhotos.push({
          ...photoRecord,
          photo_url: signedPhoto.url,
          photoUrl: signedPhoto.url,
          photoPath: signedPhoto.path || uploadedPath
        });
      }
    }

    console.log(`✅ Uploaded ${uploadedPhotos.length}/${photos.length} photos`);
    res.json({ uploaded: uploadedPhotos.length, photos: uploadedPhotos });
  } catch (error: any) {
    console.error('Error uploading photos');
    sendInternalError(res);
  }
});

router.get('/photos/facets', requireAdminRead, async (req: AuthRequest, res: Response) => {
  try {
    const facets = await fetchAdminPhotoFacets(createFreshClient());
    res.setHeader('Cache-Control', req.user?.role === 'customer' ? 'no-store' : 'private, max-age=300');
    return res.json(facets);
  } catch (error) {
    console.error('Error fetching photo facets');
    return sendInternalError(res);
  }
});

router.get('/photos/:id/original-url', requireAdminRead, async (req: Request, res: Response) => {
  try {
    const freshClient = createFreshClient();
    const { data, error } = await freshClient.from('wellen_photos')
      .select('photo_url').eq('id', req.params.id).maybeSingle();
    if (error) throw error;
    if (!data) return res.status(404).json({ error: 'Photo not found' });
    const signed = await createSignedWellenPhotoUrl(freshClient, data.photo_url);
    res.setHeader('Cache-Control', 'no-store');
    return res.json({ url: signed.url });
  } catch (error) {
    console.error('Error fetching original photo URL');
    return sendInternalError(res);
  }
});

router.get('/photos', requireAdminRead, async (req: Request, res: Response) => {
  try {
    const { welle_id, fragebogen_id, gl_id, market_id, tag, tags, source, start_date, end_date, limit: limitParam, offset: offsetParam } = req.query;
    const parsedSource = parseAdminPhotoSource(source);
    const selectedTags = parsePhotoTagFilter(tags, tag);
    const limit = Math.max(1, Math.min(100, Number(limitParam) || 30));
    const offset = Math.max(0, Number(offsetParam) || 0);
    const freshClient = createFreshClient();

    const page = await fetchAdminPhotoPage(freshClient, {
      source: parsedSource,
      welleId: typeof welle_id === 'string' ? welle_id : undefined,
      fragebogenId: typeof fragebogen_id === 'string' ? fragebogen_id : undefined,
      glId: typeof gl_id === 'string' ? gl_id : undefined,
      marketId: typeof market_id === 'string' ? market_id : undefined,
      tags: selectedTags,
      startDate: typeof start_date === 'string' ? start_date : undefined,
      endDate: typeof end_date === 'string' ? end_date : undefined
    }, offset, limit);

    res.setHeader('Cache-Control', 'no-store');
    res.json(page);
  } catch (error: any) {
    console.error('Error fetching photos');
    sendInternalError(res);
  }
});

router.get('/photos/export.zip', requireAdminRead, async (req: Request, res: Response) => {
  try {
    const { welle_id, fragebogen_id, gl_id, market_id, tag, tags, source, start_date, end_date, zip_name } = req.query;
    const parsedSource = parseAdminPhotoSource(source);
    const selectedTags = parsePhotoTagFilter(tags, tag);
    const freshClient = createFreshClient();

    const allRows = await fetchAdminPhotoRows(freshClient, {
      source: parsedSource,
      welleId: typeof welle_id === 'string' ? welle_id : undefined,
      fragebogenId: typeof fragebogen_id === 'string' ? fragebogen_id : undefined,
      glId: typeof gl_id === 'string' ? gl_id : undefined,
      marketId: typeof market_id === 'string' ? market_id : undefined,
      tags: selectedTags,
      startDate: typeof start_date === 'string' ? start_date : undefined,
      endDate: typeof end_date === 'string' ? end_date : undefined
    });

    if (allRows.length === 0) {
      return res.status(404).json({ error: 'Keine Fotos für die aktuellen Filter gefunden.' });
    }

    const defaultName = `Fotos_${new Date().toISOString().slice(0, 10)}`;
    const requestedName = typeof zip_name === 'string' ? zip_name : defaultName;
    const zipBaseName = sanitizePhotoExportSegment(requestedName) || defaultName;

    res.setHeader('Content-Type', 'application/zip');
    res.setHeader('Content-Disposition', `attachment; filename="${zipBaseName}.zip"`);

    const archive = await createZipArchiver();
    archive.on('warning', (warning: unknown) => {
      console.warn('Photo export ZIP warning');
    });
    archive.on('error', (archiveError: unknown) => {
      console.error('Photo export ZIP error');
      if (!res.headersSent) {
        res.status(500).json({ error: 'ZIP konnte nicht erstellt werden.' });
      } else {
        res.end();
      }
    });

    archive.pipe(res);

    const duplicateCounts: Record<string, number> = {};
    let appendedFiles = 0;

    const PHOTO_EXPORT_CONCURRENCY = parsedSource === 'fotowelle' ? 20 : 12;
    const PHOTO_EXPORT_TIMEOUT_MS = parsedSource === 'fotowelle' ? 8000 : 12000;
    const photoChunks = chunkArray(allRows, PHOTO_EXPORT_CONCURRENCY);
    for (let chunkIndex = 0; chunkIndex < photoChunks.length; chunkIndex += 1) {
      if (res.writableEnded || (res as any).destroyed) {
        archive.destroy();
        return;
      }
      const photoChunk = photoChunks[chunkIndex];
      const downloadedChunk = await Promise.all(
        photoChunk.map(async (photo) => {
          try {
            const downloaded = await fetchPhotoForExport(photo.photoUrl, PHOTO_EXPORT_TIMEOUT_MS);
            return { photo, downloaded };
          } catch (photoError: any) {
            console.warn('Skipping photo during export');
            return { photo, downloaded: null as { buffer: Buffer; contentType: string | null } | null };
          }
        })
      );

      for (const { photo, downloaded } of downloadedChunk) {
        if (res.writableEnded || (res as any).destroyed) {
          archive.destroy();
          return;
        }
        if (!downloaded) {
          console.warn('Skipping photo during export: fetch failed/timeout/invalid URL');
          continue;
        }

        const extension = inferPhotoExportExtension(photo.photoUrl, downloaded.contentType);

        const duplicateKey = `${photo.source}|${buildAdminPhotoExportBaseName(photo)}`;
        const sequence = (duplicateCounts[duplicateKey] || 0) + 1;
        duplicateCounts[duplicateKey] = sequence;

        const fileName = buildAdminPhotoExportFileName(photo, sequence, extension);
        const folderName = photo.source === 'fotofragen' ? 'Fotofragen' : 'Fotowelle';
        archive.append(downloaded.buffer, { name: `${folderName}/${fileName}` });
        appendedFiles += 1;
      }
    }

    if (appendedFiles === 0) {
      archive.append('Keine Fotos konnten aus den hinterlegten URLs geladen werden.', {
        name: 'README.txt'
      });
    }

    if (res.writableEnded || (res as any).destroyed) return;
    await archive.finalize();
  } catch (error: any) {
    console.error('Error exporting photos zip');
    if (!res.headersSent) {
      sendInternalError(res);
    }
  }
});

router.delete('/photos/:id', requireOwnedRowOrAdmin('wellen_photos'), async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    const freshClient = createFreshClient();
    const { data: photo } = await freshClient.from('wellen_photos').select('photo_url').eq('id', id).single();
    if (photo?.photo_url) {
      await removeWellenPhotoObject(freshClient, photo.photo_url);
    }
    const { error } = await freshClient.from('wellen_photos').delete().eq('id', id);
    if (error) throw error;
    res.json({ message: 'Photo deleted', id });
  } catch (error: any) {
    console.error('Error deleting photo');
    sendInternalError(res);
  }
});

// ============================================================================
// GET SINGLE WELLE BY ID
// ============================================================================
router.get('/:id', async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    console.log(`Fetching welle ${id}...`);

    const freshClient = createFreshClient();
    const { data: welle, error: welleError } = await freshClient
      .from('wellen')
      .select(WELLE_SELECT_COLUMNS)
      .eq('id', id)
      .eq('is_deleted', false)
      .single();

    if (welleError) throw welleError;
    if (!welle) {
      return res.status(404).json({ error: 'Welle not found' });
    }

    // Fetch related data (same as GET ALL logic)
    const { data: displays } = await freshClient
      .from('wellen_displays')
      .select(WELLE_DISPLAY_SELECT_COLUMNS)
      .eq('welle_id', id)
      .order('display_order', { ascending: true });

    const { data: kartonware } = await freshClient
      .from('wellen_kartonware')
      .select(WELLE_KARTONWARE_SELECT_COLUMNS)
      .eq('welle_id', id)
      .order('kartonware_order', { ascending: true });

    const { data: einzelprodukte } = await freshClient
      .from('wellen_einzelprodukte')
      .select(WELLE_EINZELPRODUKT_SELECT_COLUMNS)
      .eq('welle_id', id)
      .order('einzelprodukt_order', { ascending: true });

    const { data: paletten, error: palettenError } = await freshClient
      .from('wellen_paletten')
      .select(WELLE_PALETTE_SELECT_COLUMNS)
      .eq('welle_id', id)
      .order('palette_order', { ascending: true });
    if (palettenError) throw palettenError;

    const palettenWithProducts = await Promise.all(
      (paletten || []).map(async (palette) => {
        const { data: products, error: productsError } = await freshClient
          .from('wellen_paletten_products')
          .select(WELLE_PALETTE_PRODUCT_SELECT_COLUMNS)
          .eq('palette_id', palette.id)
          .order('product_order', { ascending: true });
        if (productsError) throw productsError;

        return { ...palette, products: products || [] };
      })
    );

    const { data: schuetten } = await freshClient
      .from('wellen_schuetten')
      .select(WELLE_SCHUETTE_SELECT_COLUMNS)
      .eq('welle_id', id)
      .order('schuette_order', { ascending: true });

    const schuettenWithProducts = await Promise.all(
      (schuetten || []).map(async (schuette) => {
        const { data: products } = await freshClient
          .from('wellen_schuetten_products')
          .select(WELLE_SCHUETTE_PRODUCT_SELECT_COLUMNS)
          .eq('schuette_id', schuette.id)
          .order('product_order', { ascending: true });

        return {
          ...schuette,
          products: products || []
        };
      })
    );

    const { data: kwDays } = await freshClient
      .from('wellen_kw_days')
      .select(WELLE_KW_DAY_SELECT_COLUMNS)
      .eq('welle_id', id)
      .order('kw_order', { ascending: true });

    const welleMarkets = await fetchAllWelleMarketsByWelleId(freshClient, id);

    const { data: rawProgressSubs } = await freshClient
      .from('wellen_submissions')
      .select('welle_id, gebietsleiter_id, item_type, item_id, quantity, value_per_unit, artikel_nr, order_quantity, order_unit, order_unit_price, ve_size, price_year, price_quarter, price_source_id')
      .eq('welle_id', id);

    const progressData = aggregateSubmissions(rawProgressSubs || []);
    const uniqueGLs = new Set(progressData.map(p => p.gebietsleiter_id)).size;

    // Derive types based on what items exist
    const types: ('display' | 'kartonware' | 'palette' | 'schuette' | 'einzelprodukt')[] = [];
    if (displays && displays.length > 0) types.push('display');
    if (kartonware && kartonware.length > 0) types.push('kartonware');
    if (palettenWithProducts.length > 0) types.push('palette');
    if (schuettenWithProducts.length > 0) types.push('schuette');
    if (einzelprodukte && einzelprodukte.length > 0) types.push('einzelprodukt');

    const welleWithDetails = {
      id: welle.id,
      name: welle.name,
      image: welle.image_url,
      startDate: welle.start_date,
      endDate: welle.end_date,
      types, // Derived from displays/kartonware/einzelprodukte
      status: welle.status,
      goalType: welle.goal_type,
      goalPercentage: welle.goal_percentage,
      goalValue: welle.goal_value,
      displayCount: displays?.length || 0,
      kartonwareCount: kartonware?.length || 0,
      paletteCount: palettenWithProducts.length,
      schutteCount: schuettenWithProducts.length,
      einzelproduktCount: einzelprodukte?.length || 0,
      displays: (displays || []).map(d => ({
        id: d.id,
        name: d.name,
        targetNumber: d.target_number,
        currentNumber: (progressData || [])
          .filter(p => p.item_type === 'display' && p.item_id === d.id)
          .reduce((sum, p) => sum + p.current_number, 0),
        picture: d.picture_url,
        ...catalogItemMeta(d),
            currentValue: (progressData || []).filter(p => p.item_type === 'display' && p.item_id === d.id).reduce((sum,p)=>sum+aggregateValue(p,d.item_value),0),
        itemValue: d.item_value
      })),
      kartonwareItems: (kartonware || []).map(k => ({
        id: k.id,
        name: k.name,
        targetNumber: k.target_number,
        currentNumber: (progressData || [])
          .filter(p => p.item_type === 'kartonware' && p.item_id === k.id)
          .reduce((sum, p) => sum + p.current_number, 0),
        picture: k.picture_url,
        ...catalogItemMeta(k),
            currentValue: (progressData || []).filter(p => p.item_type === 'kartonware' && p.item_id === k.id).reduce((sum,p)=>sum+aggregateValue(p,k.item_value),0),
        itemValue: k.item_value
      })),
      paletteItems: palettenWithProducts.map(p => ({
        id: p.id,
        name: p.name,
        size: p.size,
        picture: p.picture_url,
        products: p.products.map((product: any) => ({
          id: product.id,
          name: product.name,
          valuePerVE: product.value_per_ve,
          ve: product.ve,
          ean: product.ean
        }))
      })),
      schutteItems: schuettenWithProducts.map(s => ({
        id: s.id,
        name: s.name,
        size: s.size,
        picture: s.picture_url,
        products: s.products.map((product: any) => ({
          id: product.id,
          name: product.name,
          valuePerVE: product.value_per_ve,
          ve: product.ve,
          ean: product.ean
        }))
      })),
      einzelproduktItems: (einzelprodukte || []).map(e => ({
        id: e.id,
        name: e.name,
        targetNumber: e.target_number,
        currentNumber: (progressData || [])
          .filter(p => p.item_type === 'einzelprodukt' && p.item_id === e.id)
          .reduce((sum, p) => sum + p.current_number, 0),
        picture: e.picture_url,
        ...catalogItemMeta(e),
            currentValue: (progressData || []).filter(p => p.item_type === 'einzelprodukt' && p.item_id === e.id).reduce((sum,p)=>sum+aggregateValue(p,e.item_value),0),
        itemValue: e.item_value,
        artikelNr: e.artikel_nr || null,
        ve: e.ve ?? e.ve_size ?? e.vpe ?? null
      })),
      kwDays: (kwDays || []).map(kw => ({
        kw: kw.kw,
        days: kw.days
      })),
      assignedMarketIds: (welleMarkets || []).map(wm => wm.market_id),
      assignedMarketCount: (welleMarkets || []).length,
      participatingGLs: uniqueGLs,
      totalGLs: 45,
      fotoEnabled: welle.foto_enabled || false,
      fotoHeader: welle.foto_header || null,
      fotoDescription: welle.foto_description || null,
      fotoTags: [], // Tags loaded via GET all endpoint
      fotoOnly: welle.foto_only || false,
      catalogPricingRequired: welle.catalog_pricing_required,
      noLimitWelle: welle.no_limit_welle || false
    };

    console.log(`✅ Fetched welle ${id}`);
    res.json(welleWithDetails);
  } catch (error: any) {
    console.error('❌ Error fetching welle:');
    sendInternalError(res);
  }
});

// ============================================================================
// CREATE NEW WELLE
// ============================================================================
router.post('/', requireAdmin, async (req: Request, res: Response) => {
  try {
    console.log('Creating new welle...');
    const {
      name,
      image,
      startDate,
      endDate,
      types,
      goalType,
      goalPercentage,
      goalValue,
      displays,
      kartonwareItems,
      paletteItems,
      schutteItems,
      einzelproduktItems,
      kwDays,
      assignedMarketIds,
      fotoEnabled,
      fotoHeader,
      fotoDescription,
      fotoTags,
      fotoOnly,
      noLimitWelle
    } = req.body;

    console.log('Received welle create request');

    // Validate required fields
    if (!name || !startDate || !endDate || !goalType) {
      return res.status(400).json({ error: 'Missing required fields' });
    }

    // Determine initial status based on dates
    const today = new Date().toISOString().split('T')[0];
    let status = 'upcoming';
    if (startDate <= today && endDate >= today) {
      status = 'active';
    } else if (endDate < today) {
      status = 'past';
    }

    // Insert main welle record - use createFreshClient to ensure clean connection
    const insertPayload: any = {
      name,
      image_url: image,
      start_date: startDate,
      end_date: endDate,
      types: types || [],
      status,
      goal_type: goalType,
      goal_percentage: goalType === 'percentage' ? (noLimitWelle ? 0 : goalPercentage) : null,
      goal_value: goalType === 'value' ? goalValue : null,
    };
    // Only include foto fields if they exist (column might not exist on older DBs)
    if (fotoEnabled !== undefined) insertPayload.foto_enabled = fotoEnabled || false;
    if (fotoHeader !== undefined) insertPayload.foto_header = fotoHeader || null;
    if (fotoDescription !== undefined) insertPayload.foto_description = fotoDescription || null;
    if (fotoOnly !== undefined) insertPayload.foto_only = fotoOnly || false;
    if (noLimitWelle !== undefined) insertPayload.no_limit_welle = noLimitWelle || false;

    const freshClient = createFreshClient();
    insertPayload.catalog_pricing_required = await prepareWaveCatalog(freshClient, req.body);
    const { data: welle, error: welleError } = await freshClient
      .from('wellen')
      .insert(insertPayload)
      .select(WELLE_SELECT_COLUMNS)
      .single();

    if (welleError) throw welleError;
    console.log(`✅ Created welle ${welle.id}`);

    // Insert foto tags
    if (fotoTags && fotoTags.length > 0) {
      const tagsToInsert = fotoTags.map((tag: any) => ({
        welle_id: welle.id,
        tag_name: tag.name,
        tag_type: tag.type
      }));
      const { error: tagError } = await freshClient.from('wellen_photo_tags').insert(tagsToInsert);
      if (tagError) console.warn('Could not insert foto tags:');
      else console.log(`Inserted ${tagsToInsert.length} foto tags`);
    }

    // Insert displays
    if (displays && displays.length > 0) {
      const displaysToInsert = displays.map((d: any, index: number) => ({
        welle_id: welle.id,
        name: d.name,
        target_number: d.targetNumber,
        ...catalogItemColumns(d),
        item_value: d.itemValue ?? null,
        picture_url: d.picture || null,
        display_order: index
      }));

      const { error: displaysError } = await freshClient
        .from('wellen_displays')
        .insert(displaysToInsert);

      if (displaysError) throw displaysError;
      console.log(`✅ Created ${displays.length} displays`);
    }

    // Insert kartonware
    if (kartonwareItems && kartonwareItems.length > 0) {
      const kartonwareToInsert = kartonwareItems.map((k: any, index: number) => ({
        welle_id: welle.id,
        name: k.name,
        target_number: k.targetNumber,
        ...catalogItemColumns(k),
        item_value: k.itemValue ?? null,
        picture_url: k.picture || null,
        kartonware_order: index
      }));

      const { error: kartonwareError } = await freshClient
        .from('wellen_kartonware')
        .insert(kartonwareToInsert);

      if (kartonwareError) throw kartonwareError;
      console.log(`✅ Created ${kartonwareItems.length} kartonware items`);
    }

    // Insert einzelprodukte
    if (einzelproduktItems && einzelproduktItems.length > 0) {
      const einzelprodukteToInsert = einzelproduktItems.map((e: any, index: number) => ({
        welle_id: welle.id,
        name: e.name,
        target_number: e.targetNumber,
        ...catalogItemColumns(e),
        item_value: e.itemValue ?? null,
        picture_url: e.picture || null,
        artikel_nr: e.artikelNr || e.artikel_nr || null,
        ve: parseOptionalPositiveInt(e.ve),
        einzelprodukt_order: index
      }));

      const { error: einzelproduktError } = await freshClient
        .from('wellen_einzelprodukte')
        .insert(einzelprodukteToInsert);

      if (einzelproduktError) throw einzelproduktError;
      console.log(`✅ Created ${einzelproduktItems.length} einzelprodukt items`);
    }

    // Insert palettes with their products
    if (paletteItems && paletteItems.length > 0) {
      console.log(`Inserting ${paletteItems.length} palettes...`);
      for (let index = 0; index < paletteItems.length; index++) {
        const p = paletteItems[index];
        console.log(`  Palette ${index}: ${p.products?.length || 0} products`);
        
        // Insert palette - use fresh client
        const freshClient = createFreshClient();
        const { data: palette, error: paletteError } = await freshClient
          .from('wellen_paletten')
          .insert({
            welle_id: welle.id,
            name: p.name,
            size: p.size || null,
            picture_url: p.picture || null,
            palette_order: index
          })
          .select(WELLE_PALETTE_SELECT_COLUMNS)
          .single();

        if (paletteError) {
          console.error('❌ Palette insert error:');
          throw paletteError;
        }
        console.log(`  ✅ Palette inserted with id: ${palette.id}`);

        // Insert palette products
        if (p.products && p.products.length > 0) {
          const productsToInsert = p.products.map((prod: any, prodIndex: number) => ({
            palette_id: palette.id,
            name: prod.name,
            value_per_ve: parseFloat(prod.value) || 0,
            ve: parseInt(prod.ve) || 0,
            ean: prod.ean || null,
            product_order: prodIndex
          }));

          const { error: productsError } = await freshClient
            .from('wellen_paletten_products')
            .insert(productsToInsert);

          if (productsError) throw productsError;
        }
      }
      console.log(`✅ Created ${paletteItems.length} palettes with products`);
    }

    // Insert schütten with their products
    if (schutteItems && schutteItems.length > 0) {
      console.log(`📦 Inserting ${schutteItems.length} schütten...`);
      for (let index = 0; index < schutteItems.length; index++) {
        const s = schutteItems[index];
        console.log(`  Schuette ${index}: ${s.products?.length || 0} products`);
        
        // Insert schütte - use fresh client
        const freshClient = createFreshClient();
        const { data: schuette, error: schutteError } = await freshClient
          .from('wellen_schuetten')
          .insert({
            welle_id: welle.id,
            name: s.name,
            size: s.size || null,
            picture_url: s.picture || null,
            schuette_order: index
          })
          .select(WELLE_SCHUETTE_SELECT_COLUMNS)
          .single();

        if (schutteError) {
          console.error('❌ Schütte insert error:');
          throw schutteError;
        }
        console.log(`  ✅ Schütte inserted with id: ${schuette.id}`);

        // Insert schütte products
        if (s.products && s.products.length > 0) {
          const productsToInsert = s.products.map((prod: any, prodIndex: number) => ({
            schuette_id: schuette.id,
            name: prod.name,
            value_per_ve: parseFloat(prod.value) || 0,
            ve: parseInt(prod.ve) || 0,
            ean: prod.ean || null,
            product_order: prodIndex
          }));

          const { error: productsError } = await freshClient
            .from('wellen_schuetten_products')
            .insert(productsToInsert);

          if (productsError) throw productsError;
        }
      }
      console.log(`✅ Created ${schutteItems.length} schütten with products`);
    }

    // Insert KW days
    if (kwDays && kwDays.length > 0) {
      const kwDaysToInsert = kwDays.map((kw: any, index: number) => ({
        welle_id: welle.id,
        kw: kw.kw,
        days: kw.days,
        kw_order: index
      }));

      const { error: kwDaysError } = await freshClient
        .from('wellen_kw_days')
        .insert(kwDaysToInsert);

      if (kwDaysError) throw kwDaysError;
      console.log(`✅ Created ${kwDays.length} KW day entries`);
    }

    // Insert market assignments
    if (assignedMarketIds && assignedMarketIds.length > 0) {
      const insertedCount = await insertWelleMarketsInChunks(freshClient, welle.id, assignedMarketIds);
      console.log(`✅ Assigned ${insertedCount}/${assignedMarketIds.length} markets`);
    }

    console.log(`✅ Successfully created welle ${welle.id} with all related data`);
    res.status(201).json({ id: welle.id, message: 'Welle created successfully' });
  } catch (error: any) {
    console.error('❌ Error creating welle:');
    if (catalogErrorMessage(error)) return res.status(422).json({ error: catalogErrorMessage(error) });
    sendInternalError(res);
  }
});

// ============================================================================
// UPDATE WELLE
// ============================================================================
router.put('/:id', requireAdmin, async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    console.log(`✏️ Updating welle ${id}...`);
    
    const freshClient = createFreshClient();
    await prepareWaveCatalog(freshClient, req.body, id);

    const {
      name,
      image,
      startDate,
      endDate,
      types,
      goalType,
      goalPercentage,
      goalValue,
      displays,
      kartonwareItems,
      paletteItems,
      schutteItems,
      einzelproduktItems,
      kwDays,
      assignedMarketIds,
      fotoEnabled,
      fotoHeader,
      fotoDescription,
      fotoTags,
      fotoOnly,
      noLimitWelle
    } = req.body;

    // Update main welle record
    const { error: welleError } = await freshClient
      .from('wellen')
      .update({
        name,
        image_url: image,
        start_date: startDate,
        end_date: endDate,
        types: types || [],
        goal_type: goalType,
        goal_percentage: goalType === 'percentage' ? (noLimitWelle ? 0 : goalPercentage) : null,
        goal_value: goalType === 'value' ? goalValue : null,
        foto_enabled: fotoEnabled || false,
        foto_header: fotoHeader || null,
        foto_description: fotoDescription || null,
        foto_only: fotoOnly || false,
        no_limit_welle: noLimitWelle || false
      })
      .eq('id', id);

    if (welleError) throw welleError;

    // Update foto tags (delete old, insert new)
    await freshClient.from('wellen_photo_tags').delete().eq('welle_id', id);
    if (fotoTags && fotoTags.length > 0) {
      const tagsToInsert = fotoTags.map((tag: any) => ({
        welle_id: id,
        tag_name: tag.name,
        tag_type: tag.type
      }));
      await freshClient.from('wellen_photo_tags').insert(tagsToInsert);
    }

    // Update displays - preserve IDs to keep progress links
    const { data: existingDisplays } = await freshClient
      .from('wellen_displays')
      .select('id, name')
      .eq('welle_id', id);
    
    const existingDisplayMap = new Map((existingDisplays || []).map(d => [d.name, d.id]));
    const newDisplayNames = new Set((displays || []).map((d: any) => d.name));
    
    // Delete displays that are no longer in the list
    const displaysToDelete = (existingDisplays || []).filter(d => !newDisplayNames.has(d.name) && !(displays || []).some((item: any) => item.id === d.id)).map(d => d.id);
    if (displaysToDelete.length > 0) {
      await freshClient.from('wellen_displays').delete().in('id', displaysToDelete);
    }
    
    // Update or insert displays
    if (displays && displays.length > 0) {
      for (let index = 0; index < displays.length; index++) {
        const d = displays[index];
        const existingId = existingDisplays?.find((row: any) => row.id === d.id)?.id || existingDisplayMap.get(d.name);
        
        if (existingId) {
          // Update existing display (preserves ID for progress)
          await freshClient.from('wellen_displays').update({
            name: d.name,
            target_number: d.targetNumber,
            ...catalogItemColumns(d),
            item_value: d.itemValue ?? null,
            picture_url: d.picture || null,
            display_order: index
          }).eq('id', existingId);
        } else {
          // Insert new display
          await freshClient.from('wellen_displays').insert({
            welle_id: id,
            name: d.name,
            target_number: d.targetNumber,
            ...catalogItemColumns(d),
            item_value: d.itemValue ?? null,
            picture_url: d.picture || null,
            display_order: index
          });
        }
      }
    }

    // Update kartonware - preserve IDs to keep progress links
    const { data: existingKartonware } = await freshClient
      .from('wellen_kartonware')
      .select('id, name')
      .eq('welle_id', id);
    
    const existingKartonwareMap = new Map((existingKartonware || []).map(k => [k.name, k.id]));
    const newKartonwareNames = new Set((kartonwareItems || []).map((k: any) => k.name));
    
    // Delete kartonware that is no longer in the list
    const kartonwareToDelete = (existingKartonware || []).filter(k => !newKartonwareNames.has(k.name) && !(kartonwareItems || []).some((item: any) => item.id === k.id)).map(k => k.id);
    if (kartonwareToDelete.length > 0) {
      await freshClient.from('wellen_kartonware').delete().in('id', kartonwareToDelete);
    }
    
    // Update or insert kartonware
    if (kartonwareItems && kartonwareItems.length > 0) {
      for (let index = 0; index < kartonwareItems.length; index++) {
        const k = kartonwareItems[index];
        const existingId = existingKartonware?.find((row: any) => row.id === k.id)?.id || existingKartonwareMap.get(k.name);
        
        if (existingId) {
          // Update existing kartonware (preserves ID for progress)
          await freshClient.from('wellen_kartonware').update({
            name: k.name,
            target_number: k.targetNumber,
            ...catalogItemColumns(k),
            item_value: k.itemValue ?? null,
            picture_url: k.picture || null,
            kartonware_order: index
          }).eq('id', existingId);
        } else {
          // Insert new kartonware
          await freshClient.from('wellen_kartonware').insert({
            welle_id: id,
            name: k.name,
            target_number: k.targetNumber,
            ...catalogItemColumns(k),
            item_value: k.itemValue ?? null,
            picture_url: k.picture || null,
            kartonware_order: index
          });
        }
      }
    }

    // Update einzelprodukte - preserve IDs to keep progress links
    const { data: existingEinzelprodukte } = await freshClient
      .from('wellen_einzelprodukte')
      .select('id, name')
      .eq('welle_id', id);
    
    const existingEinzelproduktMap = new Map((existingEinzelprodukte || []).map(e => [e.name, e.id]));
    const newEinzelproduktNames = new Set((einzelproduktItems || []).map((e: any) => e.name));
    
    // Delete einzelprodukte that are no longer in the list
    const einzelprodukteToDelete = (existingEinzelprodukte || []).filter(e => !newEinzelproduktNames.has(e.name) && !(einzelproduktItems || []).some((item: any) => item.id === e.id)).map(e => e.id);
    if (einzelprodukteToDelete.length > 0) {
      await freshClient.from('wellen_einzelprodukte').delete().in('id', einzelprodukteToDelete);
    }
    
    // Update or insert einzelprodukte
    if (einzelproduktItems && einzelproduktItems.length > 0) {
      for (let index = 0; index < einzelproduktItems.length; index++) {
        const e = einzelproduktItems[index];
        const existingId = existingEinzelprodukte?.find((row: any) => row.id === e.id)?.id || existingEinzelproduktMap.get(e.name);
        
        if (existingId) {
          const einzelproduktUpdate: any = {
            name: e.name,
            target_number: e.targetNumber,
            ...catalogItemColumns(e),
            item_value: e.itemValue ?? null,
            picture_url: e.picture || null,
            einzelprodukt_order: index
          };
          if ('artikelNr' in e || 'artikel_nr' in e) {
            einzelproduktUpdate.artikel_nr = e.artikelNr || e.artikel_nr || null;
          }
          if ('ve' in e) {
            einzelproduktUpdate.ve = parseOptionalPositiveInt(e.ve);
          }
          // Update existing einzelprodukt (preserves ID for progress)
          await freshClient.from('wellen_einzelprodukte').update(einzelproduktUpdate).eq('id', existingId);
        } else {
          // Insert new einzelprodukt
          await freshClient.from('wellen_einzelprodukte').insert({
            welle_id: id,
            name: e.name,
            target_number: e.targetNumber,
            ...catalogItemColumns(e),
            item_value: e.itemValue ?? null,
            picture_url: e.picture || null,
            artikel_nr: e.artikelNr || e.artikel_nr || null,
            ve: parseOptionalPositiveInt(e.ve),
            einzelprodukt_order: index
          });
        }
      }
    }

    // Smart update palettes - preserve IDs for existing items
    const { data: existingPalettes } = await freshClient
      .from('wellen_paletten')
      .select('id')
      .eq('welle_id', id);
    
    const existingPaletteIds = (existingPalettes || []).map(p => p.id);
    const incomingPaletteIds = (paletteItems || []).filter((p: any) => p.id).map((p: any) => p.id);
    
    // Delete palettes that are no longer in the incoming list (and their products)
    const palettesToDelete = existingPaletteIds.filter(existingId => !incomingPaletteIds.includes(existingId));
    if (palettesToDelete.length > 0) {
      await freshClient.from('wellen_paletten_products').delete().in('palette_id', palettesToDelete);
      await freshClient.from('wellen_paletten').delete().in('id', palettesToDelete);
      console.log(`Deleted ${palettesToDelete.length} removed palettes`);
    }
    
    if (paletteItems && paletteItems.length > 0) {
      for (let index = 0; index < paletteItems.length; index++) {
        const p = paletteItems[index];
        let paletteId = p.id;
        
        if (paletteId && existingPaletteIds.includes(paletteId)) {
          // UPDATE existing palette (preserve ID)
          await freshClient
            .from('wellen_paletten')
            .update({
              name: p.name,
              size: p.size || null,
              picture_url: p.picture || null,
              palette_order: index
            })
            .eq('id', paletteId);
        } else {
          // INSERT new palette
          const { data: newPalette, error: paletteError } = await freshClient
            .from('wellen_paletten')
            .insert({
              welle_id: id,
              name: p.name,
              size: p.size || null,
              picture_url: p.picture || null,
              palette_order: index
            })
            .select(WELLE_PALETTE_SELECT_COLUMNS)
            .single();

          if (paletteError) throw paletteError;
          paletteId = newPalette.id;
        }

        // Smart update products for this palette
        const { data: existingProducts } = await freshClient
          .from('wellen_paletten_products')
          .select('id')
          .eq('palette_id', paletteId);
        
        const existingProductIds = (existingProducts || []).map(prod => prod.id);
        const incomingProductIds = (p.products || []).filter((prod: any) => prod.id).map((prod: any) => prod.id);
        
        // Delete products that are no longer in the incoming list
        const productsToDelete = existingProductIds.filter(existingId => !incomingProductIds.includes(existingId));
        if (productsToDelete.length > 0) {
          await freshClient.from('wellen_paletten_products').delete().in('id', productsToDelete);
        }
        
        // Update or insert products
        if (p.products && p.products.length > 0) {
          for (let prodIndex = 0; prodIndex < p.products.length; prodIndex++) {
            const prod = p.products[prodIndex];
            if (prod.id && existingProductIds.includes(prod.id)) {
              // UPDATE existing product (preserve ID)
              await freshClient
                .from('wellen_paletten_products')
                .update({
                  name: prod.name,
                  value_per_ve: parseFloat(prod.value) || 0,
                  ve: parseInt(prod.ve) || 0,
                  ean: prod.ean || null,
                  product_order: prodIndex
                })
                .eq('id', prod.id);
            } else {
              // INSERT new product
              await freshClient
                .from('wellen_paletten_products')
                .insert({
                  palette_id: paletteId,
                  name: prod.name,
                  value_per_ve: parseFloat(prod.value) || 0,
                  ve: parseInt(prod.ve) || 0,
                  ean: prod.ean || null,
                  product_order: prodIndex
                });
            }
          }
        }
      }
      console.log(`✅ Updated ${paletteItems.length} palettes with products (IDs preserved)`);
    }

    // Smart update schütten - preserve IDs for existing items
    const { data: existingSchuetten } = await freshClient
      .from('wellen_schuetten')
      .select('id')
      .eq('welle_id', id);
    
    const existingSchutteIds = (existingSchuetten || []).map(s => s.id);
    const incomingSchutteIds = (schutteItems || []).filter((s: any) => s.id).map((s: any) => s.id);
    
    // Delete schuetten that are no longer in the incoming list (and their products)
    const schuttenToDelete = existingSchutteIds.filter(existingId => !incomingSchutteIds.includes(existingId));
    if (schuttenToDelete.length > 0) {
      await freshClient.from('wellen_schuetten_products').delete().in('schuette_id', schuttenToDelete);
      await freshClient.from('wellen_schuetten').delete().in('id', schuttenToDelete);
      console.log(`🗑️ Deleted ${schuttenToDelete.length} removed schütten`);
    }
    
    if (schutteItems && schutteItems.length > 0) {
      for (let index = 0; index < schutteItems.length; index++) {
        const s = schutteItems[index];
        let schutteId = s.id;
        
        if (schutteId && existingSchutteIds.includes(schutteId)) {
          // UPDATE existing schutte (preserve ID)
          await freshClient
            .from('wellen_schuetten')
            .update({
              name: s.name,
              size: s.size || null,
              picture_url: s.picture || null,
              schuette_order: index
            })
            .eq('id', schutteId);
        } else {
          // INSERT new schutte
          const { data: newSchutte, error: schutteError } = await freshClient
            .from('wellen_schuetten')
            .insert({
              welle_id: id,
              name: s.name,
              size: s.size || null,
              picture_url: s.picture || null,
              schuette_order: index
            })
            .select(WELLE_SCHUETTE_SELECT_COLUMNS)
            .single();

          if (schutteError) throw schutteError;
          schutteId = newSchutte.id;
        }

        // Smart update products for this schutte
        const { data: existingProducts } = await freshClient
          .from('wellen_schuetten_products')
          .select('id')
          .eq('schuette_id', schutteId);
        
        const existingProductIds = (existingProducts || []).map(prod => prod.id);
        const incomingProductIds = (s.products || []).filter((prod: any) => prod.id).map((prod: any) => prod.id);
        
        // Delete products that are no longer in the incoming list
        const productsToDelete = existingProductIds.filter(existingId => !incomingProductIds.includes(existingId));
        if (productsToDelete.length > 0) {
          await freshClient.from('wellen_schuetten_products').delete().in('id', productsToDelete);
        }
        
        // Update or insert products
        if (s.products && s.products.length > 0) {
          for (let prodIndex = 0; prodIndex < s.products.length; prodIndex++) {
            const prod = s.products[prodIndex];
            if (prod.id && existingProductIds.includes(prod.id)) {
              // UPDATE existing product (preserve ID)
              await freshClient
                .from('wellen_schuetten_products')
                .update({
                  name: prod.name,
                  value_per_ve: parseFloat(prod.value) || 0,
                  ve: parseInt(prod.ve) || 0,
                  ean: prod.ean || null,
                  product_order: prodIndex
                })
                .eq('id', prod.id);
            } else {
              // INSERT new product
              await freshClient
                .from('wellen_schuetten_products')
                .insert({
                  schuette_id: schutteId,
                  name: prod.name,
                  value_per_ve: parseFloat(prod.value) || 0,
                  ve: parseInt(prod.ve) || 0,
                  ean: prod.ean || null,
                  product_order: prodIndex
                });
            }
          }
        }
      }
      console.log(`✅ Updated ${schutteItems.length} schütten with products (IDs preserved)`);
    }

    // Delete and recreate KW days
    await freshClient.from('wellen_kw_days').delete().eq('welle_id', id);
    if (kwDays && kwDays.length > 0) {
      const kwDaysToInsert = kwDays.map((kw: any, index: number) => ({
        welle_id: id,
        kw: kw.kw,
        days: kw.days,
        kw_order: index
      }));
      await freshClient.from('wellen_kw_days').insert(kwDaysToInsert);
    }

    // Delete and recreate market assignments
    const { error: deleteWelleMarketsError } = await freshClient
      .from('wellen_markets')
      .delete()
      .eq('welle_id', id);
    if (deleteWelleMarketsError) throw deleteWelleMarketsError;
    if (assignedMarketIds && assignedMarketIds.length > 0) {
      const insertedCount = await insertWelleMarketsInChunks(freshClient, id, assignedMarketIds);
      console.log(`✅ Re-assigned ${insertedCount}/${assignedMarketIds.length} markets`);
    }

    console.log(`✅ Updated welle ${id}`);
    res.json({ message: 'Welle updated successfully' });
  } catch (error: any) {
    console.error('❌ Error updating welle:');
    if (catalogErrorMessage(error)) return res.status(422).json({ error: catalogErrorMessage(error) });
    sendInternalError(res);
  }
});

// ============================================================================
// DELETE WELLE (soft delete — sets is_deleted=true, never removes the row)
// ============================================================================
router.delete('/:id', requireAdmin, async (req: Request, res: Response) => {
  try {
    const { id } = req.params;
    console.log(`Soft-deleting welle ${id}...`);

    const freshClient = createFreshClient();
    const { error } = await freshClient
      .from('wellen')
      .update({ is_deleted: true })
      .eq('id', id);

    if (error) throw error;

    console.log(`✅ Soft-deleted welle ${id} (row preserved, is_deleted=true)`);
    res.json({ message: 'Welle deleted successfully' });
  } catch (error: any) {
    console.error('❌ Error deleting welle:');
    sendInternalError(res);
  }
});

// ============================================================================
// UPDATE GL PROGRESS (BATCH) - Adds to existing values (cumulative)
// ============================================================================
router.post('/:id/progress/batch', requireSelfOrAdmin(req => req.body.gebietsleiter_id), async (req: AuthRequest, res: Response) => {
  try {
    const { id: welleId } = req.params;
    const { gebietsleiter_id, market_id, items, skipVisitUpdate, timestamp, submission_batch_id } = req.body;
    const effectiveGlId = req.user?.role === 'admin' ? gebietsleiter_id : getAuthenticatedGlId(req.user);

    console.log(`Batch updating GL progress for welle ${welleId}...${skipVisitUpdate ? ' (skipping visit update)' : ''}`);
    
    const freshClient = createFreshClient();

    if (!effectiveGlId || !items || !Array.isArray(items)) {
      return res.status(400).json({ error: 'Missing required fields: gebietsleiter_id, items' });
    }

    const submissionBatchId = typeof submission_batch_id === 'string' && submission_batch_id.trim()
      ? submission_batch_id.trim()
      : null;
    const uuidPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
    if (submissionBatchId && !uuidPattern.test(submissionBatchId)) {
      return res.status(400).json({ error: 'Invalid submission_batch_id' });
    }

    if (submissionBatchId) {
      const { data: existingSubmission, error: existingSubmissionError } = await freshClient
        .from('wellen_submissions')
        .select('id')
        .eq('submission_batch_id', submissionBatchId)
        .limit(1);

      if (existingSubmissionError) throw existingSubmissionError;
      if (existingSubmission && existingSubmission.length > 0) {
        return res.json({
          message: 'Progress already processed',
          items_updated: 0,
          already_processed: true
        });
      }
    }

    // The catalogue historically allowed text IDs, whereas submissions require
    // UUIDs. Reject the entire batch before any write, including market visits.
    const itemIdPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
    if (items.some((item: any) => !Number.isInteger(item?.current_number) || item.current_number <= 0 || item.current_number > 2147483647)) {
      return res.status(422).json({ error: 'Bitte positive, ganze Bestellmengen eingeben.' });
    }
    const invalidItems = items.filter((item: any) => !item || typeof item.item_id !== 'string' || !itemIdPattern.test(item.item_id));
    if (invalidItems.length > 0) {
      const invalidIds = invalidItems.map((item: any) => item?.item_id).filter((id: unknown): id is string => typeof id === 'string');
      const { data: products } = invalidIds.length > 0
        ? await freshClient.from('products').select('id, name, artikel_nr').in('id', invalidIds)
        : { data: [] };
      const product = products?.[0];
      const article = product ? `Der Artikel „${product.name}“${product.artikel_nr ? ` (${product.artikel_nr})` : ''}` : 'Ein ausgewählter Artikel';
      return res.status(422).json({
        code: 'MR-WELLE-PRODUCT-ID-001',
        error: `${article} konnte nicht zugeordnet werden. Es wurde nichts gespeichert. Bitte notiere die Mengen, lade Rover vollständig neu und erfasse die Eingabe erneut.`
      });
    }

    // Insert submissions (single source of truth)
    const submissionLogs = items.map((item: any) => {
      const entry: any = {
        welle_id: welleId,
        gebietsleiter_id: effectiveGlId,
        market_id: market_id || null,
        item_type: item.item_type,
        item_id: item.item_id,
        quantity: item.current_number,
        value_per_unit: item.value_per_unit || null,
        submission_batch_id: submissionBatchId
      };
      if (timestamp) {
        entry.created_at = timestamp;
      }
      return entry;
    });

    const { error } = await freshClient
      .from('wellen_submissions')
      .insert(submissionLogs);

    if (error) {
      if (submissionBatchId && error.code === '23505') {
        return res.json({
          message: 'Progress already processed',
          items_updated: 0,
          already_processed: true
        });
      }
      throw error;
    }
    console.log(`Logged ${submissionLogs.length} welle submissions`);

    // Update market visit count (if market_id is provided and not skipping)
    if (market_id && !skipVisitUpdate) {
      const today = new Date().toISOString().split('T')[0];
      const { data: market } = await freshClient
        .from('markets')
        .select('last_visit_date, current_visits')
        .eq('id', market_id)
        .single();

      // Only increment if not already visited today (multiple actions same day = 1 visit)
      if (market && market.last_visit_date !== today) {
        await freshClient
          .from('markets')
          .update({
            current_visits: (market.current_visits || 0) + 1,
            last_visit_date: today
          })
          .eq('id', market_id);
          console.log('Recorded welle market visit');
      }

      await freshClient
        .from('market_visits')
        .upsert({
          market_id,
          gebietsleiter_id: effectiveGlId,
          visit_date: today,
          source: 'vorbesteller'
        }, { onConflict: 'market_id,visit_date', ignoreDuplicates: true });
    } else if (skipVisitUpdate) {
      console.log('Skipping welle visit update by user choice');
    }

    console.log(`✅ Updated ${items.length} progress entries (cumulative)`);
    res.json({ 
      message: 'Progress updated successfully',
      items_updated: items.length 
    });
  } catch (error: any) {
    console.error('❌ Error updating batch progress:', { code: error?.code || 'UNKNOWN' });
    if (catalogErrorMessage(error)) return res.status(422).json({ error: catalogErrorMessage(error) });
    sendInternalError(res);
  }
});

// ============================================================================
// UPDATE GL PROGRESS - Adds to existing value (cumulative)
// ============================================================================
router.post('/:id/progress', requireSelfOrAdmin(req => req.body.gebietsleiter_id), async (req: AuthRequest, res: Response) => {
  try {
    const { id: welleId } = req.params;
    const { gebietsleiter_id, market_id, item_type, item_id, current_number, value_per_unit } = req.body;
    const effectiveGlId = req.user?.role === 'admin' ? gebietsleiter_id : getAuthenticatedGlId(req.user);

    console.log(`Updating GL progress for welle ${welleId}...`);
    
    if (!effectiveGlId) {
      return res.status(400).json({ error: 'Missing required fields: gebietsleiter_id' });
    }

    const freshClient = createFreshClient();

    // Insert submission (single source of truth)
    const { error } = await freshClient
      .from('wellen_submissions')
      .insert({
        welle_id: welleId,
        gebietsleiter_id: effectiveGlId,
        market_id: market_id || null,
        item_type,
        item_id,
        quantity: current_number,
        value_per_unit: value_per_unit || null
      });

    if (error) throw error;

    console.log('Inserted welle submission');
    res.json({ message: 'Progress updated successfully' });
  } catch (error: any) {
    console.error('❌ Error updating progress:');
    if (catalogErrorMessage(error)) return res.status(422).json({ error: catalogErrorMessage(error) });
    sendInternalError(res);
  }
});

// ============================================================================
// GET GL PROGRESS FOR A WELLE
// ============================================================================
router.get('/:id/progress/:glId', requireSelfOrAdmin(req => req.params.glId), async (req: AuthRequest, res: Response) => {
  try {
    const { id: welleId, glId } = req.params;
    const effectiveGlId = hasAdminReadAccess(req) ? glId : getAuthenticatedGlId(req.user);
    if (!effectiveGlId) {
      return res.status(400).json({ error: 'gebietsleiter_id required' });
    }
    console.log('Fetching GL progress for welle');
    
    const freshClient = createFreshClient();

    const { data: rawSubs, error } = await freshClient
      .from('wellen_submissions')
      .select('welle_id, gebietsleiter_id, item_type, item_id, quantity, value_per_unit, market_id, artikel_nr, order_quantity, order_unit, order_unit_price, ve_size, price_year, price_quarter, price_source_id')
      .eq('welle_id', welleId)
      .eq('gebietsleiter_id', effectiveGlId);

    if (error) throw error;

    const data = aggregateSubmissions(rawSubs || []);
    console.log(`✅ Fetched ${data.length} progress entries`);
    res.json(data);
  } catch (error: any) {
    console.error('❌ Error fetching progress:');
    sendInternalError(res);
  }
});

// ============================================================================
// GET GL PHOTO MARKETS FOR A WELLE - For GL Vorbesteller History
// ============================================================================
router.get('/:welleId/gl-photo-markets/:glId', requireSelfOrAdmin(req => req.params.glId), async (req: AuthRequest, res: Response) => {
  try {
    const { welleId, glId } = req.params;
    const effectiveGlId = hasAdminReadAccess(req) ? glId : getAuthenticatedGlId(req.user);
    if (!effectiveGlId) return res.status(400).json({ error: 'gebietsleiter_id required' });

    const freshClient = createFreshClient();
    const photos = await fetchPagedWellenMarkets<{ id: string; market_id: string | null; created_at: string }>((from, to) =>
      freshClient
        .from('wellen_photos')
        .select('id, market_id, created_at')
        .eq('welle_id', welleId)
        .eq('gebietsleiter_id', effectiveGlId)
        .order('created_at', { ascending: false })
        .order('id', { ascending: false })
        .range(from, to)
    );

    const marketIds = [...new Set(photos.map(photo => photo.market_id).filter((id): id is string => Boolean(id)))];
    const markets = marketIds.length > 0
      ? await fetchAdminRowsByIdChunks(freshClient, 'markets', 'id, name, chain, address, postal_code, city', marketIds) as WellenPhotoMarketRow[]
      : [];

    res.setHeader('Cache-Control', 'no-store');
    res.json(summarizeWellenPhotosByMarket(photos, markets));
  } catch (error) {
    console.error('Error fetching GL photo markets:');
    sendInternalError(res);
  }
});

// ============================================================================
// GET GL-SPECIFIC SUBMISSIONS FOR A WELLE - For GL Vorbesteller History
// ============================================================================
router.get('/:welleId/gl-submissions/:glId', requireSelfOrAdmin(req => req.params.glId), async (req: AuthRequest, res: Response) => {
  try {
    const { welleId, glId } = req.params;
    const effectiveGlId = hasAdminReadAccess(req) ? glId : getAuthenticatedGlId(req.user);
    if (!effectiveGlId) {
      return res.status(400).json({ error: 'gebietsleiter_id required' });
    }
    const freshClient = createFreshClient();

    // Fetch all submissions for this GL + wave
    const { data: submissions, error: submissionsError } = await freshClient
      .from('wellen_submissions')
      .select(WELLEN_SUBMISSION_SELECT_COLUMNS)
      .eq('welle_id', welleId)
      .eq('gebietsleiter_id', effectiveGlId)
      .order('created_at', { ascending: false });

    if (submissionsError) throw submissionsError;
    if (!submissions || submissions.length === 0) return res.json([]);

    // Collect unique IDs
    const marketIds = [...new Set(submissions.map(s => s.market_id).filter(Boolean))];
    const displayIds = submissions.filter(s => s.item_type === 'display').map(s => s.item_id).filter(Boolean);
    const kartonwareIds = submissions.filter(s => s.item_type === 'kartonware').map(s => s.item_id).filter(Boolean);
    const einzelproduktIds = submissions.filter(s => s.item_type === 'einzelprodukt').map(s => s.item_id).filter(Boolean);
    const paletteProductIds = submissions.filter(s => s.item_type === 'palette').map(s => s.item_id).filter(Boolean);
    const schutteProductIds = submissions.filter(s => s.item_type === 'schuette').map(s => s.item_id).filter(Boolean);

    // Fetch related data in parallel
    const [marketsResult, displaysResult, kartonwareResult, paletteProductsResult, schutteProductsResult] = await Promise.all([
      marketIds.length > 0
        ? freshClient.from('markets').select('id, name, chain, address, postal_code, city').in('id', marketIds)
        : { data: [] },
      displayIds.length > 0 ? freshClient.from('wellen_displays').select('id, name, item_value').in('id', displayIds) : { data: [] },
      kartonwareIds.length > 0 ? freshClient.from('wellen_kartonware').select('id, name, item_value').in('id', kartonwareIds) : { data: [] },
      paletteProductIds.length > 0 ? freshClient.from('wellen_paletten_products').select('id, name, palette_id, value_per_ve').in('id', paletteProductIds) : { data: [] },
      schutteProductIds.length > 0 ? freshClient.from('wellen_schuetten_products').select('id, name, schuette_id, value_per_ve').in('id', schutteProductIds) : { data: [] }
    ]);

    const markets = marketsResult.data || [];
    const marketById = new Map<string, any>(markets.map((market: any) => [market.id, market]));
    const getMarketHistoryFields = (marketId: string | null) => {
      const market = marketById.get(marketId || '');
      return {
        marketId,
        marketName: market?.name || 'Unknown',
        marketChain: market?.chain || '',
        marketAddress: market?.address || '',
        marketPostalCode: market?.postal_code || '',
        marketCity: market?.city || ''
      };
    };
    const displays = displaysResult.data || [];
    const kartonware = kartonwareResult.data || [];
    const einzelprodukteMap = await resolveEinzelproduktMap(freshClient, einzelproduktIds);
    const paletteProducts = paletteProductsResult.data || [];
    const schutteProducts = schutteProductsResult.data || [];

    // Fetch parent palette/schuette names
    const paletteIds = [...new Set(paletteProducts.map((p: any) => p.palette_id))].filter(Boolean);
    const schutteIds = [...new Set(schutteProducts.map((p: any) => p.schuette_id))].filter(Boolean);

    const [palettesResult, schuttenResult] = await Promise.all([
      paletteIds.length > 0 ? freshClient.from('wellen_paletten').select('id, name').in('id', paletteIds) : { data: [] },
      schutteIds.length > 0 ? freshClient.from('wellen_schuetten').select('id, name').in('id', schutteIds) : { data: [] }
    ]);

    const palettes = palettesResult.data || [];
    const schutten = schuttenResult.data || [];

    // Process standard entries (display/kartonware/einzelprodukt)
    const standardEntries = submissions.filter(s => ['display', 'kartonware', 'einzelprodukt'].includes(s.item_type));
    const standardResponses = standardEntries.map(entry => {
      let item: any;
      if (entry.item_type === 'display') item = displays.find((d: any) => d.id === entry.item_id);
      else if (entry.item_type === 'kartonware') item = kartonware.find((k: any) => k.id === entry.item_id);
      else item = einzelprodukteMap.get(entry.item_id);

      return {
        id: entry.id,
        ...getMarketHistoryFields(entry.market_id),
        itemType: entry.item_type,
        itemName: item?.name || 'Unknown',
        artikelNr: entry.artikel_nr || item?.artikelNr || null,
        ve: entry.ve_size ?? item?.ve ?? null,
        quantity: entry.quantity,
        valuePerUnit: entry.value_per_unit ?? item?.item_value ?? item?.itemValue ?? 0,
        value: entry.quantity * (entry.value_per_unit ?? item?.item_value ?? item?.itemValue ?? 0),
        timestamp: entry.created_at
      };
    });

    // Group palette entries
    const paletteEntries = submissions.filter(s => s.item_type === 'palette');
    const paletteGroups = new Map<string, any[]>();
    for (const entry of paletteEntries) {
      const product = paletteProducts.find((p: any) => p.id === entry.item_id);
      const parentId = product?.palette_id || 'unknown';
      const timestampKey = new Date(entry.created_at).toISOString().slice(0, 16);
      const key = `${entry.market_id}|${parentId}|${timestampKey}`;
      if (!paletteGroups.has(key)) paletteGroups.set(key, []);
      paletteGroups.get(key)!.push({ ...entry, product });
    }

    const paletteResponses: any[] = [];
    for (const [, entries] of paletteGroups) {
      const firstEntry = entries[0];
      const parentPalette = palettes.find((p: any) => p.id === firstEntry.product?.palette_id);
      const products = entries.map((e: any) => ({
        id: e.id,
        name: e.product?.name || 'Produkt',
        quantity: e.quantity,
        valuePerUnit: e.value_per_unit || e.product?.value_per_ve || 0,
        value: e.quantity * (e.value_per_unit || e.product?.value_per_ve || 0)
      }));
      paletteResponses.push({
        id: entries.map((e: any) => e.id).join(','),
        ...getMarketHistoryFields(firstEntry.market_id),
        itemType: 'palette',
        itemName: parentPalette?.name || 'Palette',
        parentId: firstEntry.product?.palette_id,
        quantity: 1,
        valuePerUnit: 0,
        value: products.reduce((sum: number, p: any) => sum + p.value, 0),
        timestamp: firstEntry.created_at,
        products
      });
    }

    // Group schuette entries
    const schutteEntries = submissions.filter(s => s.item_type === 'schuette');
    const schutteGroups = new Map<string, any[]>();
    for (const entry of schutteEntries) {
      const product = schutteProducts.find((p: any) => p.id === entry.item_id);
      const parentId = product?.schuette_id || 'unknown';
      const timestampKey = new Date(entry.created_at).toISOString().slice(0, 16);
      const key = `${entry.market_id}|${parentId}|${timestampKey}`;
      if (!schutteGroups.has(key)) schutteGroups.set(key, []);
      schutteGroups.get(key)!.push({ ...entry, product });
    }

    const schutteResponses: any[] = [];
    for (const [, entries] of schutteGroups) {
      const firstEntry = entries[0];
      const parentSchutte = schutten.find((s: any) => s.id === firstEntry.product?.schuette_id);
      const products = entries.map((e: any) => ({
        id: e.id,
        name: e.product?.name || 'Produkt',
        quantity: e.quantity,
        valuePerUnit: e.value_per_unit || e.product?.value_per_ve || 0,
        value: e.quantity * (e.value_per_unit || e.product?.value_per_ve || 0)
      }));
      schutteResponses.push({
        id: entries.map((e: any) => e.id).join(','),
        ...getMarketHistoryFields(firstEntry.market_id),
        itemType: 'schuette',
        itemName: parentSchutte?.name || 'Schütte',
        parentId: firstEntry.product?.schuette_id,
        quantity: 1,
        valuePerUnit: 0,
        value: products.reduce((sum: number, p: any) => sum + p.value, 0),
        timestamp: firstEntry.created_at,
        products
      });
    }

    const response = [...standardResponses, ...paletteResponses, ...schutteResponses]
      .sort((a, b) => new Date(b.timestamp).getTime() - new Date(a.timestamp).getTime());

    res.json(response);
  } catch (error: any) {
    console.error('Error fetching GL submissions:');
    sendInternalError(res);
  }
});

// ============================================================================
// GET SUBMITTED MARKET IDS FOR A WELLE + GL
// Returns distinct market IDs that have a visit and/or submission in the wave period.
// ============================================================================
router.get('/:welleId/submitted-markets/:glId', requireSelfOrAdmin(req => req.params.glId), async (req: AuthRequest, res: Response) => {
  try {
    const { welleId, glId } = req.params;
    const effectiveGlId = hasAdminReadAccess(req) ? glId : getAuthenticatedGlId(req.user);
    if (!effectiveGlId) {
      return res.status(400).json({ error: 'gebietsleiter_id required' });
    }
    const freshClient = createFreshClient();

    const { data: welleRow, error: welleError } = await freshClient
      .from('wellen')
      .select('foto_only, start_date, end_date')
      .eq('id', welleId)
      .single();

    if (welleError || !welleRow) {
      return res.status(404).json({ error: 'Wave not found' });
    }

    let myMarketIds: string[] = [];
    let allMarketIds: string[] = [];

    if (welleRow?.foto_only) {
      const [myPhotos, allPhotos] = await Promise.all([
        fetchPagedWellenMarkets<{ id: string; market_id: string }>((from, to) =>
          freshClient
            .from('wellen_photos')
            .select('id, market_id')
            .eq('welle_id', welleId)
            .eq('gebietsleiter_id', effectiveGlId)
            .order('market_id', { ascending: true })
            .order('id', { ascending: true })
            .range(from, to)
        ),
        fetchPagedWellenMarkets<{ id: string; market_id: string }>((from, to) =>
          freshClient
            .from('wellen_photos')
            .select('id, market_id')
            .eq('welle_id', welleId)
            .order('market_id', { ascending: true })
            .order('id', { ascending: true })
            .range(from, to)
        )
      ]);
      myMarketIds = [...new Set(myPhotos.map(photo => photo.market_id).filter(Boolean))];
      allMarketIds = [...new Set(allPhotos.map(photo => photo.market_id).filter(Boolean))];
    } else {
      const [mySubs, allSubs] = await Promise.all([
        fetchPagedWellenMarkets<{ id: string; market_id: string }>((from, to) =>
          freshClient
            .from('wellen_submissions')
            .select('id, market_id')
            .eq('welle_id', welleId)
            .eq('gebietsleiter_id', effectiveGlId)
            .order('market_id', { ascending: true })
            .order('id', { ascending: true })
            .range(from, to)
        ),
        fetchPagedWellenMarkets<{ id: string; market_id: string }>((from, to) =>
          freshClient
            .from('wellen_submissions')
            .select('id, market_id')
            .eq('welle_id', welleId)
            .order('market_id', { ascending: true })
            .order('id', { ascending: true })
            .range(from, to)
        )
      ]);
      myMarketIds = [...new Set(mySubs.map(submission => submission.market_id).filter(Boolean))];
      allMarketIds = [...new Set(allSubs.map(submission => submission.market_id).filter(Boolean))];
    }

    const welleMarkets = await fetchAllWelleMarketsByWelleId(freshClient, welleId);
    const assignedMarketIds = [...new Set(welleMarkets.map(row => row.market_id).filter(Boolean))];
    const visits: Array<{ market_id: string; gebietsleiter_id: string | null; visit_date: string }> = [];

    for (const marketChunk of chunkArray(assignedMarketIds, WELLE_MARKETS_FILTER_CHUNK_SIZE)) {
      const chunkVisits = await fetchPagedWellenMarkets<{ market_id: string; gebietsleiter_id: string | null; visit_date: string }>((from, to) =>
        freshClient
          .from('market_visits')
          .select('market_id, gebietsleiter_id, visit_date')
          .in('market_id', marketChunk)
          .gte('visit_date', welleRow.start_date)
          .lte('visit_date', welleRow.end_date)
          .order('visit_date', { ascending: true })
          .order('market_id', { ascending: true })
          .range(from, to)
      );
      visits.push(...chunkVisits);
    }

    const visitedMarketIds = [...new Set(
      visits
        .filter(visit => visit.gebietsleiter_id === effectiveGlId)
        .map(visit => visit.market_id)
    )];
    const allVisitedMarketIds = [...new Set(visits.map(visit => visit.market_id))];

    res.json({ marketIds: myMarketIds, allMarketIds, visitedMarketIds, allVisitedMarketIds });
  } catch (error: any) {
    console.error('Error fetching submitted markets:');
    sendInternalError(res);
  }
});

// ============================================================================
// GET ALL PROGRESS FOR A WELLE (ALL GLs) - For detailed view
// Uses wellen_submissions for individual market-specific entries
// ============================================================================
router.get('/:id/all-progress', requireAdminRead, async (req: Request, res: Response) => {
  try {
    const { id: welleId } = req.params;
    
    const freshClient = createFreshClient();

    // Check if this is a foto-only wave
    const { data: welleRow } = await freshClient.from('wellen').select('foto_only').eq('id', welleId).single();
    if (welleRow?.foto_only) {
      // Return photos instead of submissions for foto-only waves
      const { data: photos, error: photoErr } = await freshClient
        .from('wellen_photos')
        .select('id, welle_id, gebietsleiter_id, market_id, photo_url, tags, comment, created_at')
        .eq('welle_id', welleId)
        .order('created_at', { ascending: false });
      if (photoErr) throw photoErr;

      const glIds = [...new Set((photos || []).map(p => p.gebietsleiter_id).filter(Boolean))];
      const marketIds = [...new Set((photos || []).map(p => p.market_id).filter(Boolean))];

      const [glRes, marketRes] = await Promise.all([
        glIds.length > 0 ? freshClient.from('gebietsleiter').select('id, name').in('id', glIds) : { data: [] },
        marketIds.length > 0 ? freshClient.from('markets').select('id, name, chain, address, postal_code, city').in('id', marketIds) : { data: [] }
      ]);
      const glMap = new Map((glRes.data || []).map((g: any) => [g.id, g.name]));
      const marketMap = new Map((marketRes.data || []).map((m: any) => [m.id, m]));

      const enrichedPhotos = await Promise.all((photos || []).map(async p => {
        const market = marketMap.get(p.market_id) as any;
        const signedPhoto = await createSignedWellenPhotoUrl(freshClient, p.photo_url);
        return {
          id: p.id,
          photoUrl: signedPhoto.url,
          tags: p.tags || [],
          comment: p.comment || null,
          glId: p.gebietsleiter_id,
          glName: glMap.get(p.gebietsleiter_id) || 'Unbekannt',
          marketId: p.market_id,
          marketName: market?.name || 'Unbekannt',
          marketChain: market?.chain || '',
          marketAddress: [market?.address, [market?.postal_code, market?.city].filter(Boolean).join(' ')].filter(Boolean).join(', '),
          createdAt: p.created_at
        };
      }));

      return res.json({ type: 'foto', photos: enrichedPhotos });
    }
    
    // Use wellen_submissions for detailed view (individual submissions with market_id)
    const { data: submissions, error: submissionsError } = await freshClient
      .from('wellen_submissions')
      .select(WELLEN_SUBMISSION_SELECT_COLUMNS)
      .eq('welle_id', welleId)
      .order('created_at', { ascending: false });

    if (submissionsError) {
      return sendInternalError(res);
    }

    if (!submissions || submissions.length === 0) {
      return res.json([]);
    }

    const glIds = [...new Set(submissions.map(p => p.gebietsleiter_id).filter(Boolean))];
    const marketIds = [...new Set(submissions.map(p => p.market_id).filter(Boolean))];
    const displayIds = submissions.filter(p => p.item_type === 'display').map(p => p.item_id).filter(Boolean);
    const kartonwareIds = submissions.filter(p => p.item_type === 'kartonware').map(p => p.item_id).filter(Boolean);
    const einzelproduktIds = submissions.filter(p => p.item_type === 'einzelprodukt').map(p => p.item_id).filter(Boolean);
    const paletteProductIds = submissions.filter(p => p.item_type === 'palette').map(p => p.item_id).filter(Boolean);
    const schutteProductIds = submissions.filter(p => p.item_type === 'schuette').map(p => p.item_id).filter(Boolean);

    const [glsResult, glDetailsResult, marketsResult, displaysResult, kartonwareResult, paletteProductsResult, schutteProductsResult] = await Promise.all([
      glIds.length > 0 ? freshClient.from('users').select('id, email').in('id', glIds) : { data: [] },
      glIds.length > 0 ? freshClient.from('gebietsleiter').select('id, name').in('id', glIds) : { data: [] },
      marketIds.length > 0 ? freshClient.from('markets').select('id, name, chain, address, postal_code, city').in('id', marketIds) : { data: [] },
      displayIds.length > 0 ? freshClient.from('wellen_displays').select('id, name, item_value').in('id', displayIds) : { data: [] },
      kartonwareIds.length > 0 ? freshClient.from('wellen_kartonware').select('id, name, item_value').in('id', kartonwareIds) : { data: [] },
      paletteProductIds.length > 0 ? freshClient.from('wellen_paletten_products').select('id, name, palette_id, value_per_ve').in('id', paletteProductIds) : { data: [] },
      schutteProductIds.length > 0 ? freshClient.from('wellen_schuetten_products').select('id, name, schuette_id, value_per_ve').in('id', schutteProductIds) : { data: [] }
    ]);

    const gls = glsResult.data || [];
    const glDetails = glDetailsResult.data || [];
    const markets = marketsResult.data || [];
    const displays = displaysResult.data || [];
    const kartonware = kartonwareResult.data || [];
    const einzelprodukteMap = await resolveEinzelproduktMap(freshClient, einzelproduktIds);
    let paletteProducts = paletteProductsResult.data || [];
    let schutteProducts = schutteProductsResult.data || [];

    // Fetch parent palette/schuette names - direct ID match only, no fallback
    const paletteIds = [...new Set((paletteProducts || []).map((p: any) => p.palette_id))].filter(Boolean);
    const schutteIds = [...new Set((schutteProducts || []).map((p: any) => p.schuette_id))].filter(Boolean);
    
    const [palettesResult, schuttenResult] = await Promise.all([
      paletteIds.length > 0 ? freshClient.from('wellen_paletten').select('id, name').in('id', paletteIds) : { data: [] },
      schutteIds.length > 0 ? freshClient.from('wellen_schuetten').select('id, name').in('id', schutteIds) : { data: [] }
    ]);
    
    const palettes = palettesResult.data || [];
    const schutten = schuttenResult.data || [];

    // Separate entries by type
    const displayKartonwareEinzelproduktEntries = submissions.filter(p => p.item_type === 'display' || p.item_type === 'kartonware' || p.item_type === 'einzelprodukt');
    const paletteEntries = submissions.filter(p => p.item_type === 'palette');
    const schutteEntries = submissions.filter(p => p.item_type === 'schuette');

    // Process display/kartonware/einzelprodukt entries - each submission is separate
    const standardResponses = await Promise.all(displayKartonwareEinzelproduktEntries.map(async entry => {
      const gl = glDetails.find((g: any) => g.id === entry.gebietsleiter_id);
      const glUser = gls.find((u: any) => u.id === entry.gebietsleiter_id);
      const market = markets.find((m: any) => m.id === entry.market_id);
      const signedPhoto = entry.photo_url
        ? await createSignedWellenPhotoUrl(freshClient, entry.photo_url)
        : null;
      let item: any;
      if (entry.item_type === 'display') {
        item = displays.find((d: any) => d.id === entry.item_id);
      } else if (entry.item_type === 'kartonware') {
        item = kartonware.find((k: any) => k.id === entry.item_id);
      } else {
        item = einzelprodukteMap.get(entry.item_id);
      }

      return {
        id: entry.id,
        glName: gl?.name || 'Unknown',
        glEmail: glUser?.email || '',
        marketName: market?.name || 'Unknown',
        marketChain: market?.chain || '',
        marketAddress: market?.address || '',
        marketPostalCode: market?.postal_code || '',
        marketCity: market?.city || '',
        itemType: entry.item_type as 'display' | 'kartonware' | 'einzelprodukt',
        itemName: item?.name || 'Unknown',
        artikelNr: entry.artikel_nr || item?.artikelNr || null,
        ve: entry.ve_size ?? item?.ve ?? null,
        quantity: entry.quantity,
        value: entry.quantity * (entry.value_per_unit ?? item?.item_value ?? item?.itemValue ?? 0),
        timestamp: entry.created_at,
        photoUrl: signedPhoto?.url || entry.photo_url
      };
    }));

    // Group palette entries by parent palette (per GL, market, AND timestamp for same submission batch)
    const paletteGroups = new Map<string, any[]>();
    for (const entry of paletteEntries) {
      // Direct ID match only - no fallback
      const product = paletteProducts.find((p: any) => p.id === entry.item_id);
      const parentId = product?.palette_id || (palettes.length === 1 ? palettes[0].id : 'unknown');
      // Group by GL + market + palette + timestamp (rounded to same minute for batch grouping)
      const timestampKey = new Date(entry.created_at).toISOString().slice(0, 16);
      const key = `${entry.gebietsleiter_id}|${entry.market_id}|${parentId}|${timestampKey}`;
      if (!paletteGroups.has(key)) {
        paletteGroups.set(key, []);
      }
      paletteGroups.get(key)!.push({ ...entry, product });
    }

    const paletteResponses: any[] = [];
    for (const [, entries] of paletteGroups) {
      const firstEntry = entries[0];
      const gl = glDetails.find((g: any) => g.id === firstEntry.gebietsleiter_id);
      const glUser = gls.find((u: any) => u.id === firstEntry.gebietsleiter_id);
      const market = markets.find((m: any) => m.id === firstEntry.market_id);
      const parentPalette = palettes.find((p: any) => p.id === firstEntry.product?.palette_id);
      const signedPhoto = firstEntry.photo_url
        ? await createSignedWellenPhotoUrl(freshClient, firstEntry.photo_url)
        : null;

      const products = entries.map((e: any) => {
        const valueUsed = e.value_per_unit || e.product?.value_per_ve || 0;
        return {
          id: e.item_id,
          name: e.product?.name || 'Produkt',
          quantity: e.quantity,
          valuePerUnit: valueUsed,
          value: e.quantity * valueUsed
        };
      });

      const totalValue = products.reduce((sum: number, p: any) => sum + p.value, 0);

      paletteResponses.push({
        id: entries.map((e: any) => e.id).join(','),
        glName: gl?.name || 'Unknown',
        glEmail: glUser?.email || '',
        marketName: market?.name || 'Unknown',
        marketChain: market?.chain || '',
        marketAddress: market?.address || '',
        marketPostalCode: market?.postal_code || '',
        marketCity: market?.city || '',
        itemType: 'palette' as const,
        itemName: parentPalette?.name || 'Palette',
        parentId: firstEntry.product?.palette_id,
        products,
        quantity: 1,
        value: totalValue,
        timestamp: firstEntry.created_at,
        photoUrl: signedPhoto?.url || firstEntry.photo_url
      });
    }

    // Group schuette entries by parent schuette (per GL, market, AND timestamp)
    const schutteGroups = new Map<string, any[]>();
    for (const entry of schutteEntries) {
      // Direct ID match only - no fallback
      const product = schutteProducts.find((p: any) => p.id === entry.item_id);
      const parentId = product?.schuette_id || (schutten.length === 1 ? schutten[0].id : 'unknown');
      const timestampKey = new Date(entry.created_at).toISOString().slice(0, 16);
      const key = `${entry.gebietsleiter_id}|${entry.market_id}|${parentId}|${timestampKey}`;
      if (!schutteGroups.has(key)) {
        schutteGroups.set(key, []);
      }
      schutteGroups.get(key)!.push({ ...entry, product });
    }

    const schutteResponses: any[] = [];
    for (const [, entries] of schutteGroups) {
      const firstEntry = entries[0];
      const gl = glDetails.find((g: any) => g.id === firstEntry.gebietsleiter_id);
      const glUser = gls.find((u: any) => u.id === firstEntry.gebietsleiter_id);
      const market = markets.find((m: any) => m.id === firstEntry.market_id);
      const parentSchutte = schutten.find((s: any) => s.id === firstEntry.product?.schuette_id);
      const signedPhoto = firstEntry.photo_url
        ? await createSignedWellenPhotoUrl(freshClient, firstEntry.photo_url)
        : null;

      const products = entries.map((e: any) => {
        const valueUsed = e.value_per_unit || e.product?.value_per_ve || 0;
        return {
          id: e.item_id,
          name: e.product?.name || 'Produkt',
          quantity: e.quantity,
          valuePerUnit: valueUsed,
          value: e.quantity * valueUsed
        };
      });

      const totalValue = products.reduce((sum: number, p: any) => sum + p.value, 0);

      schutteResponses.push({
        id: entries.map((e: any) => e.id).join(','),
        glName: gl?.name || 'Unknown',
        glEmail: glUser?.email || '',
        marketName: market?.name || 'Unknown',
        marketChain: market?.chain || '',
        marketAddress: market?.address || '',
        marketPostalCode: market?.postal_code || '',
        marketCity: market?.city || '',
        itemType: 'schuette' as const,
        itemName: parentSchutte?.name || 'Schütte',
        parentId: firstEntry.product?.schuette_id,
        products,
        quantity: 1,
        value: totalValue,
        timestamp: firstEntry.created_at,
        photoUrl: signedPhoto?.url || firstEntry.photo_url
      });
    }

    // Combine and sort by timestamp
    const response = [...standardResponses, ...paletteResponses, ...schutteResponses]
      .sort((a, b) => new Date(b.timestamp).getTime() - new Date(a.timestamp).getTime());

    res.json(response);
  } catch (error: any) {
    sendInternalError(res);
  }
});

// ============================================================================
// GET GL CHAIN PERFORMANCE - For GL detail modal charts
// ============================================================================
router.get('/gl/:glId/chain-performance', requireSelfOrAdmin(req => req.params.glId), async (req: AuthRequest, res: Response) => {
  try {
    const { glId } = req.params;
    const effectiveGlId = hasAdminReadAccess(req) ? glId : getAuthenticatedGlId(req.user);
    if (!effectiveGlId) {
      return res.status(400).json({ error: 'gebietsleiter_id required' });
    }
    
    const freshClient = createFreshClient();
    
    // Chain groupings (same as dashboard)
    const chainGroups = {
      billa: ['Adeg', 'Billa+', 'BILLA+', 'BILLA Plus', 'BILLA+ Privat', 'BILLA Plus Privat', 'BILLA Privat'],
      spar: ['Spar', 'SPAR Privat Popovic', 'Spar Gourmet', 'Eurospar', 'Interspar'],
      zoofachhandel: [...ZOOFACHHANDEL_CHAINS],
      hagebau: ['Hagebau']
    };

    // Get all submission entries for this GL (raw - need per-entry created_at for KW grouping)
    const { data: rawAllSubs, error: progressError } = await freshClient
      .from('wellen_submissions')
      .select('welle_id, gebietsleiter_id, item_type, item_id, quantity, value_per_unit, market_id, created_at, artikel_nr, order_quantity, order_unit, order_unit_price, ve_size, price_year, price_quarter, price_source_id')
      .eq('gebietsleiter_id', effectiveGlId)
      .order('created_at', { ascending: true });
    
    const allProgress = (rawAllSubs || []).map(s => ({ ...s, current_number: s.quantity }));

    if (progressError) throw progressError;

    if (!allProgress || allProgress.length === 0) {
      return res.json({
        billa: { kwData: [], current: { displays: 0, kartonware: 0 }, goal: { displays: 0, kartonware: 0 } },
        spar: { kwData: [], current: { displays: 0, kartonware: 0 }, goal: { displays: 0, kartonware: 0 } },
        zoofachhandel: { kwData: [], current: { displays: 0, kartonware: 0 }, goal: { displays: 0, kartonware: 0 } },
        hagebau: { kwData: [], current: { displays: 0, kartonware: 0 }, goal: { displays: 0, kartonware: 0 } }
      });
    }

    // Get market info to determine chain (from direct market_id or via welle's assigned markets)
    const marketIds = [...new Set(allProgress.map(p => p.market_id).filter(Boolean))];
    let markets: any[] = [];
    if (marketIds.length > 0) {
      const { data } = await freshClient.from('markets').select('id, chain').in('id', marketIds);
      markets = data || [];
    }

    // Get welle info for goals and to determine chain when market_id is null
    const welleIds = [...new Set(allProgress.map(p => p.welle_id).filter(Boolean))];
    let displays: any[] = [];
    let kartonware: any[] = [];
    let welleMarkets: any[] = [];
    let wellen: any[] = [];
    
    if (welleIds.length > 0) {
      const [displaysResult, kartonwareResult, wellenResult] = await Promise.all([
        freshClient.from('wellen_displays').select('id, target_number, welle_id').in('welle_id', welleIds),
        freshClient.from('wellen_kartonware').select('id, target_number, welle_id').in('welle_id', welleIds),
        freshClient.from('wellen').select('id, name').in('id', welleIds)
      ]);
      const welleMarketsResult = await fetchAllWelleMarketsByWelleIds(freshClient, welleIds);
      displays = displaysResult.data || [];
      kartonware = kartonwareResult.data || [];
      welleMarkets = welleMarketsResult || [];
      wellen = wellenResult.data || [];
    }

    // Get all markets that are assigned to these wellen (for fallback chain detection)
    const welleMarketIds = [...new Set(welleMarkets.map(wm => wm.market_id))];
    if (welleMarketIds.length > 0) {
      const { data: additionalMarkets } = await freshClient.from('markets').select('id, chain').in('id', welleMarketIds);
      if (additionalMarkets) {
        // Merge with existing markets, avoiding duplicates
        const existingIds = new Set(markets.map(m => m.id));
        for (const m of additionalMarkets) {
          if (!existingIds.has(m.id)) {
            markets.push(m);
          }
        }
      }
    }

    // Helper to get calendar week from date
    const getKW = (dateStr: string) => {
      const date = new Date(dateStr);
      const startOfYear = new Date(date.getFullYear(), 0, 1);
      const days = Math.floor((date.getTime() - startOfYear.getTime()) / (24 * 60 * 60 * 1000));
      const weekNumber = Math.ceil((days + startOfYear.getDay() + 1) / 7);
      return `KW ${weekNumber}`;
    };

    // Helper to get chain group for a market
    const getChainGroupByMarket = (marketId: string): string | null => {
      const market = markets.find(m => m.id === marketId);
      if (!market) return null;
      
      for (const [group, chains] of Object.entries(chainGroups)) {
        if (chains.includes(market.chain)) return group;
      }
      return null;
    };

    // Helper to get chain group for a welle (based on its assigned markets)
    const getChainGroupByWelle = (welleId: string): string | null => {
      const welleMarketsForWelle = welleMarkets.filter(wm => wm.welle_id === welleId);
      for (const wm of welleMarketsForWelle) {
        const chainGroup = getChainGroupByMarket(wm.market_id);
        if (chainGroup) return chainGroup;
      }
      return null;
    };

    // Process progress by chain group and KW
    const chainData: Record<string, { 
      kwProgress: Record<string, { displays: number; kartonware: number }>;
      totalDisplays: number;
      totalKartonware: number;
      goalDisplays: number;
      goalKartonware: number;
    }> = {
      billa: { kwProgress: {}, totalDisplays: 0, totalKartonware: 0, goalDisplays: 0, goalKartonware: 0 },
      spar: { kwProgress: {}, totalDisplays: 0, totalKartonware: 0, goalDisplays: 0, goalKartonware: 0 },
      zoofachhandel: { kwProgress: {}, totalDisplays: 0, totalKartonware: 0, goalDisplays: 0, goalKartonware: 0 },
      hagebau: { kwProgress: {}, totalDisplays: 0, totalKartonware: 0, goalDisplays: 0, goalKartonware: 0 }
    };

    // Aggregate progress by chain and KW
    for (const progress of allProgress) {
      // Try to get chain from market_id first, then fall back to welle's assigned markets
      let chainGroup = progress.market_id ? getChainGroupByMarket(progress.market_id) : null;
      if (!chainGroup) {
        chainGroup = getChainGroupByWelle(progress.welle_id);
      }
      
      if (!chainGroup || !chainData[chainGroup]) continue;

      const kw = getKW(progress.created_at);
      
      if (!chainData[chainGroup].kwProgress[kw]) {
        chainData[chainGroup].kwProgress[kw] = { displays: 0, kartonware: 0 };
      }

      if (progress.item_type === 'display') {
        chainData[chainGroup].kwProgress[kw].displays += progress.current_number;
        chainData[chainGroup].totalDisplays += progress.current_number;
      } else if (progress.item_type === 'kartonware') {
        chainData[chainGroup].kwProgress[kw].kartonware += progress.current_number;
        chainData[chainGroup].totalKartonware += progress.current_number;
      }
    }

    // Calculate goals using proportional formula:
    // GL Goal = Total Target × (GL's Markets in Wave / Total Markets in Wave)
    
    // Get GL's markets
    const { data: glMarkets } = await freshClient
      .from('markets')
      .select('id, chain')
      .eq('gebietsleiter_id', effectiveGlId);
    const glMarketIds = new Set((glMarkets || []).map(m => m.id));
    
    // Count GL's markets per chain group
    const glMarketsPerChain: Record<string, number> = { billa: 0, spar: 0, zoofachhandel: 0, hagebau: 0 };
    for (const market of (glMarkets || [])) {
      for (const [group, chains] of Object.entries(chainGroups)) {
        if (chains.includes(market.chain)) {
          glMarketsPerChain[group]++;
          break;
        }
      }
    }
    
    // For each welle, calculate proportional goal for this GL
    const glGoalsPerChain: Record<string, { displays: number; kartonware: number }> = {
      billa: { displays: 0, kartonware: 0 },
      spar: { displays: 0, kartonware: 0 },
      zoofachhandel: { displays: 0, kartonware: 0 },
      hagebau: { displays: 0, kartonware: 0 }
    };
    
    // Fetch test GL IDs to exclude their markets from proportional goal denominator
    const { data: testGLsPerf } = await freshClient
      .from('gebietsleiter')
      .select('id')
      .eq('is_test', true);
    const testGLIdsPerf = new Set((testGLsPerf || []).map((g: any) => g.id));
    
    // Get all market-to-GL mappings for wave markets (to filter out test GL markets)
    const allWelleMarketIds = [...new Set(welleMarkets.map(wm => wm.market_id))];
    let marketGLMap: Record<string, string> = {};
    if (allWelleMarketIds.length > 0) {
      const { data: marketGLData } = await freshClient
        .from('markets')
        .select('id, gebietsleiter_id')
        .in('id', allWelleMarketIds);
      for (const m of (marketGLData || [])) {
        marketGLMap[m.id] = m.gebietsleiter_id;
      }
    }
    
    // Process each welle to calculate proportional goals
    for (const welleId of welleIds) {
      // Get total markets in this welle (excluding test GL markets from denominator)
      const welleMarketsForThis = welleMarkets.filter(wm => wm.welle_id === welleId);
      const realWelleMarketsForThis = welleMarketsForThis.filter(wm => !testGLIdsPerf.has(marketGLMap[wm.market_id]));
      const totalMarketsInWelle = realWelleMarketsForThis.length;
      if (totalMarketsInWelle === 0) continue;
      
      // Count how many of the GL's markets are in this welle
      const glMarketsInWelle = welleMarketsForThis.filter(wm => glMarketIds.has(wm.market_id)).length;
      if (glMarketsInWelle === 0) continue;
      
      // Calculate GL's ratio for this welle
      const glRatio = glMarketsInWelle / totalMarketsInWelle;
      
      // Get displays and kartonware targets for this welle
      const welleDisplays = displays.filter(d => d.welle_id === welleId);
      const welleKartonware = kartonware.filter(k => k.welle_id === welleId);
      
      const welleDisplayTarget = welleDisplays.reduce((sum, d) => sum + (d.target_number || 0), 0);
      const welleKartonwareTarget = welleKartonware.reduce((sum, k) => sum + (k.target_number || 0), 0);
      
      // Calculate GL's proportional goal for this welle
      const glDisplayGoalForWelle = Math.round(welleDisplayTarget * glRatio * 10) / 10;
      const glKartonwareGoalForWelle = Math.round(welleKartonwareTarget * glRatio * 10) / 10;
      
      // Determine chain group for this welle's markets (use first market's chain)
      const firstMarketId = welleMarketsForThis[0]?.market_id;
      const chainGroup = firstMarketId ? getChainGroupByMarket(firstMarketId) : null;
      
      if (chainGroup && glGoalsPerChain[chainGroup]) {
        glGoalsPerChain[chainGroup].displays += glDisplayGoalForWelle;
        glGoalsPerChain[chainGroup].kartonware += glKartonwareGoalForWelle;
      }
    }
    
    // Set goals for each chain
    chainData.billa.goalDisplays = Math.round(glGoalsPerChain.billa.displays * 10) / 10;
    chainData.billa.goalKartonware = Math.round(glGoalsPerChain.billa.kartonware * 10) / 10;
    chainData.spar.goalDisplays = Math.round(glGoalsPerChain.spar.displays * 10) / 10;
    chainData.spar.goalKartonware = Math.round(glGoalsPerChain.spar.kartonware * 10) / 10;
    chainData.zoofachhandel.goalDisplays = Math.round(glGoalsPerChain.zoofachhandel.displays * 10) / 10;
    chainData.zoofachhandel.goalKartonware = Math.round(glGoalsPerChain.zoofachhandel.kartonware * 10) / 10;
    chainData.hagebau.goalDisplays = Math.round(glGoalsPerChain.hagebau.displays * 10) / 10;
    chainData.hagebau.goalKartonware = Math.round(glGoalsPerChain.hagebau.kartonware * 10) / 10;

    // Convert to response format
    const formatChainResponse = (chain: string) => {
      const data = chainData[chain];
      const kwEntries = Object.entries(data.kwProgress)
        .sort((a, b) => {
          const kwA = parseInt(a[0].replace('KW ', ''));
          const kwB = parseInt(b[0].replace('KW ', ''));
          return kwA - kwB;
        });

      // Calculate cumulative values for chart
      let cumulativeDisplays = 0;
      let cumulativeKartonware = 0;
      const kwData = kwEntries.map(([kw, values]) => {
        cumulativeDisplays += values.displays;
        cumulativeKartonware += values.kartonware;
        return {
          kw,
          displays: cumulativeDisplays,
          kartonware: cumulativeKartonware
        };
      });

      return {
        kwData,
        current: { displays: data.totalDisplays, kartonware: data.totalKartonware },
        goal: { displays: data.goalDisplays, kartonware: data.goalKartonware }
      };
    };

    res.json({
      billa: formatChainResponse('billa'),
      spar: formatChainResponse('spar'),
      zoofachhandel: formatChainResponse('zoofachhandel'),
      hagebau: formatChainResponse('hagebau')
    });
  } catch (error: any) {
    sendInternalError(res);
  }
});

// ============================================================================
// IMAGE UPLOAD: Upload image to Supabase Storage
// ============================================================================
router.post('/upload-image', requireAdmin, async (req: Request, res: Response) => {
  try {
    const { image, folder, filename } = req.body;
    
    if (!image) {
      return res.status(400).json({ error: 'No image provided' });
    }

    console.log('Uploading image to wellen-images bucket...');

    // Extract base64 data (remove data:image/...;base64, prefix if present)
    let base64Data = image;
    let contentType = 'image/jpeg';
    
    if (image.startsWith('data:')) {
      const matches = image.match(/^data:([^;]+);base64,(.+)$/);
      if (matches) {
        contentType = matches[1];
        base64Data = matches[2];
      }
    }

    // Convert base64 to buffer
    const buffer = Buffer.from(base64Data, 'base64');
    if (!buffer.length || buffer.length > WELLEN_PHOTO_MAX_BYTES) {
      return res.status(400).json({ error: 'Image is empty or too large' });
    }

    // Generate unique filename
    const timestamp = Date.now();
    const randomStr = Math.random().toString(36).substring(2, 8);
    const extension = contentType.split('/')[1] || 'jpg';
    const finalFilename = filename || `${timestamp}-${randomStr}.${extension}`;
    const filePath = folder ? `${folder}/${finalFilename}` : finalFilename;

    // Upload to Supabase Storage
    const storageClient = createFreshClient();
    const { data, error } = await storageClient.storage
      .from('wellen-images')
      .upload(filePath, buffer, {
        contentType,
        upsert: true
      });

    if (error) {
      console.error('Storage upload error');
      return sendInternalError(res);
    }

    // Get public URL
    const { data: urlData } = storageClient.storage
      .from('wellen-images')
      .getPublicUrl(data.path);

    console.log('Image uploaded successfully');

    res.json({
      success: true,
      path: data.path,
      url: urlData.publicUrl
    });
  } catch (error: any) {
    console.error('Error uploading image');
    sendInternalError(res);
  }
});

// ============================================================================
// IMAGE DELETE: Delete image from Supabase Storage
// ============================================================================
router.delete('/delete-image', requireAdmin, async (req: Request, res: Response) => {
  try {
    const { path } = req.body;
    
    if (!path) {
      return res.status(400).json({ error: 'No path provided' });
    }

    console.log('Deleting image from wellen-images bucket');

    const delClient = createFreshClient();
    const { error } = await delClient.storage
      .from('wellen-images')
      .remove([path]);

    if (error) {
      console.error('Storage delete error');
      return sendInternalError(res);
    }

    console.log('✅ Image deleted successfully');
    res.json({ success: true });
  } catch (error: any) {
    console.error('Error deleting image');
    sendInternalError(res);
  }
});

// ============================================================================
// GET WAVE MARKETS WITH VISIT STATUS - For markets modal
// ============================================================================
router.get('/:id/markets-status', requireAdminRead, async (req: Request, res: Response) => {
  try {
    const { id: welleId } = req.params;
    
    // Use fresh client to avoid any caching issues
    const freshClient = createFreshClient();

    // Get wave details
    const { data: welle, error: welleError } = await freshClient
      .from('wellen')
      .select('id, name, start_date, end_date')
      .eq('id', welleId)
      .single();

    if (welleError || !welle) {
      return res.status(404).json({ error: 'Wave not found' });
    }

    // Get assigned market IDs from wellen_markets table
    const wellenMarkets = await fetchAllWelleMarketsByWelleId(freshClient, welleId);

    const assignedMarketIds = (wellenMarkets || []).map(wm => wm.market_id);
    
    console.log(`Wave ${welleId} markets-status: found ${assignedMarketIds.length} assigned markets`);

    if (assignedMarketIds.length === 0) {
      return res.json({ visited: [], notVisited: [], visitedCount: 0, totalCount: 0 });
    }

    // Get all assigned markets (including last_visit_date for checking visited without success)
    const { data: markets, error: marketsError } = await freshClient
      .from('markets')
      .select('id, name, chain, address, city, gebietsleiter_name, last_visit_date')
      .in('id', assignedMarketIds);

    const isDateInWavePeriod = (dateStr: string | null): boolean =>
      Boolean(dateStr && dateStr >= welle.start_date && dateStr <= welle.end_date);

    if (marketsError) {
      return sendInternalError(res);
    }

    // Get all submissions for this wave (each submission is a visit with progress)
    const { data: submissions, error: submissionsError } = await freshClient
      .from('wellen_submissions')
      .select(WELLEN_SUBMISSION_SELECT_COLUMNS)
      .eq('welle_id', welleId)
      .order('created_at', { ascending: false });

    if (submissionsError) {
      return sendInternalError(res);
    }

    // Get GL details for submissions
    const glIds = [...new Set((submissions || []).map(s => s.gebietsleiter_id).filter(Boolean))];
    const { data: glDetails } = await freshClient
      .from('gebietsleiter')
      .select('id, name')
      .in('id', glIds.length > 0 ? glIds : ['__none__']);

    // Get item details for submissions
    const displayIds = (submissions || []).filter(s => s.item_type === 'display').map(s => s.item_id).filter(Boolean);
    const kartonwareIds = (submissions || []).filter(s => s.item_type === 'kartonware').map(s => s.item_id).filter(Boolean);
    const paletteProductIds = (submissions || []).filter(s => s.item_type === 'palette').map(s => s.item_id).filter(Boolean);
    const schutteProductIds = (submissions || []).filter(s => s.item_type === 'schuette').map(s => s.item_id).filter(Boolean);
    const einzelproduktIds = (submissions || []).filter(s => s.item_type === 'einzelprodukt').map(s => s.item_id).filter(Boolean);

    const [displaysResult, kartonwareResult, paletteProductsResult, schutteProductsResult] = await Promise.all([
      displayIds.length > 0 ? freshClient.from('wellen_displays').select('id, name, item_value').in('id', displayIds) : { data: [] },
      kartonwareIds.length > 0 ? freshClient.from('wellen_kartonware').select('id, name, item_value').in('id', kartonwareIds) : { data: [] },
      paletteProductIds.length > 0 ? freshClient.from('wellen_paletten_products').select('id, name, palette_id, value_per_ve').in('id', paletteProductIds) : { data: [] },
      schutteProductIds.length > 0 ? freshClient.from('wellen_schuetten_products').select('id, name, schuette_id, value_per_ve').in('id', schutteProductIds) : { data: [] }
    ]);

    const displays = displaysResult.data || [];
    const kartonware = kartonwareResult.data || [];
    const paletteProducts = paletteProductsResult.data || [];
    const schutteProducts = schutteProductsResult.data || [];
    const einzelprodukteMap = await resolveEinzelproduktMap(freshClient, einzelproduktIds);

    // Get parent palette/schuette names - direct ID match only, no fallback
    const paletteIds = [...new Set(paletteProducts.map((p: any) => p.palette_id))].filter(Boolean);
    const schutteIds = [...new Set(schutteProducts.map((p: any) => p.schuette_id))].filter(Boolean);
    
    const [palettesResult, schuttenResult] = await Promise.all([
      paletteIds.length > 0 ? freshClient.from('wellen_paletten').select('id, name').in('id', paletteIds) : { data: [] },
      schutteIds.length > 0 ? freshClient.from('wellen_schuetten').select('id, name').in('id', schutteIds) : { data: [] }
    ]);
    
    const palettes = palettesResult.data || [];
    const schutten = schuttenResult.data || [];

    // Group submissions by market
    const submissionsByMarket = new Map<string, any[]>();
    for (const sub of (submissions || [])) {
      if (!submissionsByMarket.has(sub.market_id)) {
        submissionsByMarket.set(sub.market_id, []);
      }
      submissionsByMarket.get(sub.market_id)!.push(sub);
    }

    // A real market visit counts for the entire wave period, independently of selling days.
    const visitHistory: Array<{ market_id: string; visit_date: string }> = [];
    for (const marketChunk of chunkArray(assignedMarketIds, WELLE_MARKETS_FILTER_CHUNK_SIZE)) {
      const chunkVisits = await fetchPagedWellenMarkets<{ market_id: string; visit_date: string }>((from, to) =>
        freshClient
          .from('market_visits')
          .select('market_id, visit_date')
          .in('market_id', marketChunk)
          .gte('visit_date', welle.start_date)
          .lte('visit_date', welle.end_date)
          .order('visit_date', { ascending: false })
          .order('market_id', { ascending: true })
          .range(from, to)
      );
      visitHistory.push(...chunkVisits);
    }

    const latestVisitByMarket = new Map<string, string>();
    for (const visit of visitHistory) {
      const currentLatest = latestVisitByMarket.get(visit.market_id);
      if (!currentLatest || visit.visit_date > currentLatest) {
        latestVisitByMarket.set(visit.market_id, visit.visit_date);
      }
    }

    // Build visited markets with their activity details
    const visited: any[] = [];
    const visitedNoSuccess: any[] = [];
    const notVisited: any[] = [];

    for (const market of (markets || [])) {
      const marketSubs = submissionsByMarket.get(market.id) || [];
      
      if (marketSubs.length > 0) {
        // Find the first (most recent) submission's GL and date
        const firstSub = marketSubs[0];
        const gl = (glDetails || []).find((g: any) => g.id === firstSub.gebietsleiter_id);
        
        // Build activity entries grouped by timestamp
        const activities: any[] = [];
        const subsByTimestamp = new Map<string, any[]>();
        
        for (const sub of marketSubs) {
          const tsKey = new Date(sub.created_at).toISOString().slice(0, 16);
          if (!subsByTimestamp.has(tsKey)) {
            subsByTimestamp.set(tsKey, []);
          }
          subsByTimestamp.get(tsKey)!.push(sub);
        }

        for (const [, subs] of subsByTimestamp) {
          const subGl = (glDetails || []).find((g: any) => g.id === subs[0].gebietsleiter_id);
          
          // Separate display/kartonware/einzelprodukt from palette/schuette
          const displayKartonwareEinzelproduktSubs = subs.filter((s: any) => s.item_type === 'display' || s.item_type === 'kartonware' || s.item_type === 'einzelprodukt');
          const paletteSubs = subs.filter((s: any) => s.item_type === 'palette');
          const schuetteSubs = subs.filter((s: any) => s.item_type === 'schuette');
          
          const items: any[] = [];
          
          // Process display/kartonware/einzelprodukt individually
          for (const s of displayKartonwareEinzelproduktSubs) {
            let itemName = 'Unknown';
            let itemValue = 0;
            if (s.item_type === 'display') {
              const d = displays.find((x: any) => x.id === s.item_id);
              itemName = d?.name || 'Display';
              itemValue = (d?.item_value || 0) * s.quantity;
            } else if (s.item_type === 'kartonware') {
              const k = kartonware.find((x: any) => x.id === s.item_id);
              itemName = k?.name || 'Kartonware';
              itemValue = (k?.item_value || 0) * s.quantity;
            } else {
              const e = einzelprodukteMap.get(s.item_id);
              itemName = e?.name || 'Einzelprodukt';
              itemValue = (e?.itemValue || 0) * s.quantity;
            }
            const einzelprodukt = s.item_type === 'einzelprodukt' ? einzelprodukteMap.get(s.item_id) : null;
            items.push({
              type: s.item_type,
              name: itemName,
              quantity: s.quantity,
              value: itemValue,
              artikelNr: einzelprodukt?.artikelNr || null,
              ve: einzelprodukt?.ve ?? null
            });
          }
          
          // Group palette products by parent palette - direct ID match only
          const paletteGroups = new Map<string, any[]>();
          for (const s of paletteSubs) {
            const p = paletteProducts.find((x: any) => x.id === s.item_id);
            const parentId = p?.palette_id || 'unknown';
            if (!paletteGroups.has(parentId)) paletteGroups.set(parentId, []);
            paletteGroups.get(parentId)!.push({ ...s, product: p });
          }
          for (const [parentId, groupSubs] of paletteGroups) {
            const parent = palettes.find((x: any) => x.id === parentId);
            const products = groupSubs.map((gs: any) => ({
              name: gs.product?.name || 'Produkt',
              quantity: gs.quantity,
              value: (gs.value_per_unit || gs.product?.value_per_ve || 0) * gs.quantity
            }));
            const totalValue = products.reduce((sum: number, p: any) => sum + p.value, 0);
            items.push({
              type: 'palette',
              name: parent?.name || (palettes.length > 0 ? palettes[0].name : 'Palette'),
              quantity: 1,
              value: totalValue,
              products
            });
          }
          
          // Group schuette products by parent schuette - direct ID match only
          const schutteGroups = new Map<string, any[]>();
          for (const s of schuetteSubs) {
            const p = schutteProducts.find((x: any) => x.id === s.item_id);
            const parentId = p?.schuette_id || 'unknown';
            if (!schutteGroups.has(parentId)) schutteGroups.set(parentId, []);
            schutteGroups.get(parentId)!.push({ ...s, product: p });
          }
          for (const [parentId, groupSubs] of schutteGroups) {
            const parent = schutten.find((x: any) => x.id === parentId);
            const products = groupSubs.map((gs: any) => ({
              name: gs.product?.name || 'Produkt',
              quantity: gs.quantity,
              value: (gs.value_per_unit || gs.product?.value_per_ve || 0) * gs.quantity
            }));
            const totalValue = products.reduce((sum: number, p: any) => sum + p.value, 0);
            items.push({
              type: 'schuette',
              name: parent?.name || (schutten.length > 0 ? schutten[0].name : 'Schütte'),
              quantity: 1,
              value: totalValue,
              products
            });
          }

          activities.push({
            glName: subGl?.name || 'Unknown',
            timestamp: subs[0].created_at,
            items,
            totalValue: items.reduce((sum: number, i: any) => sum + i.value, 0)
          });
        }

        visited.push({
          id: market.id,
          name: market.name,
          chain: market.chain,
          address: market.address,
          city: market.city,
          gebietsleiter: market.gebietsleiter_name,
          visitedBy: gl?.name || 'Unknown',
          visitedAt: firstSub.created_at,
          activities
        });
      } else {
        const visitInPeriod = latestVisitByMarket.get(market.id);

        if (visitInPeriod) {
          visitedNoSuccess.push({
            id: market.id,
            name: market.name,
            chain: market.chain,
            address: market.address,
            city: market.city,
            gebietsleiter: market.gebietsleiter_name,
            lastVisitDate: visitInPeriod
          });
        } else if (isDateInWavePeriod(market.last_visit_date)) {
          // Fallback to last_visit_date for visits recorded before market_visits table existed
          visitedNoSuccess.push({
            id: market.id,
            name: market.name,
            chain: market.chain,
            address: market.address,
            city: market.city,
            gebietsleiter: market.gebietsleiter_name,
            lastVisitDate: market.last_visit_date
          });
        } else {
          notVisited.push({
            id: market.id,
            name: market.name,
            chain: market.chain,
            address: market.address,
            city: market.city,
            gebietsleiter: market.gebietsleiter_name
          });
        }
      }
    }

    // Sort visited by most recent visit first
    visited.sort((a, b) => new Date(b.visitedAt).getTime() - new Date(a.visitedAt).getTime());
    // Sort visited without success by most recent visit first
    visitedNoSuccess.sort((a, b) => new Date(b.lastVisitDate).getTime() - new Date(a.lastVisitDate).getTime());
    // Sort not visited alphabetically
    notVisited.sort((a, b) => a.name.localeCompare(b.name));

    res.json({
      visited,
      visitedNoSuccess,
      notVisited,
      visitedCount: visited.length,
      visitedNoSuccessCount: visitedNoSuccess.length,
      totalCount: markets?.length || 0
    });
  } catch (error: any) {
    console.error('Error fetching wave markets status:');
    sendInternalError(res);
  }
});

// ============================================================================
// TEMPORARY: EXPORT WELLEN_SUBMISSIONS TO EXCEL
// ============================================================================
router.get('/export/submissions', requireAdminRead, async (req: Request, res: Response) => {
  try {
    const freshClient = createFreshClient();
    
    // Get all submissions
    const { data: submissions, error: subError } = await freshClient
      .from('wellen_submissions')
      .select(WELLEN_SUBMISSION_SELECT_COLUMNS)
      .order('created_at', { ascending: false });
    
    if (subError) throw subError;
    
    if (!submissions || submissions.length === 0) {
      return res.status(404).json({ error: 'No submissions found' });
    }
    
    // Collect unique IDs
    const welleIds = [...new Set(submissions.map(s => s.welle_id).filter(Boolean))];
    const glIds = [...new Set(submissions.map(s => s.gebietsleiter_id).filter(Boolean))];
    const marketIds = [...new Set(submissions.map(s => s.market_id).filter(Boolean))];
    
    // Fetch wellen names
    const { data: wellen } = await freshClient
      .from('wellen')
      .select('id, name')
      .in('id', welleIds);
    const welleMap = new Map((wellen || []).map(w => [w.id, w.name]));
    
    // Fetch GL names
    const { data: gls } = await freshClient
      .from('gebietsleiter')
      .select('id, name')
      .in('id', glIds);
    const glMap = new Map((gls || []).map(g => [g.id, g.name]));
    
    // Fetch market names
    const { data: markets } = await freshClient
      .from('markets')
      .select('id, name, chain, address, city')
      .in('id', marketIds);
    const marketMap = new Map((markets || []).map(m => [m.id, m]));
    
    // Fetch item names (products, displays, palettes, schuetten)
    const itemIds = [...new Set(submissions.map(s => s.item_id).filter(Boolean))];
    const einzelproduktIdsForExport = submissions.filter(s => s.item_type === 'einzelprodukt').map(s => s.item_id).filter(Boolean);
    
    // Try to fetch from various product tables
    const { data: wellenDisplays } = await freshClient
      .from('wellen_displays')
      .select('id, name')
      .in('id', itemIds);
    
    const { data: wellenPaletten } = await freshClient
      .from('wellen_paletten')
      .select('id, name')
      .in('id', itemIds);
    
    const { data: wellenSchuetten } = await freshClient
      .from('wellen_schuetten')
      .select('id, name')
      .in('id', itemIds);
    
    const { data: wellenKartonware } = await freshClient
      .from('wellen_kartonware')
      .select('id, name')
      .in('id', itemIds);
    
    // Build item name map — einzelprodukt uses dual-source resolver
    const itemMap = new Map<string, string>();
    (wellenDisplays || []).forEach(d => itemMap.set(d.id, d.name));
    (wellenPaletten || []).forEach(p => itemMap.set(p.id, p.name));
    (wellenSchuetten || []).forEach(s => itemMap.set(s.id, s.name));
    (wellenKartonware || []).forEach(k => itemMap.set(k.id, k.name));
    const einzelprodukteMapExport = await resolveEinzelproduktMap(freshClient, einzelproduktIdsForExport);
    einzelprodukteMapExport.forEach((e, id) => { if (!itemMap.has(id)) itemMap.set(id, e.name); });
    
    // Transform submissions to readable format
    const excelData = submissions.map(sub => {
      const market = marketMap.get(sub.market_id);
      const einzelproduktMeta = sub.item_type === 'einzelprodukt' ? einzelprodukteMapExport.get(sub.item_id) : null;
      return {
        'ID': sub.id,
        'Welle ID': sub.welle_id,
        'Welle Name': welleMap.get(sub.welle_id) || sub.welle_id,
        'Gebietsleiter ID': sub.gebietsleiter_id,
        'Gebietsleiter Name': glMap.get(sub.gebietsleiter_id) || sub.gebietsleiter_id,
        'Market ID': sub.market_id,
        'Market Name': market?.name || sub.market_id,
        'Market Chain': market?.chain || '',
        'Market Address': market?.address || '',
        'Market City': market?.city || '',
        'Item Type': sub.item_type,
        'Item ID': sub.item_id,
        'Item Name': itemMap.get(sub.item_id) || sub.item_id,
        'Artikelnummer': sub.artikel_nr || einzelproduktMeta?.artikelNr || '',
        'Bestellmenge': sub.order_quantity ?? sub.quantity,
        'Bestelleinheit': sub.order_unit || 'Stück',
        'Preis pro Bestelleinheit': sub.order_unit_price ?? sub.value_per_unit,
        'Preisquartal': sub.price_year ? `Q${sub.price_quarter} ${sub.price_year}` : '',
        'VE': einzelproduktMeta?.ve ?? '',
        'Quantity': sub.quantity,
        'Value Per Unit': sub.value_per_unit,
        'Created At': sub.created_at
      };
    });
    
    const buffer = await createExcelBuffer('Submissions', excelData, [
      38, // ID
      38, // Welle ID
      30, // Welle Name
      38, // GL ID
      25, // GL Name
      38, // Market ID
      30, // Market Name
      15, // Market Chain
      40, // Market Address
      20, // Market City
      12, // Item Type
      38, // Item ID
      40, // Item Name
      18, // Artikelnummer
      10, // VE
      10, // Quantity
      15, // Value Per Unit
      25, // Created At
    ]);
    
    // Set headers and send file
    res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    res.setHeader('Content-Disposition', 'attachment; filename=wellen_submissions_export.xlsx');
    res.send(buffer);
    
    console.log(`Exported ${submissions.length} submissions to Excel`);
  } catch (error: any) {
    console.error('Error exporting submissions:');
    sendInternalError(res);
  }
});

// ============================================================================
// UPDATE INDIVIDUAL SUBMISSION QUANTITY
// ============================================================================
router.put('/submissions/:submissionId', requireOwnedRowOrAdmin('wellen_submissions', 'gebietsleiter_id', 'submissionId'), async (req: Request, res: Response) => {
  try {
    const { submissionId } = req.params;
    const { quantity } = req.body;

    if (typeof quantity !== 'number' || quantity < 0) {
      return res.status(400).json({ error: 'Invalid quantity' });
    }

    const freshClient = createFreshClient();

    // Get the original submission to find related progress entry
    const { data: submission, error: fetchError } = await freshClient
      .from('wellen_submissions')
      .select(WELLEN_SUBMISSION_SELECT_COLUMNS)
      .eq('id', submissionId)
      .single();

    if (fetchError || !submission) {
      return res.status(404).json({ error: 'Submission not found' });
    }

    const oldQuantity = submission.quantity;
    const quantityDiff = quantity - oldQuantity;

    // Update the submission
    const { error: updateError } = await freshClient
      .from('wellen_submissions')
      .update({ quantity })
      .eq('id', submissionId);

    if (updateError) {
      if(catalogErrorMessage(updateError))return res.status(422).json({error:catalogErrorMessage(updateError)});
      return sendInternalError(res);
    }

    res.json({ message: 'Submission updated', submissionId, newQuantity: quantity });
  } catch (error) {
    console.error('Error updating submission:');
    res.status(500).json({ error: 'Failed to update submission' });
  }
});

// ============================================================================
// DELETE INDIVIDUAL SUBMISSION
// ============================================================================
router.delete('/submissions/:submissionId', requireOwnedRowOrAdmin('wellen_submissions', 'gebietsleiter_id', 'submissionId'), async (req: Request, res: Response) => {
  try {
    const { submissionId } = req.params;

    const freshClient = createFreshClient();

    // Get the original submission first
    const { data: submission, error: fetchError } = await freshClient
      .from('wellen_submissions')
      .select(WELLEN_SUBMISSION_SELECT_COLUMNS)
      .eq('id', submissionId)
      .single();

    if (fetchError || !submission) {
      return res.status(404).json({ error: 'Submission not found' });
    }

    // Delete the submission
    const { error: deleteError } = await freshClient
      .from('wellen_submissions')
      .delete()
      .eq('id', submissionId);

    if (deleteError) {
      return sendInternalError(res);
    }

    res.json({ message: 'Submission deleted', submissionId });
  } catch (error) {
    console.error('Error deleting submission:');
    res.status(500).json({ error: 'Failed to delete submission' });
  }
});

// ============================================================================
// EXPORT SUBMISSIONS TO EXCEL
// ============================================================================
router.get('/export/progress', requireAdminRead, async (req: Request, res: Response) => {
  try {
    const freshClient = createFreshClient();
    
    const { data: submissions, error: subsError } = await freshClient
      .from('wellen_submissions')
      .select(WELLEN_SUBMISSION_SELECT_COLUMNS)
      .order('created_at', { ascending: false });
    
    if (subsError) throw subsError;
    
    if (!submissions || submissions.length === 0) {
      return res.status(404).json({ error: 'No submissions found' });
    }
    
    const welleIds = [...new Set(submissions.map(p => p.welle_id).filter(Boolean))];
    const glIds = [...new Set(submissions.map(p => p.gebietsleiter_id).filter(Boolean))];
    
    const { data: wellen } = await freshClient.from('wellen').select('id, name').in('id', welleIds);
    const welleMap = new Map((wellen || []).map(w => [w.id, w.name]));
    
    const { data: gls } = await freshClient.from('gebietsleiter').select('id, name').in('id', glIds);
    const glMap = new Map((gls || []).map(g => [g.id, g.name]));
    
    const itemIds = [...new Set(submissions.map(p => p.item_id).filter(Boolean))];
    const einzelproduktIdsForExport = submissions.filter(s => s.item_type === 'einzelprodukt').map(s => s.item_id).filter(Boolean);
    
    const [wellenDisplays, wellenPaletten, wellenSchuetten, wellenKartonware] = await Promise.all([
      freshClient.from('wellen_displays').select('id, name').in('id', itemIds),
      freshClient.from('wellen_paletten').select('id, name').in('id', itemIds),
      freshClient.from('wellen_schuetten').select('id, name').in('id', itemIds),
      freshClient.from('wellen_kartonware').select('id, name').in('id', itemIds)
    ]);
    
    const itemMap = new Map<string, string>();
    (wellenDisplays.data || []).forEach(d => itemMap.set(d.id, d.name));
    (wellenPaletten.data || []).forEach(p => itemMap.set(p.id, p.name));
    (wellenSchuetten.data || []).forEach(s => itemMap.set(s.id, s.name));
    (wellenKartonware.data || []).forEach(k => itemMap.set(k.id, k.name));
    const einzelprodukteMapExport = await resolveEinzelproduktMap(freshClient, einzelproduktIdsForExport);
    einzelprodukteMapExport.forEach((e, id) => { if (!itemMap.has(id)) itemMap.set(id, e.name); });
    
    const excelData = submissions.map(s => {
      const einzelproduktMeta = s.item_type === 'einzelprodukt' ? einzelprodukteMapExport.get(s.item_id) : null;
      return {
        'ID': s.id,
        'Welle ID': s.welle_id,
        'Welle Name': welleMap.get(s.welle_id) || s.welle_id,
        'Gebietsleiter ID': s.gebietsleiter_id,
        'Gebietsleiter Name': glMap.get(s.gebietsleiter_id) || s.gebietsleiter_id,
        'Market ID': s.market_id,
        'Item Type': s.item_type,
        'Item ID': s.item_id,
        'Item Name': itemMap.get(s.item_id) || s.item_id,
        'Artikelnummer': s.artikel_nr || einzelproduktMeta?.artikelNr || '',
        'Bestellmenge': s.order_quantity ?? s.quantity,
        'Bestelleinheit': s.order_unit || 'Stück',
        'Preis pro Bestelleinheit': s.order_unit_price ?? s.value_per_unit,
        'Preisquartal': s.price_year ? `Q${s.price_quarter} ${s.price_year}` : '',
        'VE': einzelproduktMeta?.ve ?? '',
        'Quantity': s.quantity,
        'Value Per Unit': s.value_per_unit,
        'Created At': s.created_at
      };
    });
    
    const buffer = await createExcelBuffer('Submissions', excelData, [
      38, 38, 30, 38, 25,
      20, 12, 38, 40, 18,
      10, 10, 15, 25
    ]);
    
    res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    res.setHeader('Content-Disposition', 'attachment; filename=wellen_submissions_export.xlsx');
    res.send(buffer);
    
    console.log(`Exported ${submissions.length} submission entries to Excel`);
  } catch (error: any) {
    console.error('Error exporting submissions:');
    sendInternalError(res);
  }
});

// ============================================================================
// DELIVERY PHOTO ENDPOINTS
// ============================================================================

/**
 * GET /wellen/market/:marketId/pending-photos
 * Get Vorbesteller submissions for a market that don't have delivery photos yet
 * Returns grouped items with palette/schuette parents and their nested products
 */
router.get('/market/:marketId/pending-photos', async (req: AuthRequest, res: Response) => {
  try {
    const { marketId } = req.params;
    const freshClient = createFreshClient();

    console.log('Checking pending delivery photos for market');

    // Get submissions without delivery photos for this market
    let submissionsQuery = freshClient
      .from('wellen_submissions')
      .select(`
        id,
        welle_id,
        gebietsleiter_id,
        item_type,
        item_id,
        quantity,
        created_at,
        wellen (
          id,
          name
        )
      `)
      .eq('market_id', marketId)
      .is('delivery_photo_url', null)
      .order('created_at', { ascending: false });

    if (!hasAdminReadAccess(req)) {
      submissionsQuery = submissionsQuery.eq('gebietsleiter_id', getAuthenticatedGlId(req.user));
    }

    const { data: submissions, error } = await submissionsQuery;

    if (error) {
      console.error('Error fetching pending photos');
      return sendInternalError(res);
    }

    if (!submissions || submissions.length === 0) {
      return res.json([]);
    }

    // Get item IDs by type
    const displayIds = submissions.filter(s => s.item_type === 'display').map(s => s.item_id);
    const kartonwareIds = submissions.filter(s => s.item_type === 'kartonware').map(s => s.item_id);
    const einzelproduktIds = submissions.filter(s => s.item_type === 'einzelprodukt').map(s => s.item_id);
    const paletteProductIds = submissions.filter(s => s.item_type === 'palette').map(s => s.item_id);
    const schutteProductIds = submissions.filter(s => s.item_type === 'schuette').map(s => s.item_id);

    // Fetch item details including parent IDs for palette/schuette products
    const [displays, kartonware, paletteProducts, schutteProducts] = await Promise.all([
      displayIds.length > 0 
        ? freshClient.from('wellen_displays').select('id, name').in('id', displayIds)
        : { data: [] },
      kartonwareIds.length > 0 
        ? freshClient.from('wellen_kartonware').select('id, name').in('id', kartonwareIds)
        : { data: [] },
      paletteProductIds.length > 0 
        ? freshClient.from('wellen_paletten_products').select('id, name, palette_id').in('id', paletteProductIds)
        : { data: [] },
      schutteProductIds.length > 0 
        ? freshClient.from('wellen_schuetten_products').select('id, name, schuette_id').in('id', schutteProductIds)
        : { data: [] }
    ]);

    const einzelprodukteMap = await resolveEinzelproduktMap(freshClient, einzelproduktIds);

    // Get parent palette/schuette names
    const paletteParentIds = [...new Set((paletteProducts.data || []).map((p: any) => p.palette_id).filter(Boolean))];
    const schutteParentIds = [...new Set((schutteProducts.data || []).map((s: any) => s.schuette_id).filter(Boolean))];

    const [palettes, schuetten] = await Promise.all([
      paletteParentIds.length > 0
        ? freshClient.from('wellen_paletten').select('id, name').in('id', paletteParentIds)
        : { data: [] },
      schutteParentIds.length > 0
        ? freshClient.from('wellen_schuetten').select('id, name').in('id', schutteParentIds)
        : { data: [] }
    ]);

    // Build lookups
    const itemDetails: Record<string, { name: string; parentId?: string; artikelNr?: string | null; ve?: number | string | null }> = {};
    const parentNames: Record<string, string> = {};

    (displays.data || []).forEach((d: any) => { itemDetails[d.id] = { name: d.name }; });
    (kartonware.data || []).forEach((k: any) => { itemDetails[k.id] = { name: k.name }; });
    einzelprodukteMap.forEach((e, id) => { itemDetails[id] = { name: e.name, artikelNr: e.artikelNr, ve: e.ve }; });
    (paletteProducts.data || []).forEach((p: any) => { itemDetails[p.id] = { name: p.name, parentId: p.palette_id }; });
    (schutteProducts.data || []).forEach((s: any) => { itemDetails[s.id] = { name: s.name, parentId: s.schuette_id }; });
    
    (palettes.data || []).forEach((p: any) => { parentNames[p.id] = p.name; });
    (schuetten.data || []).forEach((s: any) => { parentNames[s.id] = s.name; });

    // Group submissions by created_at timestamp (rounded to minute) to identify "visits"
    const groupedSubmissions: Record<string, any[]> = {};
    submissions.forEach(sub => {
      const timestamp = new Date(sub.created_at).toISOString().slice(0, 16); // YYYY-MM-DDTHH:mm
      if (!groupedSubmissions[timestamp]) {
        groupedSubmissions[timestamp] = [];
      }
      groupedSubmissions[timestamp].push(sub);
    });

    // Get the most recent group (last visit)
    const sortedTimestamps = Object.keys(groupedSubmissions).sort().reverse();
    const lastVisitTimestamp = sortedTimestamps[0];
    const lastVisitSubmissions = groupedSubmissions[lastVisitTimestamp] || [];

    // Group palette/schuette products by their parent container
    const parentGroups: Record<string, { 
      parentId: string; 
      parentName: string; 
      parentType: 'palette' | 'schuette';
      welleName: string;
      products: Array<{ id: string; name: string; quantity: number }>;
      submissionIds: string[];
    }> = {};

    const standaloneItems: any[] = [];

    lastVisitSubmissions.forEach((sub: any) => {
      const details = itemDetails[sub.item_id];
      const itemName = details?.name || `${sub.item_type} (Unknown)`;
      
      if ((sub.item_type === 'palette' || sub.item_type === 'schuette') && details?.parentId) {
        const parentId = details.parentId;
        const key = `${sub.item_type}-${parentId}`;
        
        if (!parentGroups[key]) {
          parentGroups[key] = {
            parentId,
            parentName: parentNames[parentId] || `${sub.item_type === 'palette' ? 'Palette' : 'Schütte'} (Unknown)`,
            parentType: sub.item_type,
            welleName: sub.wellen?.name || 'Unbekannt',
            products: [],
            submissionIds: []
          };
        }
        
        parentGroups[key].products.push({
          id: sub.id,
          name: itemName,
          quantity: sub.quantity
        });
        parentGroups[key].submissionIds.push(sub.id);
      } else {
        // Display, kartonware, einzelprodukt - standalone items
        standaloneItems.push({
          id: sub.id,
          itemName,
          itemType: sub.item_type,
          artikelNr: details?.artikelNr || null,
          ve: details?.ve ?? null,
          quantity: sub.quantity,
          welleName: sub.wellen?.name || 'Unbekannt',
          createdAt: sub.created_at
        });
      }
    });

    // Convert parent groups to result format
    const groupedItems = Object.values(parentGroups).map(group => ({
      id: group.submissionIds.join(','), // Comma-separated IDs for all products in this group
      itemName: group.parentName,
      itemType: group.parentType,
      quantity: group.products.reduce((sum, p) => sum + p.quantity, 0),
      welleName: group.welleName,
      createdAt: lastVisitSubmissions[0]?.created_at,
      products: group.products
    }));

    // Combine: grouped items first, then standalone items
    const result = [...groupedItems, ...standaloneItems];

    console.log(`Found ${result.length} pending delivery-photo items (${groupedItems.length} grouped, ${standaloneItems.length} standalone)`);
    res.json(result);
  } catch (error: any) {
    console.error('Error fetching pending photos');
    sendInternalError(res);
  }
});

/**
 * POST /wellen/upload-delivery-photo
 * Upload a delivery verification photo and link it to submissions
 */
router.post('/upload-delivery-photo', async (req: AuthRequest, res: Response) => {
  try {
    const { submissionIds, imageData } = req.body;

    if (!submissionIds || !Array.isArray(submissionIds) || submissionIds.length === 0) {
      return res.status(400).json({ error: 'submissionIds array is required' });
    }

    if (!imageData) {
      return res.status(400).json({ error: 'imageData is required' });
    }

    console.log('Uploading delivery photo for submissions');

    const freshClient = createFreshClient();
    const { data: submissionRows, error: ownershipError } = await freshClient
      .from('wellen_submissions')
      .select('id, gebietsleiter_id')
      .in('id', submissionIds);

    if (ownershipError) {
      console.error('Error checking delivery photo submission ownership:');
      return sendInternalError(res);
    }

    const allowedSubmissionIds = (submissionRows || [])
      .filter((submission: any) => req.user?.role === 'admin' || submission.gebietsleiter_id === getAuthenticatedGlId(req.user))
      .map((submission: any) => submission.id);

    if (allowedSubmissionIds.length !== submissionIds.length) {
      return res.status(403).json({ error: 'Access denied for one or more submissions' });
    }

    let parsedImage;
    try {
      parsedImage = parseDeliveryImageData(imageData);
    } catch {
      return res.status(400).json({ error: 'Unsupported delivery photo type' });
    }
    const filePath = `delivery/${new Date().toISOString().slice(0, 10)}/${randomUUID()}.${parsedImage.extension}`;

    // Convert base64 to buffer
    const buffer = Buffer.from(parsedImage.base64Data, 'base64');
    if (!buffer.length || buffer.length > DELIVERY_PHOTO_MAX_BYTES) {
      return res.status(400).json({ error: 'Delivery photo is empty or too large' });
    }

    // Upload to Supabase Storage - dedicated bucket for delivery photos
    const { error: uploadError } = await freshClient.storage
      .from(DELIVERY_PHOTOS_BUCKET)
      .upload(filePath, buffer, {
        contentType: parsedImage.mimeType,
        cacheControl: '3600',
        upsert: false
      });

    if (uploadError) {
      console.error('Delivery photo upload error');
      return sendInternalError(res);
    }

    const signedPhoto = await createSignedDeliveryPhotoUrl(freshClient, filePath);

    // Update all submissions with the delivery photo URL
    const { error: updateError } = await freshClient
      .from('wellen_submissions')
      .update({ delivery_photo_url: filePath })
      .in('id', allowedSubmissionIds);

    if (updateError) {
      console.error('Error updating delivery-photo submissions');
      return sendInternalError(res);
    }

    console.log('Delivery photo uploaded and linked to submissions');
    res.json({
      success: true,
      photoUrl: signedPhoto.url,
      photoPath: filePath,
      updatedCount: allowedSubmissionIds.length
    });
  } catch (error: any) {
    console.error('Error uploading delivery photo');
    sendInternalError(res);
  }
});

/**
 * POST /wellen/upload-delivery-photos-per-item
 * Upload individual delivery photos per palette/schütte
 * Each photo is linked to the parent and all its child products
 */
router.post('/upload-delivery-photos-per-item', async (req: AuthRequest, res: Response) => {
  try {
    const { photos } = req.body;

    if (!photos || !Array.isArray(photos) || photos.length === 0) {
      return res.status(400).json({ error: 'photos array is required' });
    }

    console.log(`Uploading ${photos.length} individual delivery photos`);

    const freshClient = createFreshClient();
    let totalUpdated = 0;

    for (const photoItem of photos) {
      const { submissionId, photoBase64 } = photoItem;

      if (!submissionId || !photoBase64) {
        console.warn('Skipping photo item with missing data');
        continue;
      }

      const { data: ownershipSubmission, error: ownershipError } = await freshClient
        .from('wellen_submissions')
        .select('id, gebietsleiter_id')
        .eq('id', submissionId)
        .maybeSingle();

      if (ownershipError) {
        console.error('Delivery-photo ownership check failed:');
        continue;
      }

      if (!ownershipSubmission || (req.user?.role !== 'admin' && ownershipSubmission.gebietsleiter_id !== getAuthenticatedGlId(req.user))) {
        console.warn('Skipping delivery photo for unauthorized submission');
        continue;
      }

      let parsedImage;
      try {
        parsedImage = parseDeliveryImageData(photoBase64);
      } catch {
        console.warn('Skipping unsupported delivery photo type');
        continue;
      }
      const filePath = `delivery/${new Date().toISOString().slice(0, 10)}/${randomUUID()}.${parsedImage.extension}`;

      // Convert base64 to buffer
      const buffer = Buffer.from(parsedImage.base64Data, 'base64');
      if (!buffer.length || buffer.length > DELIVERY_PHOTO_MAX_BYTES) {
        console.warn('Skipping empty or oversized delivery photo');
        continue;
      }

      // Upload to Supabase Storage - dedicated bucket for delivery photos
      const { error: uploadError } = await freshClient.storage
        .from(DELIVERY_PHOTOS_BUCKET)
        .upload(filePath, buffer, {
          contentType: parsedImage.mimeType,
          cacheControl: '3600',
          upsert: false
        });

      if (uploadError) {
        console.error('Delivery-photo upload failed');
        continue;
      }

      // First, get the parent submission to find its palette/schuette details
      const { data: parentSubmission, error: parentError } = await freshClient
        .from('wellen_submissions')
        .select('id, parent_palette_id, market_id, welle_id, gebietsleiter_id')
        .eq('id', submissionId)
        .single();

      if (parentError || !parentSubmission) {
        console.error('Parent submission not found for delivery photo');
        // Still try to update just this one
        const { error: fallbackUpdateError } = await freshClient
          .from('wellen_submissions')
          .update({ delivery_photo_url: filePath })
          .eq('id', submissionId)
          .eq('gebietsleiter_id', req.user?.role === 'admin' ? ownershipSubmission.gebietsleiter_id : getAuthenticatedGlId(req.user));
        if (!fallbackUpdateError) {
          totalUpdated++;
        }
        continue;
      }

      // Check if this is a parent palette/schuette or an individual item
      // If it has a parent_palette_id = null and is palette/schuette type, it's a parent
      // We need to update all children that have parent_palette_id = this submissionId
      const { data: childSubmissions, error: childError } = await freshClient
        .from('wellen_submissions')
        .select('id, gebietsleiter_id')
        .eq('parent_palette_id', submissionId);

      const idsToUpdate = [submissionId];
      if (!childError && childSubmissions && childSubmissions.length > 0) {
        idsToUpdate.push(...childSubmissions
          .filter((child: any) => req.user?.role === 'admin' || child.gebietsleiter_id === getAuthenticatedGlId(req.user))
          .map((child: any) => child.id));
      }

      // Update all related submissions with the delivery photo URL
      const { error: updateError } = await freshClient
        .from('wellen_submissions')
        .update({ delivery_photo_url: filePath })
        .in('id', idsToUpdate);

      if (updateError) {
        console.error('Error updating delivery-photo submissions');
      } else {
        totalUpdated += idsToUpdate.length;
        console.log(`Delivery photo linked to ${idsToUpdate.length} submissions`);
      }
    }

    console.log(`✅ Completed uploading photos. Total updated: ${totalUpdated}`);
    res.json({ 
      success: true, 
      uploadedCount: totalUpdated 
    });
  } catch (error: any) {
    console.error('Error uploading delivery photos per item');
    sendInternalError(res);
  }
});

export default router;

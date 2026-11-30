import type { SupabaseClient } from '@supabase/supabase-js';
import { isHomeofficeOnlyDay } from './homeofficeDay';

export const vehicleModes = ['undecided', 'with_car', 'without_car'] as const;
export type VehicleUsage = typeof vehicleModes[number];
export const isVehicleUsage = (value: unknown): value is VehicleUsage => vehicleModes.includes(value as VehicleUsage);

// Only the persisted decision can waive KM. Unknown historical days retain the
// existing, activity-verified Homeoffice exception; they are never reclassified.
export async function dayRequiresKm(client: SupabaseClient, glId: string, date: string, day: { vehicle_usage?: string } | null): Promise<boolean> {
  if (day?.vehicle_usage === 'without_car') return false;
  if (day?.vehicle_usage === 'with_car') return true;
  return !await isHomeofficeOnlyDay(client, glId, date);
}

export function validDayDate(date: unknown): date is string {
  return typeof date === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(date)
    && Number.isFinite(Date.parse(date + 'T00:00:00Z'))
    && new Date(date + 'T00:00:00Z').toISOString().slice(0, 10) === date;
}

export function dayTimeMinutes(time: unknown): number | null {
  if (typeof time !== 'string' || !/^(?:[01]\d|2[0-3]):[0-5]\d(?::[0-5]\d)?$/.test(time)) return null;
  const [h, m] = time.split(':').map(Number);
  return h * 60 + m;
}

// Numeric mobile keyboards cannot enter a colon. Normalize compact HHMM before
// validating or persisting a repair, including requests from older app bundles.
export function normalizeDayRepairTime(value: unknown): string | null {
  if (typeof value !== 'string') return null;
  const input = value.trim();
  const time = /^\d{4}$/.test(input) ? `${input.slice(0, 2)}:${input.slice(2)}` : input;
  return dayTimeMinutes(time) === null ? null : time;
}

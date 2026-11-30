-- Preserve the original time, numeric and legacy-date guards; allow an explicit no-car day.
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '30s';
ALTER TABLE public.fb_day_tracking
  DROP CONSTRAINT fb_day_tracking_active_missing_start_km_marked,
  DROP CONSTRAINT fb_day_tracking_completed_requires_km,
  ADD CONSTRAINT fb_day_tracking_active_missing_start_km_marked CHECK (
    created_at < '2026-07-07 00:00:00+00'::timestamptz OR status::text <> 'active' OR
    vehicle_usage = 'without_car' OR km_stand_start IS NOT NULL OR km_stand_start_deferred = true
  ) NOT VALID,
  ADD CONSTRAINT fb_day_tracking_completed_requires_km CHECK (
    created_at < '2026-07-07 00:00:00+00'::timestamptz OR status::text NOT IN ('completed','force_closed') OR
    (day_start_time IS NOT NULL AND day_end_time IS NOT NULL AND
      (vehicle_usage = 'without_car' OR (km_stand_start IS NOT NULL AND km_stand_end IS NOT NULL)))
  ) NOT VALID;
-- NOT VALID retains the existing legacy-row policy, while enforcing every new write.

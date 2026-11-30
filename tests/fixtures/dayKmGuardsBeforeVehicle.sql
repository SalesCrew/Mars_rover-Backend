-- Production constraint definitions, not production records. Kept to catch schema drift.
ALTER TABLE public.fb_day_tracking
  ADD CONSTRAINT fb_day_tracking_active_missing_start_km_marked CHECK (
    created_at < '2026-07-07 00:00:00+00'::timestamptz OR status::text <> 'active' OR km_stand_start IS NOT NULL OR km_stand_start_deferred=true
  ) NOT VALID,
  ADD CONSTRAINT fb_day_tracking_completed_requires_km CHECK (
    created_at < '2026-07-07 00:00:00+00'::timestamptz OR status::text NOT IN ('completed','force_closed') OR
    (day_start_time IS NOT NULL AND day_end_time IS NOT NULL AND km_stand_start IS NOT NULL AND km_stand_end IS NOT NULL)
  ) NOT VALID,
  ADD CONSTRAINT fb_day_tracking_km_values_valid CHECK (
    created_at < '2026-07-07 00:00:00+00'::timestamptz OR
    ((km_stand_start IS NULL OR km_stand_start>=0) AND (km_stand_end IS NULL OR km_stand_end>=0) AND
     (km_stand_start IS NULL OR km_stand_end IS NULL OR km_stand_end>=km_stand_start))
  ) NOT VALID,
  ADD CONSTRAINT fb_day_tracking_status_check CHECK (status::text IN ('active','completed','force_closed'));

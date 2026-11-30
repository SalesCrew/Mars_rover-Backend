-- Additive only: historical days remain undecided, without changing readings or timestamps.
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '30s';
ALTER TABLE public.fb_day_tracking
  ADD COLUMN vehicle_usage text NOT NULL DEFAULT 'undecided'
    CONSTRAINT fb_day_tracking_vehicle_usage_check CHECK (vehicle_usage IN ('undecided','with_car','without_car')),
  ADD COLUMN vehicle_usage_version integer NOT NULL DEFAULT 0,
  ADD COLUMN vehicle_start_time time,
  ADD COLUMN vehicle_usage_confirmed_at timestamptz,
  ADD COLUMN vehicle_usage_confirmed_by uuid REFERENCES public.users(id) ON DELETE SET NULL;
COMMENT ON COLUMN public.fb_day_tracking.vehicle_usage IS 'Explicit day-level car use. Undecided preserves legacy KM checks; no historical classification.';
-- Existing RLS and table grants remain in force. No client-side direct writes are granted.
NOTIFY pgrst, 'reload schema';

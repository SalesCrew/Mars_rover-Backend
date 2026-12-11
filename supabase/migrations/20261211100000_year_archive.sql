-- Jahresabschluss (year archive). Additive schema only.
--
-- Archiving never changes or deletes business rows. It records a closed period
-- (1 January of a year up to a chosen day of that year). Admin list views and
-- default exports leave rows of an active period out and load them only on
-- request. "Rückgängig" sets restored_at; the row itself stays as audit trail.
--
-- Membership, used identically by the counts below and by the backend filters:
--   wellen and everything hanging on a wave  -> wellen.end_date in the period
--   vorverkauf_entries, nara_incentive_submissions,
--   fb_zeiterfassung_submissions             -> created_at as Vienna date
--   fb_responses                             -> completed_at (else started_at) as Vienna date
--   fb_zusatz_zeiterfassung                  -> entry_date
--   fb_day_tracking                          -> tracking_date
-- Master data (products, markets, users, GL, Fragebogen definitions) is never part of an archive.

CREATE TABLE public.data_archives (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
 label text NOT NULL,
 period_start date NOT NULL,
 period_end date NOT NULL,
 summary jsonb NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now(),
 created_by uuid NOT NULL REFERENCES public.users(id),
 restored_at timestamptz,
 restored_by uuid REFERENCES public.users(id),
 CONSTRAINT data_archives_year_start CHECK (period_start = make_date(EXTRACT(YEAR FROM period_start)::int, 1, 1)),
 CONSTRAINT data_archives_same_year CHECK (period_end >= period_start AND EXTRACT(YEAR FROM period_end) = EXTRACT(YEAR FROM period_start)),
 CONSTRAINT data_archives_label_is_year CHECK (label = EXTRACT(YEAR FROM period_start)::int::text),
 CONSTRAINT data_archives_restore_pair CHECK ((restored_at IS NULL) = (restored_by IS NULL))
);
-- All periods of one year start on 1 January, so one active archive per year
-- also means active periods can never overlap.
CREATE UNIQUE INDEX data_archives_one_active_per_year ON public.data_archives(label) WHERE restored_at IS NULL;
ALTER TABLE public.data_archives ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON public.data_archives FROM PUBLIC, anon, authenticated;
GRANT SELECT, INSERT, UPDATE ON public.data_archives TO service_role;

-- The audit row is append-only: no delete, no edit of the period, and a
-- restored archive stays restored (archive the year again to re-close it).
CREATE FUNCTION public.data_archives_guard() RETURNS trigger LANGUAGE plpgsql SET search_path='' AS $$
BEGIN
 IF TG_OP = 'DELETE' THEN
  RAISE EXCEPTION 'Archiv-Einträge werden nicht gelöscht.' USING ERRCODE='42501';
 END IF;
 IF NEW.id <> OLD.id OR NEW.label <> OLD.label OR NEW.period_start <> OLD.period_start OR NEW.period_end <> OLD.period_end
  OR NEW.summary IS DISTINCT FROM OLD.summary OR NEW.created_at <> OLD.created_at OR NEW.created_by <> OLD.created_by THEN
  RAISE EXCEPTION 'Ein Archiv-Eintrag kann nicht verändert werden.' USING ERRCODE='42501';
 END IF;
 IF OLD.restored_at IS NOT NULL THEN
  RAISE EXCEPTION 'Dieses Archiv wurde bereits rückgängig gemacht.' USING ERRCODE='42501';
 END IF;
 RETURN NEW;
END; $$;
CREATE TRIGGER data_archives_guard BEFORE UPDATE OR DELETE ON public.data_archives
 FOR EACH ROW EXECUTE FUNCTION public.data_archives_guard();
REVOKE ALL ON FUNCTION public.data_archives_guard() FROM PUBLIC, anon, authenticated;

CREATE FUNCTION public.data_archive_counts(p_start date, p_end date)
RETURNS jsonb LANGUAGE sql STABLE SECURITY INVOKER SET search_path='' AS $$
 SELECT jsonb_build_object(
  'wellen', (SELECT count(*) FROM public.wellen w WHERE w.end_date BETWEEN p_start AND p_end AND NOT w.is_deleted),
  'wellen_submissions', (SELECT count(*) FROM public.wellen_submissions s JOIN public.wellen w ON w.id = s.welle_id
    WHERE w.end_date BETWEEN p_start AND p_end),
  'wellen_photos', (SELECT count(*) FROM public.wellen_photos p JOIN public.wellen w ON w.id = p.welle_id
    WHERE w.end_date BETWEEN p_start AND p_end),
  'vorverkauf_entries', (SELECT count(*) FROM public.vorverkauf_entries e
    WHERE (e.created_at AT TIME ZONE 'Europe/Vienna')::date BETWEEN p_start AND p_end),
  'nara_incentive_submissions', (SELECT count(*) FROM public.nara_incentive_submissions n
    WHERE (n.created_at AT TIME ZONE 'Europe/Vienna')::date BETWEEN p_start AND p_end),
  'fb_responses', (SELECT count(*) FROM public.fb_responses r
    WHERE (COALESCE(r.completed_at, r.started_at) AT TIME ZONE 'Europe/Vienna')::date BETWEEN p_start AND p_end),
  'fb_zeiterfassung_submissions', (SELECT count(*) FROM public.fb_zeiterfassung_submissions z
    WHERE (z.created_at AT TIME ZONE 'Europe/Vienna')::date BETWEEN p_start AND p_end),
  'fb_zusatz_zeiterfassung', (SELECT count(*) FROM public.fb_zusatz_zeiterfassung z WHERE z.entry_date BETWEEN p_start AND p_end),
  'fb_day_tracking', (SELECT count(*) FROM public.fb_day_tracking d WHERE d.tracking_date BETWEEN p_start AND p_end)
 );
$$;
REVOKE ALL ON FUNCTION public.data_archive_counts(date, date) FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.data_archive_counts(date, date) TO service_role;

-- Shared validation. Returns the period start for p_year.
CREATE FUNCTION public.data_archive_period(p_year int, p_period_end date)
RETURNS date LANGUAGE plpgsql STABLE SECURITY INVOKER SET search_path='' AS $$
DECLARE today date := (now() AT TIME ZONE 'Europe/Vienna')::date;
BEGIN
 IF p_year IS NULL OR p_period_end IS NULL THEN
  RAISE EXCEPTION 'Jahr und Enddatum sind erforderlich.' USING ERRCODE='22023';
 END IF;
 IF p_year < 2020 OR p_year > EXTRACT(YEAR FROM today)::int THEN
  RAISE EXCEPTION 'Dieses Jahr kann nicht abgeschlossen werden.' USING ERRCODE='22023';
 END IF;
 IF EXTRACT(YEAR FROM p_period_end)::int <> p_year THEN
  RAISE EXCEPTION 'Das Enddatum muss im Jahr % liegen.', p_year USING ERRCODE='22023';
 END IF;
 IF p_period_end >= today THEN
  RAISE EXCEPTION 'Das Enddatum muss vor dem heutigen Tag liegen.' USING ERRCODE='22023';
 END IF;
 RETURN make_date(p_year, 1, 1);
END; $$;
REVOKE ALL ON FUNCTION public.data_archive_period(int, date) FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.data_archive_period(int, date) TO service_role;

CREATE FUNCTION public.preview_data_archive(p_year int, p_period_end date)
RETURNS jsonb LANGUAGE plpgsql STABLE SECURITY INVOKER SET search_path='' AS $$
DECLARE start_date date := public.data_archive_period(p_year, p_period_end);
 existing public.data_archives%ROWTYPE;
BEGIN
 SELECT * INTO existing FROM public.data_archives WHERE label = p_year::text AND restored_at IS NULL;
 RETURN jsonb_build_object('label', p_year::text, 'period_start', start_date, 'period_end', p_period_end,
  'counts', public.data_archive_counts(start_date, p_period_end),
  'existing_archive_id', existing.id, 'existing_period_end', existing.period_end);
END; $$;
REVOKE ALL ON FUNCTION public.preview_data_archive(int, date) FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.preview_data_archive(int, date) TO service_role;

CREATE FUNCTION public.create_data_archive(p_actor uuid, p_year int, p_period_end date, p_confirmation text, p_expected jsonb)
RETURNS jsonb LANGUAGE plpgsql SECURITY INVOKER SET search_path='' AS $$
DECLARE start_date date; counts jsonb; total bigint; created public.data_archives%ROWTYPE;
BEGIN
 IF NOT EXISTS (SELECT 1 FROM public.users u WHERE u.id = p_actor AND u.role = 'admin') THEN
  RAISE EXCEPTION 'Nur Admins können ein Jahr abschließen.' USING ERRCODE='42501';
 END IF;
 PERFORM pg_advisory_xact_lock(hashtext('public.data_archives'));
 start_date := public.data_archive_period(p_year, p_period_end);
 IF p_confirmation IS DISTINCT FROM p_year::text THEN
  RAISE EXCEPTION 'Zur Bestätigung bitte genau % eingeben.', p_year USING ERRCODE='22023';
 END IF;
 IF EXISTS (SELECT 1 FROM public.data_archives WHERE label = p_year::text AND restored_at IS NULL) THEN
  RAISE EXCEPTION 'Für % gibt es bereits ein aktives Archiv. Erst rückgängig machen, dann neu abschließen.', p_year USING ERRCODE='23505';
 END IF;
 counts := public.data_archive_counts(start_date, p_period_end);
 IF p_expected IS NULL OR counts IS DISTINCT FROM p_expected THEN
  RAISE EXCEPTION 'Die Vorschau ist nicht mehr aktuell. Bitte die Vorschau neu laden und erneut bestätigen.' USING ERRCODE='40001';
 END IF;
 SELECT sum(value::bigint) INTO total FROM jsonb_each_text(counts);
 IF COALESCE(total, 0) = 0 THEN
  RAISE EXCEPTION 'Im gewählten Zeitraum gibt es keine Daten zum Archivieren.' USING ERRCODE='22023';
 END IF;
 INSERT INTO public.data_archives(label, period_start, period_end, summary, created_by)
 VALUES (p_year::text, start_date, p_period_end, counts, p_actor) RETURNING * INTO created;
 RETURN to_jsonb(created);
END; $$;
REVOKE ALL ON FUNCTION public.create_data_archive(uuid, int, date, text, jsonb) FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.create_data_archive(uuid, int, date, text, jsonb) TO service_role;

CREATE FUNCTION public.restore_data_archive(p_actor uuid, p_archive_id uuid, p_confirmation text)
RETURNS jsonb LANGUAGE plpgsql SECURITY INVOKER SET search_path='' AS $$
DECLARE a public.data_archives%ROWTYPE;
BEGIN
 IF NOT EXISTS (SELECT 1 FROM public.users u WHERE u.id = p_actor AND u.role = 'admin') THEN
  RAISE EXCEPTION 'Nur Admins können ein Archiv rückgängig machen.' USING ERRCODE='42501';
 END IF;
 PERFORM pg_advisory_xact_lock(hashtext('public.data_archives'));
 SELECT * INTO a FROM public.data_archives WHERE id = p_archive_id FOR UPDATE;
 IF a.id IS NULL OR a.restored_at IS NOT NULL THEN
  RAISE EXCEPTION 'Kein aktives Archiv gefunden.' USING ERRCODE='22023';
 END IF;
 IF p_confirmation IS DISTINCT FROM a.label THEN
  RAISE EXCEPTION 'Zur Bestätigung bitte genau % eingeben.', a.label USING ERRCODE='22023';
 END IF;
 UPDATE public.data_archives SET restored_at = now(), restored_by = p_actor WHERE id = a.id RETURNING * INTO a;
 RETURN to_jsonb(a);
END; $$;
REVOKE ALL ON FUNCTION public.restore_data_archive(uuid, uuid, text) FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION public.restore_data_archive(uuid, uuid, text) TO service_role;

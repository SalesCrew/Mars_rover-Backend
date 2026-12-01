-- Visit-bound questionnaire drafts. Additive schema; no historical backfill.
CREATE TABLE public.fb_response_visit_context (
 response_id uuid PRIMARY KEY REFERENCES public.fb_responses(id) ON DELETE CASCADE,
 visit_id uuid NOT NULL REFERENCES public.fb_zeiterfassung_submissions(id) ON DELETE RESTRICT,
 fragebogen_id uuid NOT NULL REFERENCES public.fb_fragebogen(id) ON DELETE RESTRICT,
 gebietsleiter_id uuid NOT NULL, market_id text NOT NULL,
 opened_at timestamptz NOT NULL DEFAULT now(), snapshot jsonb NOT NULL,
 UNIQUE(visit_id,fragebogen_id)
);
ALTER TABLE public.fb_response_visit_context ENABLE ROW LEVEL SECURITY;
REVOKE ALL ON public.fb_response_visit_context FROM PUBLIC,anon,authenticated;
GRANT SELECT,INSERT ON public.fb_response_visit_context TO service_role;
CREATE INDEX fb_response_visit_context_gl_idx ON public.fb_response_visit_context(gebietsleiter_id,response_id);
CREATE INDEX fb_response_visit_context_fragebogen_idx ON public.fb_response_visit_context(fragebogen_id);

CREATE FUNCTION public.defer_visit_questionnaire(p_visit_id uuid,p_fragebogen_id uuid,p_gl_id uuid)
RETURNS uuid LANGUAGE plpgsql SECURITY INVOKER SET search_path='' AS $$
DECLARE v public.fb_zeiterfassung_submissions%ROWTYPE; f public.fb_fragebogen%ROWTYPE;
 r public.fb_responses%ROWTYPE; existing_id uuid; graph jsonb; today date:=(now() AT TIME ZONE 'Europe/Vienna')::date;
BEGIN
 SELECT * INTO v FROM public.fb_zeiterfassung_submissions WHERE id=p_visit_id FOR UPDATE;
 IF v.id IS NULL OR v.gebietsleiter_id<>p_gl_id THEN RAISE EXCEPTION 'Kein eigener Marktbesuch gefunden.' USING ERRCODE='42501'; END IF;
 PERFORM pg_advisory_xact_lock(hashtextextended(p_gl_id::text||':'||v.market_id::text||':'||p_fragebogen_id::text,0));
 SELECT response_id INTO existing_id FROM public.fb_response_visit_context WHERE visit_id=v.id AND fragebogen_id=p_fragebogen_id AND gebietsleiter_id=p_gl_id;
 IF existing_id IS NOT NULL THEN RETURN existing_id; END IF;
 -- Stopping the visit timer while answering must not prevent deferral from
 -- that same day's recorded visit. Historical visits cannot open new drafts.
 IF v.besuchszeit_von IS NULL OR (v.created_at AT TIME ZONE 'Europe/Vienna')::date<>today THEN
  RAISE EXCEPTION 'Später beantworten ist nur aus einem heutigen aufgezeichneten Marktbesuch möglich.' USING ERRCODE='22023'; END IF;
 SELECT * INTO f FROM public.fb_fragebogen WHERE id=p_fragebogen_id;
 IF f.id IS NULL OR f.is_deleted OR f.archived OR f.status<>'active' OR f.start_date>today OR f.end_date<today OR NOT EXISTS(
 SELECT 1 FROM public.fb_fragebogen_markets WHERE fragebogen_id=f.id AND market_id=v.market_id) THEN
  RAISE EXCEPTION 'Dieser Fragebogen ist für den Marktbesuch nicht freigegeben.' USING ERRCODE='22023'; END IF;
 SELECT * INTO r FROM public.fb_responses WHERE fragebogen_id=f.id AND gebietsleiter_id=p_gl_id AND market_id=v.market_id
 ORDER BY started_at DESC LIMIT 1 FOR UPDATE;
 IF r.id IS NOT NULL AND (r.status<>'in_progress' OR (r.zeiterfassung_submission_id IS NOT NULL AND r.zeiterfassung_submission_id<>v.id)
 OR (r.started_at AT TIME ZONE 'Europe/Vienna')::date<>today
 OR (r.zeiterfassung_submission_id IS NULL AND r.started_at<(((v.created_at AT TIME ZONE 'Europe/Vienna')::date+v.besuchszeit_von) AT TIME ZONE 'Europe/Vienna'))) THEN
  RAISE EXCEPTION 'Ein anderer oder bereits abgeschlossener Fragebogenlauf bleibt unverändert.' USING ERRCODE='22023'; END IF;
 SELECT jsonb_build_object('id',f.id,'name',f.name,'description',f.description,'start_date',f.start_date,'end_date',f.end_date,
 'market',(SELECT jsonb_build_object('id',m.id,'name',m.name,'chain',m.chain,'address',m.address,'city',m.city) FROM public.markets m WHERE m.id=v.market_id),
 'modules',COALESCE((SELECT jsonb_agg(jsonb_build_object('id',m.id,'name',m.name,'description',m.description,'order_index',fm.order_index,
 'questions',COALESCE((SELECT jsonb_agg(jsonb_build_object('id',mq.question_id,'module_id',m.id,'order_index',mq.order_index,'required',mq.required,'local_id',mq.local_id,'question',to_jsonb(q)) ORDER BY mq.order_index,mq.question_id)
 FROM public.fb_module_questions mq JOIN public.fb_questions q ON q.id=mq.question_id WHERE mq.module_id=m.id),'[]'::jsonb),
 'rules',COALESCE((SELECT jsonb_agg(to_jsonb(rule) ORDER BY rule.id) FROM public.fb_module_rules rule WHERE rule.module_id=m.id),'[]'::jsonb)) ORDER BY fm.order_index,m.id)
 FROM public.fb_fragebogen_modules fm JOIN public.fb_modules m ON m.id=fm.module_id WHERE fm.fragebogen_id=f.id),'[]'::jsonb)) INTO graph;
 IF NOT EXISTS(SELECT 1 FROM jsonb_array_elements(graph->'modules') m WHERE jsonb_array_length(m->'questions')>0) THEN
 RAISE EXCEPTION 'Der Fragebogen enthält keine verfügbaren Fragen.' USING ERRCODE='22023'; END IF;
 IF r.id IS NULL THEN
 INSERT INTO public.fb_responses(id,fragebogen_id,gebietsleiter_id,market_id,zeiterfassung_submission_id,status,started_at)
 VALUES(gen_random_uuid(),f.id,p_gl_id,v.market_id,v.id,'in_progress',now()) RETURNING * INTO r;
 ELSE UPDATE public.fb_responses SET zeiterfassung_submission_id=v.id WHERE id=r.id; END IF;
 INSERT INTO public.fb_response_visit_context(response_id,visit_id,fragebogen_id,gebietsleiter_id,market_id,snapshot)
 VALUES(r.id,v.id,f.id,p_gl_id,v.market_id,graph);
 RETURN r.id;
END; $$;
REVOKE ALL ON FUNCTION public.defer_visit_questionnaire(uuid,uuid,uuid) FROM PUBLIC,anon,authenticated;
GRANT EXECUTE ON FUNCTION public.defer_visit_questionnaire(uuid,uuid,uuid) TO service_role;

CREATE FUNCTION public.save_deferred_questionnaire(p_response_id uuid,p_gl_id uuid,p_answers jsonb,p_expected jsonb,p_complete boolean)
RETURNS jsonb LANGUAGE plpgsql SECURITY INVOKER SET search_path='' AS $$
DECLARE r public.fb_responses%ROWTYPE; ctx public.fb_response_visit_context%ROWTYPE; a jsonb; actual jsonb; target_id uuid;
BEGIN
 SELECT * INTO r FROM public.fb_responses WHERE id=p_response_id FOR UPDATE;
 SELECT * INTO ctx FROM public.fb_response_visit_context WHERE response_id=r.id AND gebietsleiter_id=p_gl_id;
 IF ctx.response_id IS NULL OR r.gebietsleiter_id<>p_gl_id OR r.market_id<>ctx.market_id OR r.zeiterfassung_submission_id<>ctx.visit_id OR NOT EXISTS(
 SELECT 1 FROM public.fb_zeiterfassung_submissions v WHERE v.id=ctx.visit_id AND v.gebietsleiter_id=p_gl_id AND v.market_id=ctx.market_id) THEN
 RAISE EXCEPTION 'Dieser Nachtrag gehört nicht zu deinem Marktbesuch.' USING ERRCODE='42501'; END IF;
 PERFORM id FROM public.fb_response_answers WHERE response_id=r.id ORDER BY id FOR UPDATE;
 SELECT COALESCE(jsonb_agg(jsonb_build_object('id',id,'question_id',question_id,'module_id',module_id,'answer_text',answer_text,'answer_numeric',answer_numeric,'answer_boolean',answer_boolean,'answer_json',answer_json,'answer_file_url',answer_file_url) ORDER BY id),'[]'::jsonb)
 INTO actual FROM public.fb_response_answers WHERE response_id=r.id;
 IF actual IS DISTINCT FROM p_expected THEN RAISE EXCEPTION 'Die Antworten wurden inzwischen geändert. Bitte neu laden.' USING ERRCODE='40001'; END IF;
 FOR a IN SELECT value FROM jsonb_array_elements(p_answers) LOOP
 IF NOT EXISTS(SELECT 1 FROM jsonb_array_elements(ctx.snapshot->'modules') m CROSS JOIN LATERAL jsonb_array_elements(m->'questions') q
 WHERE m->>'id'=a->>'module_id' AND q->>'id'=a->>'question_id') THEN RAISE EXCEPTION 'Frage gehört nicht zu diesem Nachtrag.' USING ERRCODE='22023'; END IF;
 IF COALESCE((a->>'clear')::boolean,false) THEN
 DELETE FROM public.fb_response_answers WHERE response_id=r.id AND question_id=(a->>'question_id')::uuid AND module_id=(a->>'module_id')::uuid;
 ELSE
 SELECT id INTO target_id FROM public.fb_response_answers WHERE response_id=r.id AND question_id=(a->>'question_id')::uuid AND module_id=(a->>'module_id')::uuid;
 IF target_id IS NULL THEN
 INSERT INTO public.fb_response_answers(id,response_id,question_id,module_id,question_type,answer_kind,answer_text,answer_numeric,answer_boolean,answer_json,answer_file_url,answered_at,created_at,updated_at)
 VALUES(gen_random_uuid(),r.id,(a->>'question_id')::uuid,(a->>'module_id')::uuid,a->>'question_type',a->>'answer_kind',a->>'answer_text',(a->>'answer_numeric')::numeric,(a->>'answer_boolean')::boolean,a->'answer_json',a->>'answer_file_url',now(),now(),now());
 ELSE
 UPDATE public.fb_response_answers SET question_type=a->>'question_type',answer_kind=a->>'answer_kind',answer_text=a->>'answer_text',answer_numeric=(a->>'answer_numeric')::numeric,answer_boolean=(a->>'answer_boolean')::boolean,answer_json=a->'answer_json',answer_file_url=a->>'answer_file_url',answered_at=now(),updated_at=now() WHERE id=target_id;
 END IF;
 END IF;
 END LOOP;
 IF p_complete AND r.status='in_progress' THEN UPDATE public.fb_responses SET status='completed',completed_at=now() WHERE id=r.id RETURNING * INTO r; END IF;
 SELECT COALESCE(jsonb_agg(jsonb_build_object('id',id,'question_id',question_id,'module_id',module_id,'answer_text',answer_text,'answer_numeric',answer_numeric,'answer_boolean',answer_boolean,'answer_json',answer_json,'answer_file_url',answer_file_url) ORDER BY id),'[]'::jsonb)
 INTO actual FROM public.fb_response_answers WHERE response_id=r.id;
 RETURN to_jsonb(r)||jsonb_build_object('answers',actual);
END; $$;
REVOKE ALL ON FUNCTION public.save_deferred_questionnaire(uuid,uuid,jsonb,jsonb,boolean) FROM PUBLIC,anon,authenticated;
GRANT EXECUTE ON FUNCTION public.save_deferred_questionnaire(uuid,uuid,jsonb,jsonb,boolean) TO service_role;

-- Explicit all-or-nothing deletion from the exit choice. Only service-side
-- authenticated GL ownership is accepted; completed responses stay protected.
CREATE FUNCTION public.abort_questionnaire_visit(p_visit_id uuid,p_gl_id uuid,p_market_id text,p_response_ids jsonb)
RETURNS jsonb LANGUAGE plpgsql SECURITY INVOKER SET search_path='' AS $$
DECLARE v public.fb_zeiterfassung_submissions%ROWTYPE; r public.fb_responses%ROWTYPE;
 ids uuid[]:=(SELECT COALESCE(array_agg(value::uuid),ARRAY[]::uuid[]) FROM jsonb_array_elements_text(p_response_ids)); rid uuid; deleted_responses int; deleted_visits int:=0;
BEGIN
 IF p_visit_id IS NOT NULL THEN
  SELECT * INTO v FROM public.fb_zeiterfassung_submissions WHERE id=p_visit_id FOR UPDATE;
  IF v.id IS NOT NULL AND (v.gebietsleiter_id<>p_gl_id OR v.market_id<>p_market_id) THEN
   RAISE EXCEPTION 'Dieser Einsatz gehört nicht zu dir.' USING ERRCODE='42501'; END IF;
  SELECT COALESCE(array_agg(id),ARRAY[]::uuid[])||ids INTO ids FROM public.fb_responses WHERE zeiterfassung_submission_id=p_visit_id;
  -- Older time rows also reference a response in the opposite direction.
  -- Validate that response too before either side of the relationship is removed.
  IF v.response_id IS NOT NULL THEN ids:=array_append(ids,v.response_id); END IF;
 END IF;
 FOR rid IN SELECT DISTINCT unnest(ids) ORDER BY 1 LOOP
  SELECT * INTO r FROM public.fb_responses WHERE id=rid FOR UPDATE;
  IF r.id IS NULL THEN CONTINUE; END IF;
  IF r.gebietsleiter_id<>p_gl_id OR r.market_id<>p_market_id
   OR (r.zeiterfassung_submission_id IS NOT NULL AND r.zeiterfassung_submission_id IS DISTINCT FROM p_visit_id)
   OR EXISTS(SELECT 1 FROM public.fb_response_visit_context c WHERE c.response_id=r.id AND c.visit_id IS DISTINCT FROM p_visit_id) THEN
   RAISE EXCEPTION 'Antworten eines anderen Einsatzes bleiben unverändert.' USING ERRCODE='42501'; END IF;
  IF r.status<>'in_progress' THEN RAISE EXCEPTION 'Bereits abgeschlossene Fragebögen können hier nicht gelöscht werden.' USING ERRCODE='22023'; END IF;
 END LOOP;
 -- Prevent the legacy response->time cascade from deleting the source time row
 -- before its other linked drafts have been removed. All validation above and
 -- every delete below remain in this same transaction.
 IF v.id IS NOT NULL THEN UPDATE public.fb_zeiterfassung_submissions SET response_id=NULL WHERE id=v.id; END IF;
 DELETE FROM public.fb_responses WHERE id=ANY(ids);
 GET DIAGNOSTICS deleted_responses=ROW_COUNT;
 IF v.id IS NOT NULL THEN
  DELETE FROM public.fb_zeiterfassung_submissions WHERE id=v.id;
  GET DIAGNOSTICS deleted_visits=ROW_COUNT;
 END IF;
 RETURN jsonb_build_object('deleted',true,'responses',deleted_responses,'visits',deleted_visits);
END; $$;
REVOKE ALL ON FUNCTION public.abort_questionnaire_visit(uuid,uuid,text,jsonb) FROM PUBLIC,anon,authenticated;
GRANT EXECUTE ON FUNCTION public.abort_questionnaire_visit(uuid,uuid,text,jsonb) TO service_role;

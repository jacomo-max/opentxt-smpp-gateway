-- 52a registration-aware number block. Apply in the restart window, BEFORE the new
-- connection service starts. Inert until a login is listed in BLOCK_CACHE_SYSTEMS.
-- 1) Block fetch: best 2 ready senders per registration, at most 30 ids.
CREATE OR REPLACE FUNCTION public.api_pick_number_block(_api_key_id uuid, _n integer DEFAULT 2)
 RETURNS jsonb LANGUAGE plpgsql SECURITY DEFINER SET search_path TO 'public' SET statement_timeout TO '2s'
AS $function$
DECLARE _pool uuid; _today date := (now() AT TIME ZONE 'America/New_York')::date; _cap int; _out jsonb;
BEGIN
  SELECT k.dedicated_number_pool_id, coalesce(k.number_minute_soft_cap,(SELECT ps.number_minute_soft_cap FROM public.platform_settings ps LIMIT 1),40)
    INTO _pool, _cap FROM public.api_keys k WHERE k.id = _api_key_id AND coalesce(k.accept_lazy_pick_v33,false);
  IF _pool IS NULL THEN RETURN jsonb_build_object('pool_id', NULL, 'numbers', '[]'::jsonb); END IF;
  SELECT coalesce(jsonb_agg(jsonb_build_object('id', x.id, 'phone', x.phone_number, 'room', x.room) ORDER BY x.rk), '[]'::jsonb) INTO _out FROM (
    SELECT sn.id, sn.phone_number, row_number() OVER (PARTITION BY sn.brand_id ORDER BY
        CASE WHEN sr.deprioritized_until > now() THEN 1 ELSE 0 END,
        CASE WHEN d.minute_at = date_trunc('minute', now()) THEN coalesce(d.minute_sends,0) ELSE 0 END,
        ((coalesce(d.sends,0) + (coalesce(sn.lifetime_send_count,0)/100000)*500)/500), random()) AS rk,
      greatest(0, coalesce(sn.minute_soft_cap,_cap) - CASE WHEN d.minute_at = date_trunc('minute', now()) THEN coalesce(d.minute_sends,0) ELSE 0 END) AS room
    FROM public.api_number_pool_members m
    JOIN public.sending_numbers sn ON sn.id = m.sending_number_id
    LEFT JOIN public.supplier_brands sb ON sb.id = sn.brand_id
    LEFT JOIN public.number_daily_sends d ON d.phone_number = sn.phone_number AND d.day_et = _today
    LEFT JOIN public.api_sender_report_preferences sr ON sr.api_key_id = _api_key_id AND sr.phone_number = sn.phone_number
    WHERE m.pool_id = _pool AND sn.status = 'active' AND sn.supplier_account_id IS NOT NULL
      AND sn.quarantined_at IS NULL AND sb.blocked_at IS NULL
      AND NOT EXISTS (SELECT 1 FROM public.number_retest_control rc WHERE rc.sending_number_id = sn.id AND rc.status IN ('waiting','testing'))
      AND public.number_send_allowed_fast_with_row(sn, _today, false, true, coalesce(d.sends,0))
  ) x WHERE x.rk <= least(greatest(coalesce(_n,2),1),3) AND x.room > 0;
  SELECT jsonb_agg(v) INTO _out FROM (SELECT v FROM jsonb_array_elements(_out) v LIMIT 30) z;
  RETURN jsonb_build_object('pool_id', _pool, 'numbers', coalesce(_out,'[]'::jsonb), 'at', now());
END $function$;
-- 2) Accept: the hint loop takes the best number of the block on the registration
--    already chosen (same filters, same ordering, same per-number check as today).
DO $mig$
DECLARE f regprocedure; src text;
  d text := E'  _prepick uuid := CASE WHEN coalesce(current_setting(''otxt.prepick_number_id'', true),'''') ~ ''^[0-9a-f-]{36}$'' THEN current_setting(''otxt.prepick_number_id'', true)::uuid END;\n';
BEGIN
  FOREACH f IN ARRAY ARRAY[
    (SELECT p.oid::regprocedure FROM pg_proc p WHERE p.proname='api_accept_message' AND p.pronargs=18 AND p.pronamespace='public'::regnamespace),
    (SELECT p.oid::regprocedure FROM pg_proc p WHERE p.proname='api_accept_message_exact' AND p.pronargs=18 AND p.pronamespace='public'::regnamespace)] LOOP
    src := pg_get_functiondef(f);
    IF position('_prepick_ids' in src) > 0 THEN CONTINUE; END IF;
    IF position(d in src) = 0 OR (length(src) - length(replace(src, 'AND sn.id = _prepick', ''))) / length('AND sn.id = _prepick') <> 1
       OR (length(src) - length(replace(src, 'IF _prepick IS NOT NULL THEN', ''))) / length('IF _prepick IS NOT NULL THEN') <> 1 THEN
      RAISE EXCEPTION 'unexpected shape in %', f; END IF;
    src := replace(src, d, d || E'  _prepick_ids uuid[] := CASE WHEN coalesce(current_setting(''otxt.prepick_number_ids'', true),'''') ~ ''^[0-9a-f-]{36}(,[0-9a-f-]{36}){0,29}$'' THEN string_to_array(current_setting(''otxt.prepick_number_ids'', true), '','')::uuid[] END;\n');
    src := replace(src, 'IF _prepick IS NOT NULL THEN', 'IF _prepick_ids IS NULL AND _prepick IS NOT NULL THEN _prepick_ids := ARRAY[_prepick]; END IF;
      IF _prepick_ids IS NOT NULL THEN');
    src := replace(src, 'AND sn.id = _prepick', 'AND sn.id = ANY(_prepick_ids)');
    EXECUTE src;
  END LOOP;
  src := pg_get_functiondef('public.api_accept_combined(jsonb,jsonb)'::regprocedure);
  IF position('prepick_number_ids' in src) = 0 THEN
    IF position(' whole:=(_args->>''_charge_cents'')::numeric' in src) = 0 THEN RAISE EXCEPTION 'combined shape'; END IF;
    src := replace(src, ' whole:=(_args->>''_charge_cents'')::numeric',
      E' PERFORM set_config(''otxt.prepick_number_ids'', CASE WHEN coalesce(_meta->>''prepick_number_ids'','''') ~ ''^[0-9a-f-]{36}(,[0-9a-f-]{36}){0,29}$'' THEN _meta->>''prepick_number_ids'' ELSE '''' END, true);\n whole:=(_args->>''_charge_cents'')::numeric');
    EXECUTE src;
  END IF;
END $mig$;
-- Rollback: empty BLOCK_CACHE_SYSTEMS (no hint is sent). Re-running 0484 restores the single-id hint.

-- PostgreSQL trigger-based change capture for the BFSI practice schema.
-- Captures UPDATE and DELETE only. INSERTs remain the responsibility of the
-- existing full/incremental ingestion pipelines.
-- Review and run this script in the source database before enabling the ADF pipeline.

BEGIN;

CREATE TABLE IF NOT EXISTS public.etl_change_log (
    change_id       BIGSERIAL PRIMARY KEY,
    source_schema   TEXT NOT NULL,
    source_table    TEXT NOT NULL,
    operation       TEXT NOT NULL CHECK (operation IN ('UPDATE', 'DELETE')),
    primary_key     JSONB NOT NULL,
    old_data        JSONB,
    new_data        JSONB,
    changed_at      TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS ix_etl_change_log_changed_at
    ON public.etl_change_log (changed_at);

CREATE INDEX IF NOT EXISTS ix_etl_change_log_source
    ON public.etl_change_log (source_schema, source_table, change_id);

CREATE TABLE IF NOT EXISTS public.etl_change_control (
    control_name    TEXT PRIMARY KEY,
    last_change_id  BIGINT NOT NULL DEFAULT 0 CHECK (last_change_id >= 0),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

INSERT INTO public.etl_change_control (control_name, last_change_id)
VALUES ('bfsi_row_changes', 0)
ON CONFLICT (control_name) DO NOTHING;

CREATE OR REPLACE FUNCTION public.capture_bfsi_row_change()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $function$
DECLARE
    v_old_data JSONB;
    v_new_data JSONB;
    v_row_data JSONB;
    v_primary_key JSONB := '{}'::JSONB;
    v_key_name TEXT;
    v_operation TEXT := TG_OP;
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF OLD IS NOT DISTINCT FROM NEW THEN
            RETURN NEW;
        END IF;
        v_old_data := to_jsonb(OLD);
        v_new_data := to_jsonb(NEW);
        v_row_data := v_new_data;
    ELSE
        v_old_data := to_jsonb(OLD);
        v_new_data := NULL;
        v_row_data := v_old_data;
    END IF;

    FOREACH v_key_name IN ARRAY TG_ARGV LOOP
        v_primary_key := v_primary_key ||
            jsonb_build_object(v_key_name, v_row_data -> v_key_name);
    END LOOP;

    INSERT INTO public.etl_change_log
        (source_schema, source_table, operation, primary_key,
         old_data, new_data, changed_at)
    VALUES
        (TG_TABLE_SCHEMA, TG_TABLE_NAME, v_operation, v_primary_key,
         v_old_data, v_new_data, clock_timestamp());

    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$function$;

CREATE OR REPLACE FUNCTION public.update_bfsi_change_watermark(p_change_id BIGINT)
RETURNS BIGINT
LANGUAGE plpgsql
AS $function$
DECLARE
    v_last_change_id BIGINT;
BEGIN
    UPDATE public.etl_change_control
       SET last_change_id = GREATEST(last_change_id, p_change_id),
           updated_at = clock_timestamp()
     WHERE control_name = 'bfsi_row_changes'
     RETURNING last_change_id INTO v_last_change_id;

    IF v_last_change_id IS NULL THEN
        RAISE EXCEPTION 'Change control row bfsi_row_changes is missing';
    END IF;

    RETURN v_last_change_id;
END;
$function$;

DO $install$
DECLARE
    r RECORD;
    v_pk_columns TEXT[];
    v_pk_arguments TEXT;
BEGIN
    -- Fail fast rather than silently installing incomplete change tracking.
    SELECT string_agg(format('%I.%I', n.nspname, c.relname), ', ')
      INTO v_pk_arguments
      FROM pg_class c
      JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE n.nspname = 'bfsi_practice'
       AND c.relkind IN ('r', 'p')
       AND NOT EXISTS (
           SELECT 1
             FROM pg_index i
            WHERE i.indrelid = c.oid
              AND i.indisprimary
       );

    IF v_pk_arguments IS NOT NULL THEN
        RAISE EXCEPTION
            'Change capture requires a primary key on every source table. Missing on: %',
            v_pk_arguments;
    END IF;

    FOR r IN
        SELECT c.oid, n.nspname, c.relname
          FROM pg_class c
          JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = 'bfsi_practice'
           AND c.relkind IN ('r', 'p')
         ORDER BY c.relname
    LOOP
        SELECT array_agg(a.attname ORDER BY k.ordinality)
          INTO v_pk_columns
          FROM pg_index i
          CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ordinality)
          JOIN pg_attribute a
            ON a.attrelid = i.indrelid
           AND a.attnum = k.attnum
         WHERE i.indrelid = r.oid
           AND i.indisprimary;

        SELECT string_agg(format('%L', key_name), ', ')
          INTO v_pk_arguments
          FROM unnest(v_pk_columns) AS key_name;

        EXECUTE format(
            'DROP TRIGGER IF EXISTS %I ON %I.%I',
            'trg_bfsi_change_capture', r.nspname, r.relname
        );

        EXECUTE format(
            'CREATE TRIGGER %I AFTER UPDATE OR DELETE ON %I.%I
             FOR EACH ROW EXECUTE FUNCTION public.capture_bfsi_row_change(%s)',
            'trg_bfsi_change_capture', r.nspname, r.relname, v_pk_arguments
        );
    END LOOP;
END;
$install$;

COMMIT;

-- Validation queries:
-- SELECT source_schema, source_table, operation, count(*)
-- FROM public.etl_change_log GROUP BY 1, 2, 3 ORDER BY 1, 2, 3;
-- SELECT control_name, last_change_id, updated_at FROM public.etl_change_control;

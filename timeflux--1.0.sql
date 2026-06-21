CREATE OR REPLACE FUNCTION timeflux_verify()
RETURNS text
AS 'MODULE_PATHNAME', 'timeflux_verify'
LANGUAGE C STRICT IMMUTABLE;

-- Validation SQL is provided in contrib/timeflux/sql/timeflux.sql.

-- Mark a table as timeseries and set its time column (helper).
CREATE OR REPLACE FUNCTION timeflux_mark_table(rel regclass, time_column text)
RETURNS text
AS 'MODULE_PATHNAME', 'timeflux_mark_table'
LANGUAGE C STRICT;

CREATE SCHEMA IF NOT EXISTS timeflux;

CREATE TABLE IF NOT EXISTS timeflux.hypertable (
    id              serial       PRIMARY KEY,
    schema_name     name         NOT NULL,
    view_name       name         NOT NULL,
    row_relid       oid          NOT NULL,
    col_relid       oid,
    time_column     name         NOT NULL,
    device_column   name         NOT NULL,
    chunk_interval  interval     NOT NULL DEFAULT '1 day',
    num_hash_parts  int          NOT NULL DEFAULT 8,
    hot_days        int          NOT NULL DEFAULT 1,
    warm_days       int          NOT NULL DEFAULT 6,
    cold_days       int          NOT NULL DEFAULT 30,
    cold_codec      text         NOT NULL DEFAULT 'zstd',
    created_at      timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT uq_hypertable_view UNIQUE (schema_name, view_name)
);

CREATE TABLE IF NOT EXISTS timeflux.chunk (
    id              serial       PRIMARY KEY,
    hypertable_id   int          NOT NULL REFERENCES timeflux.hypertable(id) ON DELETE CASCADE,
    partition_name  text         NOT NULL,
    range_start     timestamptz  NOT NULL,
    range_end       timestamptz  NOT NULL,
    tier            text         NOT NULL DEFAULT 'warm',
    orientation     text         NOT NULL DEFAULT 'row',
    is_readonly     bool         NOT NULL DEFAULT false,
    mot_mirrored    bool         NOT NULL DEFAULT false,
    last_transition timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT uq_chunk_range UNIQUE (hypertable_id, range_start),
    CONSTRAINT ck_chunk_tier CHECK (tier IN ('hot','warm','cold')),
    CONSTRAINT ck_chunk_orientation CHECK (orientation IN ('row','column'))
);
CREATE INDEX IF NOT EXISTS idx_chunk_hypertable ON timeflux.chunk(hypertable_id);

CREATE FUNCTION timeflux.verify()
RETURNS text
AS 'MODULE_PATHNAME', 'timeflux_verify'
LANGUAGE C STRICT;

CREATE FUNCTION timeflux.catalog_selfcheck()
RETURNS text
AS 'MODULE_PATHNAME', 'timeflux_catalog_selfcheck'
LANGUAGE C;

CREATE FUNCTION timeflux.create_timeseries_table(
    source_table   regclass,
    time_column    name,
    device_column  name,
    chunk_interval interval DEFAULT '1 day'::interval,
    num_hash_parts int      DEFAULT 8,
    hot_days       int      DEFAULT 1,
    warm_days      int      DEFAULT 6,
    cold_days      int      DEFAULT 30,
    cold_codec     text     DEFAULT 'zstd')
RETURNS void
AS 'MODULE_PATHNAME', 'timeflux_create_timeseries_table'
LANGUAGE C;

CREATE FUNCTION timeflux.route_target(view_name text, ts timestamptz, device text)
RETURNS text
AS 'MODULE_PATHNAME', 'timeflux_route_target'
LANGUAGE C;

CREATE FUNCTION timeflux.ensure_partitions(view_name name, ahead_count int DEFAULT 7)
RETURNS int
AS 'MODULE_PATHNAME', 'timeflux_ensure_partitions'
LANGUAGE C;

CREATE FUNCTION timeflux.lifecycle_tick()
RETURNS int
AS 'MODULE_PATHNAME', 'timeflux_lifecycle_tick'
LANGUAGE C;

CREATE FUNCTION timeflux.write_row_debug()
RETURNS trigger
AS 'MODULE_PATHNAME', 'timeflux_write_row_debug'
LANGUAGE C;

CREATE FUNCTION timeflux.write_row()
RETURNS trigger
AS 'MODULE_PATHNAME', 'timeflux_write_row'
LANGUAGE C;

CREATE FUNCTION timeflux.buffer_stats()
RETURNS text
AS 'MODULE_PATHNAME', 'timeflux_buffer_stats'
LANGUAGE C;

CREATE FUNCTION timeflux.flush()
RETURNS bigint
AS 'MODULE_PATHNAME', 'timeflux_flush'
LANGUAGE C;

CREATE FUNCTION timeflux.delta_merge()
RETURNS integer
AS 'MODULE_PATHNAME', 'timeflux_delta_merge'
LANGUAGE C;

CREATE FUNCTION timeflux.flush_profile()
RETURNS text
AS 'MODULE_PATHNAME', 'timeflux_flush_profile'
LANGUAGE C;

CREATE FUNCTION timeflux.ingest_query(target regclass, query text)
RETURNS bigint
AS 'MODULE_PATHNAME', 'timeflux_ingest_query'
LANGUAGE C STRICT;

CREATE FUNCTION timeflux.ingest_query(target regclass, query text, flush_after boolean)
RETURNS bigint
AS 'MODULE_PATHNAME', 'timeflux_ingest_query'
LANGUAGE C STRICT;

CREATE FUNCTION timeflux.set_policy(
        view_name   name,
        hot_days    int  DEFAULT NULL,
        warm_days   int  DEFAULT NULL,
        cold_days   int  DEFAULT NULL,
        cold_codec  text DEFAULT NULL)
RETURNS void
LANGUAGE plpgsql
AS $func$
DECLARE
    n int;
BEGIN
    UPDATE timeflux.hypertable h
       SET hot_days   = COALESCE(set_policy.hot_days,   h.hot_days),
           warm_days  = COALESCE(set_policy.warm_days,  h.warm_days),
           cold_days  = COALESCE(set_policy.cold_days,  h.cold_days),
           cold_codec = COALESCE(set_policy.cold_codec, h.cold_codec)
     WHERE h.view_name = set_policy.view_name;
    GET DIAGNOSTICS n = ROW_COUNT;
    IF n = 0 THEN
        RAISE EXCEPTION 'timeflux: hypertable "%" is not registered', view_name;
    END IF;
END;
$func$;

CREATE FUNCTION timeflux.show_partitions(view_name name)
RETURNS TABLE(
    partition_name  text,
    range_start     timestamptz,
    range_end       timestamptz,
    tier            text,
    orientation     text,
    is_readonly     bool,
    mot_mirrored    bool)
LANGUAGE plpgsql
AS $func$
BEGIN
    RETURN QUERY
        SELECT c.partition_name, c.range_start, c.range_end,
               c.tier, c.orientation, c.is_readonly, c.mot_mirrored
          FROM timeflux.chunk c
          JOIN timeflux.hypertable h ON h.id = c.hypertable_id
         WHERE h.view_name = show_partitions.view_name
         ORDER BY c.range_start;
END;
$func$;

CREATE VIEW timeflux.partition_overview AS
SELECT h.schema_name, h.view_name AS hypertable_name,
       c.partition_name, c.tier, c.orientation,
       c.is_readonly, c.mot_mirrored,
       c.range_start, c.range_end,
       extract(day FROM now() - c.range_end)::int AS age_days,
       h.hot_days, h.warm_days, h.cold_days,
       CASE
           WHEN extract(day FROM now() - c.range_end)::int < h.hot_days THEN 'hot'
           WHEN extract(day FROM now() - c.range_end)::int < h.hot_days + h.warm_days THEN 'warm'
           ELSE 'cold'
       END AS expected_tier,
       c.last_transition
FROM timeflux.hypertable h
JOIN timeflux.chunk c ON c.hypertable_id = h.id
ORDER BY h.schema_name, h.view_name, c.range_start;

CREATE SCHEMA IF NOT EXISTS tfp;
GRANT USAGE ON SCHEMA tfp TO PUBLIC;

CREATE FUNCTION tfp.status(OUT worker_name text,
                           OUT last_tick_us bigint[],
                           OUT freshness text,
                           OUT notes text)
RETURNS record
AS 'MODULE_PATHNAME', 'tfp_status'
LANGUAGE C STRICT;

CREATE FUNCTION tfp.guc_show()
RETURNS TABLE (name text,
               current_value text,
               source text,
               category text)
AS 'MODULE_PATHNAME', 'tfp_guc_show'
LANGUAGE C STRICT;

CREATE FUNCTION tfp.inject_metric(table_oid regclass,
                                  rate double precision,
                                  duration_s integer)
RETURNS boolean
AS 'MODULE_PATHNAME', 'tfp_inject_metric'
LANGUAGE C STRICT;

CREATE FUNCTION tfp.tick(table_oid regclass,
                         intervals int[])
RETURNS integer
AS 'MODULE_PATHNAME', 'tfp_tick'
LANGUAGE C;

CREATE FUNCTION tfp.slot_inspect(slot_name text)
RETURNS jsonb
AS 'MODULE_PATHNAME', 'tfp_slot_inspect'
LANGUAGE C STRICT;

CREATE FUNCTION tfp.predict(table_oid regclass, horizon interval)
RETURNS TABLE (ts timestamptz,
               val double precision,
               kind text)
AS 'MODULE_PATHNAME', 'tfp_predict'
LANGUAGE C;

CREATE FUNCTION tfp.advise(table_oid regclass)
RETURNS TABLE (slot text,
               decision jsonb,
               fresh boolean)
AS 'MODULE_PATHNAME', 'tfp_advise'
LANGUAGE C;

CREATE SCHEMA IF NOT EXISTS tfp_mot;
GRANT USAGE ON SCHEMA tfp_mot TO PUBLIC;

CREATE FUNCTION tfp_mot.status(OUT mot_engine_state text)
RETURNS record
AS 'MODULE_PATHNAME', 'tfp_mot_status'
LANGUAGE C STRICT;

CREATE FUNCTION tfp_mot.guc_show()
RETURNS TABLE (name text, current_value text, source text, category text)
AS 'MODULE_PATHNAME', 'tfp_mot_guc_show'
LANGUAGE C STRICT;

CREATE FUNCTION tfp_mot.mirror_list()
RETURNS TABLE (source_oid oid, mirror_oid oid, mirror_name text, state text,
               last_promote_us bigint, expire_us bigint, cooldown_until_us bigint)
AS 'MODULE_PATHNAME', 'tfp_mot_mirror_list'
LANGUAGE C STRICT;

CREATE FUNCTION tfp_mot.action_log(since_us bigint DEFAULT 0)
RETURNS TABLE (ts bigint, table_oid oid, action text, pre_state text,
               post_state text, errcode integer, note text)
AS 'MODULE_PATHNAME', 'tfp_mot_action_log'
LANGUAGE C;

CREATE FUNCTION tfp_mot.tick()
RETURNS integer
AS 'MODULE_PATHNAME', 'tfp_mot_tick'
LANGUAGE C STRICT;

CREATE FUNCTION tfp_mot.refresh_cache()
RETURNS boolean
AS 'MODULE_PATHNAME', 'tfp_mot_refresh_cache'
LANGUAGE C STRICT;

CREATE FUNCTION tfp_mot.register_table(source regclass)
RETURNS boolean
AS 'MODULE_PATHNAME', 'tfp_mot_register_table'
LANGUAGE C STRICT;

CREATE FUNCTION tfp_mot.unregister_table(source regclass)
RETURNS boolean
AS 'MODULE_PATHNAME', 'tfp_mot_unregister_table'
LANGUAGE C STRICT;

CREATE FUNCTION tfp_mot_trigger_write_mirror(tg_new bytea, tg_old bytea, tg_op text, source_oid oid)
RETURNS oid
AS 'MODULE_PATHNAME', 'tfp_mot_trigger_write_mirror'
LANGUAGE C;

CREATE OR REPLACE FUNCTION tfp_mot.mirror_write()
RETURNS trigger
LANGUAGE plpgsql AS $tfp_mot_mw$
DECLARE
    v_oid       oid;
    v_new_bytea bytea;
    v_old_bytea bytea;
    v_fanout    text;
BEGIN
    IF pg_trigger_depth() > 1 THEN
        IF TG_OP = 'DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
    END IF;
    BEGIN
        v_fanout := current_setting('timeflux_mot.write_fanout.enabled');
    EXCEPTION WHEN OTHERS THEN
        v_fanout := 'on';
    END;
    IF v_fanout = 'off' THEN
        IF TG_OP = 'DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
    END IF;
    IF TG_OP = 'DELETE' THEN
        v_new_bytea := NULL;
        v_old_bytea := convert_to(OLD::text, 'UTF8');
    ELSIF TG_OP = 'INSERT' THEN
        v_new_bytea := convert_to(NEW::text, 'UTF8');
        v_old_bytea := NULL;
    ELSE
        v_new_bytea := convert_to(NEW::text, 'UTF8');
        v_old_bytea := convert_to(OLD::text, 'UTF8');
    END IF;
    v_oid := tfp_mot_trigger_write_mirror(v_new_bytea, v_old_bytea, TG_OP, TG_RELID);
    IF TG_OP = 'DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
EXCEPTION WHEN OTHERS THEN
    RAISE WARNING 'tfp_mot: mirror_write trigger failed on %.% (%): %',
        TG_TABLE_SCHEMA, TG_TABLE_NAME, TG_OP, SQLERRM;
    IF TG_OP = 'DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
END;
$tfp_mot_mw$;

CREATE OR REPLACE FUNCTION tfp_mot.install_mirror_write_trigger(src regclass)
RETURNS boolean
LANGUAGE plpgsql AS $tfp_mot_imt$
DECLARE
    v_oid    oid := src::oid;
    v_name   text;
    v_schema text;
    v_table  text;
    v_count  int;
BEGIN
    v_name := 'tfp_mot_mirror_write_' || v_oid::text;
    SELECT n.nspname, c.relname INTO v_schema, v_table
      FROM pg_class c JOIN pg_namespace n ON c.relnamespace = n.oid
     WHERE c.oid = v_oid;
    IF v_schema IS NULL THEN
        RAISE EXCEPTION 'tfp_mot.install_mirror_write_trigger: OID % not in pg_class', v_oid;
    END IF;
    SELECT count(*) INTO v_count FROM pg_trigger
     WHERE tgrelid = v_oid AND tgname = v_name AND NOT tgisinternal;
    IF v_count > 0 THEN
        RETURN false;
    END IF;
    EXECUTE format(
        'CREATE TRIGGER %I BEFORE INSERT OR UPDATE OR DELETE ON %I.%I '
        'FOR EACH ROW EXECUTE PROCEDURE tfp_mot.mirror_write()',
        v_name, v_schema, v_table);
    RETURN true;
END;
$tfp_mot_imt$;

CREATE OR REPLACE FUNCTION tfp_mot.uninstall_mirror_write_trigger(src regclass)
RETURNS boolean
LANGUAGE plpgsql AS $tfp_mot_umt$
DECLARE
    v_oid    oid := src::oid;
    v_name   text;
    v_schema text;
    v_table  text;
    v_count  int;
BEGIN
    v_name := 'tfp_mot_mirror_write_' || v_oid::text;
    SELECT n.nspname, c.relname INTO v_schema, v_table
      FROM pg_class c JOIN pg_namespace n ON c.relnamespace = n.oid
     WHERE c.oid = v_oid;
    IF v_schema IS NULL THEN
        RETURN false;
    END IF;
    SELECT count(*) INTO v_count FROM pg_trigger
     WHERE tgrelid = v_oid AND tgname = v_name AND NOT tgisinternal;
    IF v_count = 0 THEN
        RETURN false;
    END IF;
    EXECUTE format('DROP TRIGGER IF EXISTS %I ON %I.%I', v_name, v_schema, v_table);
    RETURN true;
END;
$tfp_mot_umt$;

CREATE FUNCTION tfp_mot_sync_after_alter(source_oid oid)
RETURNS void
AS 'MODULE_PATHNAME', 'tfp_mot_sync_after_alter'
LANGUAGE C STRICT;

CREATE OR REPLACE FUNCTION tfp_mot_alter_end_trigger_func()
RETURNS event_trigger
LANGUAGE plpgsql AS $tfp_mot_aetf$
DECLARE
    rec record;
    v_enabled text;
BEGIN
    BEGIN
        v_enabled := current_setting('timeflux_mot.schema_sync.enabled');
    EXCEPTION WHEN OTHERS THEN
        v_enabled := 'on';
    END;
    IF v_enabled = 'off' THEN
        RETURN;
    END IF;
    FOR rec IN
        SELECT * FROM pg_event_trigger_ddl_commands()
        WHERE object_type = 'table'
    LOOP
        PERFORM tfp_mot_sync_after_alter(rec.objid);
    END LOOP;
END;
$tfp_mot_aetf$;

CREATE EVENT TRIGGER tfp_mot_alter_end
    ON ddl_command_end
    WHEN TAG IN ('ALTER TABLE', 'ALTER FOREIGN TABLE')
    EXECUTE PROCEDURE tfp_mot_alter_end_trigger_func();

GRANT USAGE ON SCHEMA timeflux TO PUBLIC;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA timeflux TO PUBLIC;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA tfp TO PUBLIC;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA tfp_mot TO PUBLIC;

-- Verification GUC prerequisites are documented in sql/timeflux.sql comments.

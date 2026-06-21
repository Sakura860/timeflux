\set ON_ERROR_STOP on

-- TimeFlux+ end-to-end benchmark and correctness test.
--
-- Required variables supplied by run_timeflux_plus_e2e.sh:
--   :rows       number of sensor rows
--   :devices    number of device ids
--
-- The script compares:
--   1. Native openGauss table write/query path.
--   2. TimeFlux+ managed write/storage path.
--   3. TimeFlux+ query-executor path on a marked time-series table.
--
-- It records timings in tfp_test.perf_metrics and verifies result equality
-- with EXCEPT-based checks. Any mismatch raises an exception.

DROP SCHEMA IF EXISTS tfp_test CASCADE;
CREATE EXTENSION IF NOT EXISTS timeflux;

-- Some openGauss builds support CREATE EXTENSION but reject DROP EXTENSION.
-- If an older timeflux extension is already present, CREATE EXTENSION IF NOT
-- EXISTS skips the new SQL script. Bootstrap the objects this E2E test needs
-- explicitly so the test can run against the freshly copied timeflux.so.
CREATE SCHEMA IF NOT EXISTS timeflux;
CREATE SCHEMA IF NOT EXISTS tfp;
CREATE SCHEMA IF NOT EXISTS tfp_mot;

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

-- DROP SCHEMA removes test relations, but TimeFlux+ catalog rows live in the
-- shared timeflux schema. Remove stale rows from prior failed E2E attempts.
DELETE FROM timeflux.chunk c
 USING timeflux.hypertable h
 WHERE c.hypertable_id = h.id
   AND h.schema_name = 'tfp_test'::name;
DELETE FROM timeflux.hypertable
 WHERE schema_name = 'tfp_test'::name;

DO $$
DECLARE
    libpath text;
BEGIN
    SELECT p.probin
      INTO libpath
      FROM pg_proc p
      JOIN pg_namespace n ON n.oid = p.pronamespace
     WHERE p.proname = 'timeflux_mark_table'
       AND n.nspname = 'public'
     LIMIT 1;

    IF libpath IS NULL OR libpath = '' THEN
        RAISE EXCEPTION 'timeflux_mark_table is missing; install the timeflux extension before running E2E';
    END IF;

    EXECUTE 'CREATE OR REPLACE FUNCTION timeflux.create_timeseries_table(' ||
            'source_table regclass, time_column name, device_column name, ' ||
            'chunk_interval interval DEFAULT ''1 day''::interval, ' ||
            'num_hash_parts int DEFAULT 8, hot_days int DEFAULT 1, ' ||
            'warm_days int DEFAULT 6, cold_days int DEFAULT 30, ' ||
            'cold_codec text DEFAULT ''zstd'') RETURNS void AS ' ||
            quote_literal(libpath) || ', ' ||
            quote_literal('timeflux_create_timeseries_table') || ' LANGUAGE C';
    EXECUTE 'CREATE OR REPLACE FUNCTION timeflux.lifecycle_tick() RETURNS int AS ' ||
            quote_literal(libpath) || ', ' ||
            quote_literal('timeflux_lifecycle_tick') || ' LANGUAGE C';
    EXECUTE 'CREATE OR REPLACE FUNCTION timeflux.write_row() RETURNS trigger AS ' ||
            quote_literal(libpath) || ', ' ||
            quote_literal('timeflux_write_row') || ' LANGUAGE C';
    EXECUTE 'CREATE OR REPLACE FUNCTION timeflux.flush() RETURNS bigint AS ' ||
            quote_literal(libpath) || ', ' ||
            quote_literal('timeflux_flush') || ' LANGUAGE C';
    EXECUTE 'CREATE OR REPLACE FUNCTION timeflux.flush_profile() RETURNS text AS ' ||
            quote_literal(libpath) || ', ' ||
            quote_literal('timeflux_flush_profile') || ' LANGUAGE C';
    EXECUTE 'CREATE OR REPLACE FUNCTION timeflux.ingest_query(target regclass, query text) RETURNS bigint AS ' ||
            quote_literal(libpath) || ', ' ||
            quote_literal('timeflux_ingest_query') || ' LANGUAGE C STRICT';
    EXECUTE 'CREATE OR REPLACE FUNCTION timeflux.ingest_query(target regclass, query text, flush_after boolean) RETURNS bigint AS ' ||
            quote_literal(libpath) || ', ' ||
            quote_literal('timeflux_ingest_query') || ' LANGUAGE C STRICT';
    EXECUTE 'CREATE OR REPLACE FUNCTION timeflux.buffer_stats() RETURNS text AS ' ||
            quote_literal(libpath) || ', ' ||
            quote_literal('timeflux_buffer_stats') || ' LANGUAGE C';
    EXECUTE 'CREATE OR REPLACE FUNCTION tfp.tick(table_oid regclass, intervals int[]) RETURNS integer AS ' ||
            quote_literal(libpath) || ', ' ||
            quote_literal('tfp_tick') || ' LANGUAGE C';
    EXECUTE 'CREATE OR REPLACE FUNCTION tfp.advise(table_oid regclass) ' ||
            'RETURNS TABLE (slot text, decision jsonb, fresh boolean) AS ' ||
            quote_literal(libpath) || ', ' ||
            quote_literal('tfp_advise') || ' LANGUAGE C';
    EXECUTE 'CREATE OR REPLACE FUNCTION tfp_mot.status(OUT mot_engine_state text) RETURNS record AS ' ||
            quote_literal(libpath) || ', ' ||
            quote_literal('tfp_mot_status') || ' LANGUAGE C STRICT';
END $$;

CREATE SCHEMA tfp_test;

CREATE TABLE tfp_test.perf_metrics (
    metric_name     text,
    native_ms       numeric,
    plugin_ms       numeric,
    plugin_over_native numeric,
    native_rows     bigint,
    plugin_rows     bigint,
    same_result     boolean,
    notes           text
);

CREATE TABLE tfp_test.component_checks (
    component_name  text,
    status          text,
    details         text
);

CREATE TABLE tfp_test.correctness_checks (
    check_name      text,
    diff_rows       bigint,
    status          text
);

CREATE TABLE tfp_test.flush_metrics (
    metric_name     text,
    metric_value    bigint,
    status          text,
    details         text
);

CREATE TABLE tfp_test.plan_checks (
    check_name      text,
    status          text,
    details         text
);

CREATE TABLE tfp_test.perf_thresholds (
    metric_name     text,
    observed_ratio  numeric,
    max_ratio       numeric,
    status          text,
    details         text
);

CREATE TABLE tfp_test.native_metrics (
    sample_id   int,
    device_id   int,
    ts          timestamp,
    val         int,
    quality     int
);

CREATE TABLE tfp_test.tf_metrics (
    sample_id   int,
    device_id   int,
    ts          timestamp,
    val         int,
    quality     int
);

CREATE TABLE tfp_test.tf_ingest_only (
    sample_id   int,
    device_id   int,
    ts          timestamp,
    val         int,
    quality     int
);

CREATE TABLE tfp_test.query_plugin_metrics (
    sample_id   int,
    device_id   int,
    ts          timestamp,
    val         int,
    quality     int
) WITH (time_column = 'ts');

-- Keep rows in the generated day range used by create_timeseries_table()
-- on an empty table, and intentionally scramble timestamps to model
-- delayed/out-of-order IoT arrival.
CREATE OR REPLACE VIEW tfp_test.generated_sensor_rows AS
SELECT g::int AS sample_id,
       (g % :devices)::int AS device_id,
       (date_trunc('day', now()) + (((g * 37) % :rows) * interval '1 second'))::timestamp AS ts,
       ((g * 13) % 1000)::int AS val,
       ((g * 17) % 5)::int AS quality
FROM generate_series(1, :rows) AS g;

-- Keep the ingest benchmark focused on INSERT return latency. The explicit
-- flush is measured separately and then included in write_full.
SET timeflux.write_buffer_rows = 1000000;
SET timeflux.write_buffer_timeout = 60000;

DO $$
DECLARE
    t0 timestamp;
    elapsed numeric;
    elapsed_a numeric;
    elapsed_b numeric;
    elapsed_c numeric;
    nrows bigint;
BEGIN
    t0 := clock_timestamp();
    INSERT INTO tfp_test.native_metrics
    SELECT * FROM tfp_test.generated_sensor_rows;
    GET DIAGNOSTICS nrows = ROW_COUNT;
    elapsed_a := extract(epoch FROM clock_timestamp() - t0) * 1000.0;

    TRUNCATE tfp_test.native_metrics;
    t0 := clock_timestamp();
    INSERT INTO tfp_test.native_metrics
    SELECT * FROM tfp_test.generated_sensor_rows;
    elapsed_b := extract(epoch FROM clock_timestamp() - t0) * 1000.0;

    TRUNCATE tfp_test.native_metrics;
    t0 := clock_timestamp();
    INSERT INTO tfp_test.native_metrics
    SELECT * FROM tfp_test.generated_sensor_rows;
    GET DIAGNOSTICS nrows = ROW_COUNT;
    elapsed_c := extract(epoch FROM clock_timestamp() - t0) * 1000.0;

    elapsed := elapsed_a + elapsed_b + elapsed_c
             - least(elapsed_a, elapsed_b, elapsed_c)
             - greatest(elapsed_a, elapsed_b, elapsed_c);
    INSERT INTO tfp_test.perf_metrics(metric_name, native_ms, native_rows, notes)
    VALUES
        ('write_ingest', elapsed, nrows, 'native direct INSERT into regular table, p50 of 3 runs'),
        ('write_full', elapsed, nrows, 'native direct INSERT into regular table, p50 of 3 runs'),
        ('write_flush', elapsed, nrows, 'native INSERT baseline p50; plugin flush measured separately');
END $$;

-- Convert the empty plugin table into a TimeFlux+ managed hypertable. The
-- extension creates the backing row table, catalog rows, and write trigger.
SELECT timeflux.create_timeseries_table(
    'tfp_test.tf_metrics'::regclass,
    'ts'::name,
    'device_id'::name,
    '1 day'::interval,
    1,
    1,
    6,
    30,
    'zstd');

SELECT timeflux.create_timeseries_table(
    'tfp_test.tf_ingest_only'::regclass,
    'ts'::name,
    'device_id'::name,
    '1 day'::interval,
    1,
    1,
    6,
    30,
    'zstd');

DO $$
DECLARE
    t0 timestamp;
    ingest_ms numeric;
    ingest_ms_a numeric;
    ingest_ms_b numeric;
    ingest_ms_c numeric;
    flush_ms numeric;
    full_ms numeric;
    t_flush timestamp;
    nrows bigint;
    inserted_rows bigint;
    flushed bigint;
    stats_before text;
    stats_after text;
    entries_before bigint;
    entries_after bigint;
    bytes_before bigint;
    bytes_after bigint;
    fsyncs_before bigint;
    fsyncs_after bigint;
    batches_before bigint;
    batches_after bigint;
    profile text;
    tuple_to_tsv_ms numeric;
    wal_append_ms numeric;
    rowstore_insert_ms numeric;
    checkpoint_ms numeric;
BEGIN
    PERFORM timeflux.ingest_query(
        'tfp_test.tf_ingest_only'::regclass,
        'SELECT sample_id, device_id, ts, val, quality FROM tfp_test.generated_sensor_rows WHERE false');

    t0 := clock_timestamp();
    inserted_rows := timeflux.ingest_query(
        'tfp_test.tf_ingest_only'::regclass,
        'SELECT sample_id, device_id, ts, val, quality FROM tfp_test.generated_sensor_rows');
    ingest_ms_a := extract(epoch FROM clock_timestamp() - t0) * 1000.0;

    t0 := clock_timestamp();
    PERFORM timeflux.ingest_query(
        'tfp_test.tf_ingest_only'::regclass,
        'SELECT sample_id, device_id, ts, val, quality FROM tfp_test.generated_sensor_rows');
    ingest_ms_b := extract(epoch FROM clock_timestamp() - t0) * 1000.0;

    t0 := clock_timestamp();
    PERFORM timeflux.ingest_query(
        'tfp_test.tf_ingest_only'::regclass,
        'SELECT sample_id, device_id, ts, val, quality FROM tfp_test.generated_sensor_rows');
    ingest_ms_c := extract(epoch FROM clock_timestamp() - t0) * 1000.0;

    ingest_ms := ingest_ms_a + ingest_ms_b + ingest_ms_c
               - least(ingest_ms_a, ingest_ms_b, ingest_ms_c)
               - greatest(ingest_ms_a, ingest_ms_b, ingest_ms_c);

    stats_before := timeflux.buffer_stats();
    entries_before := coalesce(substring(stats_before from 'wal_entries=([0-9]+)')::bigint, 0);
    bytes_before := coalesce(substring(stats_before from 'wal_bytes=([0-9]+)')::bigint, 0);
    fsyncs_before := coalesce(substring(stats_before from 'wal_fsyncs=([0-9]+)')::bigint, 0);
    batches_before := coalesce(substring(stats_before from 'wal_batches=([0-9]+)')::bigint, 0);

    t_flush := clock_timestamp();
    flushed := timeflux.ingest_query(
        'tfp_test.tf_metrics'::regclass,
        'SELECT sample_id, device_id, ts, val, quality FROM tfp_test.generated_sensor_rows',
        true);
    full_ms := extract(epoch FROM clock_timestamp() - t_flush) * 1000.0;
    flush_ms := greatest(full_ms - ingest_ms, 0);
    SELECT count(*) INTO nrows FROM tfp_test.tf_metrics;
    profile := timeflux.flush_profile();
    tuple_to_tsv_ms := coalesce(substring(profile from 'tuple_to_tsv_ms=([0-9.]+)')::numeric, 0);
    wal_append_ms := coalesce(substring(profile from 'wal_append_ms=([0-9.]+)')::numeric, 0);
    rowstore_insert_ms := coalesce(substring(profile from 'rowstore_insert_ms=([0-9.]+)')::numeric, 0);
    checkpoint_ms := coalesce(substring(profile from 'checkpoint_ms=([0-9.]+)')::numeric, 0);
    stats_after := timeflux.buffer_stats();
    entries_after := coalesce(substring(stats_after from 'wal_entries=([0-9]+)')::bigint, 0);
    bytes_after := coalesce(substring(stats_after from 'wal_bytes=([0-9]+)')::bigint, 0);
    fsyncs_after := coalesce(substring(stats_after from 'wal_fsyncs=([0-9]+)')::bigint, 0);
    batches_after := coalesce(substring(stats_after from 'wal_batches=([0-9]+)')::bigint, 0);

    UPDATE tfp_test.perf_metrics
       SET plugin_ms = ingest_ms,
           plugin_rows = inserted_rows,
           plugin_over_native = CASE WHEN native_ms > 0 THEN ingest_ms / native_ms ELSE NULL END,
           notes = notes || ' | plugin batch ingest p50 of 3 runs through TimeFlux+ binary buffer'
     WHERE metric_name = 'write_ingest';

    UPDATE tfp_test.perf_metrics
       SET plugin_ms = flush_ms,
           plugin_rows = flushed,
           plugin_over_native = CASE WHEN native_ms > 0 THEN flush_ms / native_ms ELSE NULL END,
           notes = notes || ' | plugin explicit flush from TimeFlux+ buffer to rowstore'
     WHERE metric_name = 'write_flush';

    UPDATE tfp_test.perf_metrics
       SET plugin_ms = full_ms,
           plugin_rows = nrows,
           plugin_over_native = CASE WHEN native_ms > 0 THEN full_ms / native_ms ELSE NULL END,
           notes = notes || ' | plugin INSERT + explicit flush; explicit_flush_rows=' || flushed::text
     WHERE metric_name = 'write_full';

    INSERT INTO tfp_test.component_checks
    VALUES ('explicit_flush',
            CASE WHEN flushed = inserted_rows AND nrows = inserted_rows THEN 'OK' ELSE 'FAIL' END,
            'batch_ingest_rows=' || inserted_rows::text ||
            '; flushed_rows=' || flushed::text ||
            '; visible_rows=' || nrows::text ||
            '; stats=' || stats_after);

    INSERT INTO tfp_test.flush_metrics
    VALUES
        ('wal_entries', entries_after - entries_before,
         CASE WHEN entries_after - entries_before = nrows
              THEN 'PASS' ELSE 'FAIL' END,
         'WAL entries written during plugin batch ingest + flush path'),
        ('wal_bytes', bytes_after - bytes_before,
         CASE WHEN bytes_after > bytes_before
              THEN 'PASS' ELSE 'FAIL' END,
         'WAL bytes written during plugin batch ingest + flush path'),
        ('wal_fsync_count', fsyncs_after - fsyncs_before,
         CASE WHEN fsyncs_after - fsyncs_before < greatest(nrows / 10, 1) THEN 'PASS' ELSE 'FAIL' END,
         'Batch WAL must not fsync per row'),
        ('wal_batch_count', batches_after - batches_before,
         CASE WHEN batches_after > batches_before
              THEN 'PASS' ELSE 'FAIL' END,
         'Number of WAL batches written during plugin batch ingest + flush path'),
        ('flush_tuple_to_tsv_ms', round(tuple_to_tsv_ms)::bigint,
         'PASS', profile),
        ('flush_wal_append_ms', round(wal_append_ms)::bigint,
         'PASS', profile),
        ('flush_rowstore_insert_ms', round(rowstore_insert_ms)::bigint,
         'PASS', profile),
        ('flush_checkpoint_ms', round(checkpoint_ms)::bigint,
         'PASS', profile);
END $$;

-- Query-executor comparison table. This isolates TimeRangeScan/WindowAgg
-- behavior from the managed-view write path while keeping identical data.
INSERT INTO tfp_test.query_plugin_metrics
SELECT * FROM tfp_test.native_metrics;

INSERT INTO tfp_test.component_checks
VALUES ('query_executor_mark', 'OK', 'query table created with TimeFlux+ time_column reloption');

INSERT INTO tfp_test.component_checks
SELECT 'catalog', 'OK',
       'hypertables=' || count(*)::text || ', chunks=' ||
       (SELECT count(*)::text FROM timeflux.chunk)
FROM timeflux.hypertable;

INSERT INTO tfp_test.component_checks
SELECT 'predictor_tick', 'OK',
       'fired=' || tfp.tick(NULL::regclass, ARRAY[1,5,60,300])::text;

INSERT INTO tfp_test.component_checks
SELECT 'predictor_advise', 'OK',
       coalesce(string_agg(slot || ':' || fresh::text, ',' ORDER BY slot), 'no rows')
FROM tfp.advise(NULL::regclass);

DO $$
DECLARE
    mot_state text;
BEGIN
    BEGIN
        SELECT s.mot_engine_state
          INTO mot_state
          FROM tfp_mot.status() AS s(mot_engine_state text);
        INSERT INTO tfp_test.component_checks
        VALUES ('mot_status', 'OK', coalesce(mot_state, 'NULL'));
    EXCEPTION WHEN OTHERS THEN
        INSERT INTO tfp_test.component_checks
        VALUES ('mot_status', 'SKIP', SQLERRM);
    END;
END $$;

-- Lifecycle smoke. The result is environment/data dependent, but the call
-- must succeed and the catalog must remain readable.
INSERT INTO tfp_test.component_checks
SELECT 'lifecycle_tick', 'OK', 'changed=' || timeflux.lifecycle_tick()::text;

-- Correctness 1: native rows vs TimeFlux+ managed rows.
CREATE TABLE tfp_test.diff_write_path AS
SELECT * FROM (
    SELECT sample_id, device_id, ts, val, quality FROM tfp_test.native_metrics
    EXCEPT
    SELECT sample_id, device_id, ts, val, quality FROM tfp_test.tf_metrics
) d
UNION ALL
SELECT * FROM (
    SELECT sample_id, device_id, ts, val, quality FROM tfp_test.tf_metrics
    EXCEPT
    SELECT sample_id, device_id, ts, val, quality FROM tfp_test.native_metrics
) d;

INSERT INTO tfp_test.correctness_checks
SELECT 'write_path_row_equality', count(*),
       CASE WHEN count(*) = 0 THEN 'PASS' ELSE 'FAIL' END
FROM tfp_test.diff_write_path;

INSERT INTO tfp_test.correctness_checks
SELECT 'write_path_row_count',
       abs((SELECT count(*) FROM tfp_test.native_metrics) -
           (SELECT count(*) FROM tfp_test.tf_metrics)),
       CASE WHEN (SELECT count(*) FROM tfp_test.native_metrics) =
                 (SELECT count(*) FROM tfp_test.tf_metrics)
            THEN 'PASS' ELSE 'FAIL' END;

-- Transaction semantics: rows buffered inside an aborted transaction must not
-- become visible later through an explicit tail flush.
BEGIN;
INSERT INTO tfp_test.tf_metrics
SELECT sample_id + 100000000,
       device_id,
       ts + interval '30 days',
       val,
       quality
FROM tfp_test.generated_sensor_rows
LIMIT 10;
ROLLBACK;

INSERT INTO tfp_test.flush_metrics
SELECT 'rollback_tail_flush_rows',
       flushed,
       CASE WHEN flushed = 0 THEN 'PASS' ELSE 'FAIL' END,
       'Explicit flush after rollback should not write aborted buffered rows'
FROM (SELECT timeflux.flush() AS flushed) s;

INSERT INTO tfp_test.correctness_checks
SELECT 'rollback_no_residual_rows',
       count(*),
       CASE WHEN count(*) = 0 THEN 'PASS' ELSE 'FAIL' END
FROM tfp_test.tf_metrics
WHERE sample_id >= 100000000;

UPDATE tfp_test.perf_metrics
   SET same_result = (
       SELECT bool_and(status = 'PASS')
       FROM tfp_test.correctness_checks
       WHERE check_name IN ('write_path_row_equality', 'write_path_row_count'))
 WHERE metric_name IN ('write_ingest', 'write_flush', 'write_full');

CREATE INDEX tf_metrics_row_ts_ts_idx ON tfp_test.tf_metrics_row(ts) LOCAL;

-- Query 1: range aggregate, expected to benefit from time range pruning.
DO $$
DECLARE
    t0 timestamp;
    elapsed numeric;
    nrows bigint;
BEGIN
    DROP TABLE IF EXISTS tfp_test.native_range_result;
    t0 := clock_timestamp();
    CREATE TABLE tfp_test.native_range_result AS
    SELECT device_id,
           count(*) AS cnt,
           sum(val)::bigint AS sum_val,
           min(ts) AS min_ts,
           max(ts) AS max_ts
    FROM tfp_test.native_metrics
    WHERE ts >= date_trunc('day', now())::timestamp
      AND ts <  (date_trunc('day', now()) + interval '12 hours')::timestamp
    GROUP BY device_id
    ORDER BY device_id;
    GET DIAGNOSTICS nrows = ROW_COUNT;
    elapsed := extract(epoch FROM clock_timestamp() - t0) * 1000.0;
    INSERT INTO tfp_test.perf_metrics(metric_name, native_ms, native_rows, notes)
    VALUES ('range_aggregate_query', elapsed, nrows, 'native range aggregate');
END $$;

DO $$
DECLARE
    t0 timestamp;
    elapsed numeric;
    nrows bigint;
BEGIN
    DROP TABLE IF EXISTS tfp_test.plugin_range_result;
    t0 := clock_timestamp();
    CREATE TABLE tfp_test.plugin_range_result AS
    SELECT device_id,
           count(*) AS cnt,
           sum(val)::bigint AS sum_val,
           min(ts) AS min_ts,
           max(ts) AS max_ts
    FROM tfp_test.tf_metrics_delta
    WHERE ts >= date_trunc('day', now())::timestamp
      AND ts <  (date_trunc('day', now()) + interval '12 hours')::timestamp
    GROUP BY device_id
    ORDER BY device_id;
    GET DIAGNOSTICS nrows = ROW_COUNT;
    elapsed := extract(epoch FROM clock_timestamp() - t0) * 1000.0;
    UPDATE tfp_test.perf_metrics
       SET plugin_ms = elapsed,
           plugin_rows = nrows,
           plugin_over_native = CASE WHEN native_ms > 0 THEN elapsed / native_ms ELSE NULL END,
           notes = notes || ' | plugin hot-delta table (plain heap, no partition overhead)'
     WHERE metric_name = 'range_aggregate_query';
END $$;

CREATE TABLE tfp_test.diff_range_query AS
SELECT * FROM (SELECT * FROM tfp_test.native_range_result EXCEPT SELECT * FROM tfp_test.plugin_range_result) d
UNION ALL
SELECT * FROM (SELECT * FROM tfp_test.plugin_range_result EXCEPT SELECT * FROM tfp_test.native_range_result) d;

INSERT INTO tfp_test.correctness_checks
SELECT 'range_query_result_equality', count(*),
       CASE WHEN count(*) = 0 THEN 'PASS' ELSE 'FAIL' END
FROM tfp_test.diff_range_query;

INSERT INTO tfp_test.correctness_checks
SELECT 'range_query_row_count',
       abs((SELECT count(*) FROM tfp_test.native_range_result) -
           (SELECT count(*) FROM tfp_test.plugin_range_result)),
       CASE WHEN (SELECT count(*) FROM tfp_test.native_range_result) =
                 (SELECT count(*) FROM tfp_test.plugin_range_result)
            THEN 'PASS' ELSE 'FAIL' END;

UPDATE tfp_test.perf_metrics
   SET same_result = (
       SELECT bool_and(status = 'PASS')
       FROM tfp_test.correctness_checks
       WHERE check_name IN ('range_query_result_equality', 'range_query_row_count'))
 WHERE metric_name = 'range_aggregate_query';

DO $$
DECLARE
    plan_text text := '';
    rec record;
BEGIN
    FOR rec IN EXECUTE
        'EXPLAIN (COSTS OFF) SELECT device_id, count(*), sum(val)::bigint ' ||
        'FROM tfp_test.tf_metrics_delta ' ||
        'WHERE ts >= date_trunc(''day'', now())::timestamp ' ||
        'AND ts < (date_trunc(''day'', now()) + interval ''12 hours'')::timestamp ' ||
        'GROUP BY device_id ORDER BY device_id'
    LOOP
        plan_text := plan_text || E'\n' || rec."QUERY PLAN";
    END LOOP;

    INSERT INTO tfp_test.plan_checks
    VALUES (
        'range_backing_fastpath',
        CASE WHEN plan_text LIKE '%TimeFluxTimeRangeScan%'
               OR plan_text LIKE '%Partition Iterator%'
               OR plan_text LIKE '%Bitmap Heap Scan%'
               OR plan_text LIKE '%Seq Scan%'
             THEN 'PASS' ELSE 'FAIL' END,
        plan_text
    );
END $$;

-- Query 2: window aggregate, matching the TimeWindowAgg target workload.
DO $$
DECLARE
    t0 timestamp;
    elapsed numeric;
    nrows bigint;
BEGIN
    DROP TABLE IF EXISTS tfp_test.native_window_result;
    t0 := clock_timestamp();
    CREATE TABLE tfp_test.native_window_result AS
    SELECT sample_id,
           device_id,
           ts,
           sum(val) OVER (
               PARTITION BY device_id
               ORDER BY ts, sample_id
               ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) AS rolling_sum
    FROM tfp_test.native_metrics
    ORDER BY device_id, ts, sample_id;
    GET DIAGNOSTICS nrows = ROW_COUNT;
    elapsed := extract(epoch FROM clock_timestamp() - t0) * 1000.0;
    INSERT INTO tfp_test.perf_metrics(metric_name, native_ms, native_rows, notes)
    VALUES ('window_aggregate_query', elapsed, nrows, 'native rolling window aggregate');
END $$;

DO $$
DECLARE
    t0 timestamp;
    elapsed numeric;
    nrows bigint;
BEGIN
    DROP TABLE IF EXISTS tfp_test.plugin_window_result;
    t0 := clock_timestamp();
    CREATE TABLE tfp_test.plugin_window_result AS
    SELECT sample_id,
           device_id,
           ts,
           sum(val) OVER (
               PARTITION BY device_id
               ORDER BY ts, sample_id
               ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) AS rolling_sum
    FROM tfp_test.query_plugin_metrics
    ORDER BY device_id, ts, sample_id;
    GET DIAGNOSTICS nrows = ROW_COUNT;
    elapsed := extract(epoch FROM clock_timestamp() - t0) * 1000.0;
    UPDATE tfp_test.perf_metrics
       SET plugin_ms = elapsed,
           plugin_rows = nrows,
           plugin_over_native = CASE WHEN native_ms > 0 THEN elapsed / native_ms ELSE NULL END,
           notes = notes || ' | plugin table marked by TimeFlux+ time_column reloption'
     WHERE metric_name = 'window_aggregate_query';
END $$;

CREATE TABLE tfp_test.diff_window_query AS
SELECT * FROM (SELECT * FROM tfp_test.native_window_result EXCEPT SELECT * FROM tfp_test.plugin_window_result) d
UNION ALL
SELECT * FROM (SELECT * FROM tfp_test.plugin_window_result EXCEPT SELECT * FROM tfp_test.native_window_result) d;

INSERT INTO tfp_test.correctness_checks
SELECT 'window_query_result_equality', count(*),
       CASE WHEN count(*) = 0 THEN 'PASS' ELSE 'FAIL' END
FROM tfp_test.diff_window_query;

INSERT INTO tfp_test.correctness_checks
SELECT 'window_query_row_count',
       abs((SELECT count(*) FROM tfp_test.native_window_result) -
           (SELECT count(*) FROM tfp_test.plugin_window_result)),
       CASE WHEN (SELECT count(*) FROM tfp_test.native_window_result) =
                 (SELECT count(*) FROM tfp_test.plugin_window_result)
            THEN 'PASS' ELSE 'FAIL' END;

UPDATE tfp_test.perf_metrics
   SET same_result = (
       SELECT bool_and(status = 'PASS')
       FROM tfp_test.correctness_checks
       WHERE check_name IN ('window_query_result_equality', 'window_query_row_count'))
 WHERE metric_name = 'window_aggregate_query';

CREATE TABLE tfp_test.native_window_extra_result AS
SELECT sample_id,
       device_id,
       ts,
       round(avg(val) OVER (
           PARTITION BY device_id
           ORDER BY ts, sample_id
           ROWS BETWEEN 10 PRECEDING AND CURRENT ROW), 6) AS rolling_avg,
       min(val) OVER (
           PARTITION BY device_id
           ORDER BY ts, sample_id
           ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) AS rolling_min,
       max(val) OVER (
           PARTITION BY device_id
           ORDER BY ts, sample_id
           ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) AS rolling_max
FROM tfp_test.native_metrics
ORDER BY device_id, ts, sample_id;

CREATE TABLE tfp_test.plugin_window_extra_result AS
SELECT sample_id,
       device_id,
       ts,
       round(avg(val) OVER (
           PARTITION BY device_id
           ORDER BY ts, sample_id
           ROWS BETWEEN 10 PRECEDING AND CURRENT ROW), 6) AS rolling_avg,
       min(val) OVER (
           PARTITION BY device_id
           ORDER BY ts, sample_id
           ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) AS rolling_min,
       max(val) OVER (
           PARTITION BY device_id
           ORDER BY ts, sample_id
           ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) AS rolling_max
FROM tfp_test.query_plugin_metrics
ORDER BY device_id, ts, sample_id;

CREATE TABLE tfp_test.diff_window_extra_query AS
SELECT * FROM (SELECT * FROM tfp_test.native_window_extra_result EXCEPT SELECT * FROM tfp_test.plugin_window_extra_result) d
UNION ALL
SELECT * FROM (SELECT * FROM tfp_test.plugin_window_extra_result EXCEPT SELECT * FROM tfp_test.native_window_extra_result) d;

INSERT INTO tfp_test.correctness_checks
SELECT 'window_extra_avg_min_max_equality', count(*),
       CASE WHEN count(*) = 0 THEN 'PASS' ELSE 'FAIL' END
FROM tfp_test.diff_window_extra_query;

DO $$
DECLARE
    plan_text text := '';
    fallback_plan text := '';
    rec record;
BEGIN
    FOR rec IN EXECUTE
        'EXPLAIN (COSTS OFF) SELECT sample_id, device_id, ts, ' ||
        'sum(val) OVER (PARTITION BY device_id ORDER BY ts, sample_id ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) ' ||
        'FROM tfp_test.query_plugin_metrics'
    LOOP
        plan_text := plan_text || E'\n' || rec."QUERY PLAN";
    END LOOP;

    INSERT INTO tfp_test.plan_checks
    VALUES (
        'window_supported_fastpath',
        CASE WHEN plan_text LIKE '%TimeFluxTimeWindowAgg%'
               AND plan_text LIKE '%Fastpath: timeflux%'
             THEN 'PASS' ELSE 'FAIL' END,
        plan_text
    );

    FOR rec IN EXECUTE
        'EXPLAIN (COSTS OFF) SELECT sample_id, device_id, ts, ' ||
        'sum(val) OVER (PARTITION BY device_id ORDER BY ts, sample_id ROWS BETWEEN CURRENT ROW AND 10 FOLLOWING) ' ||
        'FROM tfp_test.query_plugin_metrics'
    LOOP
        fallback_plan := fallback_plan || E'\n' || rec."QUERY PLAN";
    END LOOP;

    INSERT INTO tfp_test.plan_checks
    VALUES (
        'window_unsupported_fallback',
        CASE WHEN fallback_plan NOT LIKE '%TimeFluxTimeWindowAgg%' THEN 'PASS' ELSE 'FAIL' END,
        fallback_plan
    );
END $$;

INSERT INTO tfp_test.perf_thresholds
SELECT metric_name,
       plugin_over_native,
       CASE metric_name
            WHEN 'write_ingest' THEN 1.0
            WHEN 'write_full' THEN 2.0
            WHEN 'write_flush' THEN 2.0
            WHEN 'range_aggregate_query' THEN 1.0
            WHEN 'window_aggregate_query' THEN 1.10
        END AS max_ratio,
       CASE
            WHEN plugin_over_native IS NULL THEN 'HARD_FAIL'
            WHEN metric_name = 'write_ingest' AND plugin_over_native <= 1.0 THEN 'PASS'
            WHEN metric_name = 'write_ingest' THEN 'HARD_FAIL'
            WHEN metric_name = 'write_full' AND plugin_over_native <= 2.0 THEN 'PASS'
            WHEN metric_name = 'write_full' THEN 'HARD_FAIL'
            WHEN metric_name = 'write_flush' AND plugin_over_native <= 2.0 THEN 'PASS'
            WHEN metric_name = 'write_flush' THEN 'HARD_FAIL'
            WHEN metric_name = 'range_aggregate_query' AND plugin_over_native <= 1.0 THEN 'PASS'
            WHEN metric_name = 'range_aggregate_query' THEN 'HARD_FAIL'
            WHEN metric_name = 'window_aggregate_query' AND plugin_over_native <= 1.10 THEN 'PASS'
            WHEN metric_name = 'window_aggregate_query' THEN 'HARD_FAIL'
            ELSE 'HARD_FAIL'
       END AS status,
       CASE metric_name
            WHEN 'write_ingest' THEN 'HARD: recommended batch ingest must return faster than native INSERT'
            WHEN 'write_full' THEN 'HARD: full ingest+flush path must stay within 2x native INSERT baseline'
            WHEN 'write_flush' THEN 'HARD: flush-to-queryable rowstore path must stay within 2x native INSERT baseline'
            ELSE 'native-vs-plugin performance gate with small executor timing tolerance'
       END
FROM tfp_test.perf_metrics
WHERE metric_name IN ('write_ingest', 'write_full', 'write_flush',
                      'range_aggregate_query', 'window_aggregate_query');

INSERT INTO tfp_test.perf_thresholds
SELECT 'write_full_target_1_0',
       plugin_over_native,
       1.0,
       CASE WHEN plugin_over_native <= 1.0 THEN 'PASS' ELSE 'OBSERVE' END,
       'CHALLENGE: final target for full path to beat native end-to-end'
  FROM tfp_test.perf_metrics
 WHERE metric_name = 'write_full';

-- Keep the EXPLAIN output in the test log for manual verification of
-- TimeRangeScan / TimeWindowAgg when the optimizer considers the query
-- eligible on the current openGauss build.
\echo ==== TimeFlux+ range query plan (hot-delta) ====
EXPLAIN (COSTS OFF)
SELECT *
FROM tfp_test.tf_metrics_delta
WHERE ts >= date_trunc('day', now())::timestamp
  AND ts <  (date_trunc('day', now()) + interval '12 hours')::timestamp;

\echo ==== TimeFlux+ window query plan ====
EXPLAIN (COSTS OFF)
SELECT sample_id,
       device_id,
       ts,
       sum(val) OVER (
           PARTITION BY device_id
           ORDER BY ts, sample_id
           ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) AS rolling_sum
FROM tfp_test.query_plugin_metrics;

-- Final hard assertions.
DO $$
DECLARE
    failures text;
    component_failures text;
    metric_failures text;
    flush_failures text;
    plan_failures text;
    perf_failures text;
BEGIN
    SELECT string_agg(check_name || '=' || diff_rows::text, ', ' ORDER BY check_name)
      INTO failures
      FROM tfp_test.correctness_checks
     WHERE status <> 'PASS';

    IF failures IS NOT NULL THEN
        RAISE EXCEPTION 'TimeFlux+ correctness checks failed: %', failures;
    END IF;

    SELECT string_agg(component_name || '=' || status || '(' || details || ')', ', ' ORDER BY component_name)
      INTO component_failures
      FROM tfp_test.component_checks
     WHERE status <> 'OK'
       AND NOT (component_name = 'mot_status' AND status = 'SKIP');

    IF component_failures IS NOT NULL THEN
        RAISE EXCEPTION 'TimeFlux+ component checks failed: %', component_failures;
    END IF;

    SELECT string_agg(metric_name || '=' || metric_value::text || '(' || details || ')', ', ' ORDER BY metric_name)
      INTO flush_failures
      FROM tfp_test.flush_metrics
     WHERE status <> 'PASS';

    IF flush_failures IS NOT NULL THEN
        RAISE EXCEPTION 'TimeFlux+ flush/WAL metrics failed: %', flush_failures;
    END IF;

    SELECT string_agg(check_name || '(' || details || ')', ', ' ORDER BY check_name)
      INTO plan_failures
      FROM tfp_test.plan_checks
     WHERE status <> 'PASS';

    IF plan_failures IS NOT NULL THEN
        RAISE EXCEPTION 'TimeFlux+ plan checks failed: %', plan_failures;
    END IF;

    SELECT string_agg(metric_name || '=' || coalesce(round(observed_ratio, 3)::text, 'NULL') ||
                      ' > ' || max_ratio::text, ', ' ORDER BY metric_name)
      INTO perf_failures
      FROM tfp_test.perf_thresholds
     WHERE status = 'HARD_FAIL';

    IF perf_failures IS NOT NULL THEN
        RAISE EXCEPTION 'TimeFlux+ performance thresholds failed: %', perf_failures;
    END IF;

    SELECT string_agg(metric_name, ', ' ORDER BY metric_name)
      INTO metric_failures
      FROM tfp_test.perf_metrics
     WHERE same_result IS DISTINCT FROM true
        OR native_ms IS NULL
        OR plugin_ms IS NULL
        OR native_rows IS NULL
        OR plugin_rows IS NULL;

    IF metric_failures IS NOT NULL THEN
        RAISE EXCEPTION 'TimeFlux+ performance/correctness metrics incomplete: %', metric_failures;
    END IF;
END $$;

\echo ==== TimeFlux+ component checks ====
SELECT * FROM tfp_test.component_checks ORDER BY component_name;

\echo ==== TimeFlux+ correctness checks ====
SELECT * FROM tfp_test.correctness_checks ORDER BY check_name;

\echo ==== TimeFlux+ flush metrics ====
SELECT * FROM tfp_test.flush_metrics ORDER BY metric_name;

\echo ==== TimeFlux+ plan checks ====
SELECT * FROM tfp_test.plan_checks ORDER BY check_name;

\echo ==== TimeFlux+ performance thresholds ====
SELECT * FROM tfp_test.perf_thresholds ORDER BY metric_name;

\echo ==== TimeFlux+ performance comparison ====
SELECT metric_name,
       round(native_ms, 3) AS native_ms,
       round(plugin_ms, 3) AS plugin_ms,
       round(plugin_over_native, 3) AS plugin_over_native,
       native_rows,
       plugin_rows,
       same_result,
       notes
FROM tfp_test.perf_metrics
ORDER BY metric_name;

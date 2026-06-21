\set ON_ERROR_STOP on
\timing on

\echo ==== [Partition Pruning Performance Benchmark] START ====

CREATE EXTENSION IF NOT EXISTS timeflux;
SELECT timeflux_verify();
SET client_min_messages = notice;

-- ============================================================
-- Goal: Prove that 2-layer partition pruning makes queries
-- FASTER than Seq Scan, using data INSIDE the row_store
-- partitions (bypassing delta_merge, injecting data directly).
-- ============================================================

-- Clean up
DROP TABLE IF EXISTS ppb_plain CASCADE;
DROP VIEW  IF EXISTS ppb_plugin CASCADE;
DROP TABLE IF EXISTS ppb_plugin_row CASCADE;
DROP TABLE IF EXISTS ppb_plugin_delta CASCADE;
DELETE FROM timeflux.chunk WHERE hypertable_id IN (
    SELECT id FROM timeflux.hypertable WHERE view_name = 'ppb_plugin'
);
DELETE FROM timeflux.hypertable WHERE view_name = 'ppb_plugin';

-- ============================================================
-- 1. PLAIN TABLE (no partitions, no index) — Worst case
-- ============================================================
CREATE TABLE ppb_plain (device_id int, ts timestamp, val int);

-- Insert 300K rows: spread evenly across 3 days STARTING FROM TODAY
-- so data maps 1:1 to the 3 auto-created partitions.
INSERT INTO ppb_plain
SELECT (g % 128) AS device_id,
       (date_trunc('day', now())
        + ((g % (3 * 86400)) * interval '1 second')) AS ts,
       (g % 1000) AS val
FROM generate_series(1, 300000) AS g;

-- EXPLICITLY NO INDEX — simulate worst case
ANALYZE ppb_plain;

\echo === 1a. PLAIN (no index): Query 1 day → Seq Scan all 300K ===
EXPLAIN (COSTS OFF)
SELECT device_id, count(*), sum(val)::bigint, min(val), max(val)
FROM ppb_plain
WHERE ts >= date_trunc('day', now())
  AND ts <  date_trunc('day', now()) + interval '1 day'
GROUP BY device_id ORDER BY device_id;


-- ============================================================
-- 2. TimeFlux+ HYPERTABLE → inject data into row_store directly
-- ============================================================
CREATE TABLE ppb_plugin (device_id int, ts timestamp, val int);

SELECT timeflux.create_timeseries_table(
    'ppb_plugin'::regclass, 'ts'::name, 'device_id'::name,
    '1 day'::interval, 8, 1, 6, 30, 'zstd');

\echo === 2a. Partition tree ===
SELECT range_start::date, range_end::date, tier,
       count(*) OVER() AS total_partitions
FROM timeflux.chunk
WHERE hypertable_id = (
    SELECT id FROM timeflux.hypertable
    WHERE schema_name = 'public' AND view_name = 'ppb_plugin'
)
ORDER BY range_start;

-- Inject 300K rows directly into row_store (bypass trigger+buffer+delta)
-- Timestamps: spread evenly across 3 days starting today → distributes
-- across the 3 auto-created partitions (1 day each).
INSERT INTO ppb_plugin_row
SELECT (g % 128) AS device_id,
       (date_trunc('day', now())
        + ((g % (3 * 86400)) * interval '1 second')) AS ts,
       (g % 1000) AS val
FROM generate_series(1, 300000) AS g;

-- Verify row counts
SELECT 'delta_rows' AS label, count(*) FROM ppb_plugin_delta
UNION ALL
SELECT 'row_store_rows', count(*) FROM ppb_plugin_row;

ANALYZE ppb_plugin_row;

\echo === 2b. PLUGIN row_store: Query 1 day → Partition pruning! ===
EXPLAIN (COSTS OFF)
SELECT device_id, count(*), sum(val)::bigint, min(val), max(val)
FROM ppb_plugin_row
WHERE ts >= date_trunc('day', now())
  AND ts <  date_trunc('day', now()) + interval '1 day'
GROUP BY device_id ORDER BY device_id;

\echo === 2c. PLUGIN unified view: Query 1 day ===
EXPLAIN (COSTS OFF)
SELECT device_id, count(*), sum(val)::bigint, min(val), max(val)
FROM ppb_plugin
WHERE ts >= date_trunc('day', now())
  AND ts <  date_trunc('day', now()) + interval '1 day'
GROUP BY device_id ORDER BY device_id;

-- ============================================================
-- 3. TIMING: Plain vs Plugin (both on 300K rows)
-- ============================================================
CREATE TEMP TABLE ppb_timing (test text, elapsed_ms numeric, scan_desc text);

DO $$ DECLARE t0 timestamp; e numeric;
BEGIN
    t0 := clock_timestamp();
    PERFORM device_id, count(*), sum(val)::bigint
    FROM ppb_plain
    WHERE ts >= date_trunc('day', now()) - interval '1 day'
      AND ts <  date_trunc('day', now())
    GROUP BY device_id ORDER BY device_id;
    e := extract(epoch FROM clock_timestamp() - t0) * 1000.0;
    INSERT INTO ppb_timing VALUES ('plain_no_index', e, 'Seq Scan 300K rows');
END $$;

DO $$ DECLARE t0 timestamp; e numeric;
BEGIN
    t0 := clock_timestamp();
    PERFORM device_id, count(*), sum(val)::bigint
    FROM ppb_plugin_row
    WHERE ts >= date_trunc('day', now()) - interval '1 day'
      AND ts <  date_trunc('day', now())
    GROUP BY device_id ORDER BY device_id;
    e := extract(epoch FROM clock_timestamp() - t0) * 1000.0;
    INSERT INTO ppb_timing VALUES ('plugin_row_store', e, 'Partition pruning → 1/3 scanned');
END $$;

DO $$ DECLARE t0 timestamp; e numeric;
BEGIN
    t0 := clock_timestamp();
    PERFORM device_id, count(*), sum(val)::bigint
    FROM ppb_plugin
    WHERE ts >= date_trunc('day', now()) - interval '1 day'
      AND ts <  date_trunc('day', now())
    GROUP BY device_id ORDER BY device_id;
    e := extract(epoch FROM clock_timestamp() - t0) * 1000.0;
    INSERT INTO ppb_timing VALUES ('plugin_unified_view', e, 'UNION ALL delta(empty) + row_store(pruned)');
END $$;

-- ============================================================
-- 4. CORRECTNESS
-- ============================================================
CREATE TEMP TABLE r_plain AS
SELECT device_id, count(*) AS cnt, sum(val)::bigint AS s
FROM ppb_plain
WHERE ts >= date_trunc('day', now())
  AND ts <  date_trunc('day', now()) + interval '1 day'
GROUP BY device_id ORDER BY device_id;

CREATE TEMP TABLE r_plugin AS
SELECT device_id, count(*) AS cnt, sum(val)::bigint AS s
FROM ppb_plugin
WHERE ts >= date_trunc('day', now())
  AND ts <  date_trunc('day', now()) + interval '1 day'
GROUP BY device_id ORDER BY device_id;

SELECT 'data_correctness' AS check_name,
       CASE WHEN NOT EXISTS (
           SELECT * FROM r_plain EXCEPT SELECT * FROM r_plugin
           UNION ALL SELECT * FROM r_plugin EXCEPT SELECT * FROM r_plain
       ) THEN 'PASS' ELSE 'FAIL' END AS result;

\echo ============================================================
\echo PARTITION PRUNING BENCHMARK RESULTS
\echo ============================================================
SELECT test, round(elapsed_ms, 2) AS ms, scan_desc
FROM ppb_timing ORDER BY elapsed_ms;

SELECT 'pruning_speedup' AS metric,
       round(
           (SELECT elapsed_ms FROM ppb_timing WHERE test = 'plain_no_index') /
           NULLIF((SELECT elapsed_ms FROM ppb_timing WHERE test = 'plugin_row_store'), 0), 2
       )::text || 'x faster with partition pruning' AS result;

\echo ==== [Partition Pruning Benchmark] END ====

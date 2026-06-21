\set ON_ERROR_STOP on
\timing on

\echo ==== [Partition Pruning Demo] START ====
\echo ==== Shows why TimeFlux+ 2-layer partitioning speeds up time-range queries ====

-- ============================================================
-- Data: 200K rows across 3 days, 256 devices
-- ============================================================

-- -------------------------------------------------------
-- 1. PLAIN TABLE: no partitions (baseline)
-- -------------------------------------------------------
DROP TABLE IF EXISTS pp_plain;
CREATE TABLE pp_plain (device_id int, ts timestamp, val int);

INSERT INTO pp_plain
SELECT (g % 256) AS device_id,
       (date_trunc('day', now()) - interval '2 days'
        + ((g % (3 * 86400)) * interval '1 second')) AS ts,
       (g % 1000) AS val
FROM generate_series(1, 200000) AS g;

CREATE INDEX ON pp_plain(ts);
ANALYZE pp_plain;

\echo === 1a. PLAIN: EXPLAIN — full table scan on all 200K rows ===
EXPLAIN (COSTS OFF)
SELECT device_id, count(*), sum(val)::bigint, min(val), max(val)
FROM pp_plain
WHERE ts >= date_trunc('day', now()) - interval '1 day'
  AND ts <  date_trunc('day', now())
GROUP BY device_id ORDER BY device_id;

\echo === 1b. PLAIN: EXPLAIN ANALYZE ===
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)
SELECT device_id, count(*), sum(val)::bigint, min(val), max(val)
FROM pp_plain
WHERE ts >= date_trunc('day', now()) - interval '1 day'
  AND ts <  date_trunc('day', now())
GROUP BY device_id ORDER BY device_id;


-- -------------------------------------------------------
-- 2. NATIVE RANGE-PARTITIONED TABLE (3 daily partitions)
-- -------------------------------------------------------
DROP TABLE IF EXISTS pp_native CASCADE;

DO $$
DECLARE
    d0 timestamp := date_trunc('day', now())::timestamp;
    d1 timestamp := d0 - interval '1 day';
    d2 timestamp := d0 - interval '2 days';
    d_next timestamp := d0 + interval '1 day';
BEGIN
    EXECUTE format('
        CREATE TABLE pp_native (
            device_id int, ts timestamp, val int
        ) PARTITION BY RANGE (ts) (
            PARTITION p_d2 VALUES LESS THAN (%L),
            PARTITION p_d1 VALUES LESS THAN (%L),
            PARTITION p_d0 VALUES LESS THAN (%L)
        )', d1, d0, d_next);
END $$;

INSERT INTO pp_native
SELECT (g % 256) AS device_id,
       (date_trunc('day', now()) - interval '2 days'
        + ((g % (3 * 86400)) * interval '1 second')) AS ts,
       (g % 1000) AS val
FROM generate_series(1, 200000) AS g;

CREATE INDEX ON pp_native(ts);
ANALYZE pp_native;

\echo === 2a. NATIVE PARTITIONED: EXPLAIN — pruning → scans 1/3 partitions ===
EXPLAIN (COSTS OFF)
SELECT device_id, count(*), sum(val)::bigint, min(val), max(val)
FROM pp_native
WHERE ts >= date_trunc('day', now()) - interval '1 day'
  AND ts <  date_trunc('day', now())
GROUP BY device_id ORDER BY device_id;

\echo === 2b. NATIVE PARTITIONED: EXPLAIN ANALYZE ===
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)
SELECT device_id, count(*), sum(val)::bigint, min(val), max(val)
FROM pp_native
WHERE ts >= date_trunc('day', now()) - interval '1 day'
  AND ts <  date_trunc('day', now())
GROUP BY device_id ORDER BY device_id;


-- -------------------------------------------------------
-- 3. TimeFlux+ HYBRID: hot delta (plain heap) + row_store (partitioned)
--    TimeFlux+ creates: delta table (fast write) + row_store (RANGE+HASH partitioned)
-- -------------------------------------------------------
DROP TABLE IF EXISTS pp_plugin CASCADE;
CREATE TABLE pp_plugin (device_id int, ts timestamp, val int);

SELECT timeflux.create_timeseries_table(
    'pp_plugin'::regclass, 'ts'::name, 'device_id'::name,
    '1 day'::interval, 8, 1, 6, 30, 'zstd');

-- Insert via plugin (goes to buffer → flush to delta)
INSERT INTO pp_plugin
SELECT (g % 256) AS device_id,
       (date_trunc('day', now()) - interval '2 days'
        + ((g % (3 * 86400)) * interval '1 second')) AS ts,
       (g % 1000) AS val
FROM generate_series(1, 200000) AS g;

-- Flush buffer → delta table (plain heap, fast!)
SELECT timeflux.flush() AS flushed_to_delta;

ANALYZE pp_plugin_delta;
ANALYZE pp_plugin_row;

\echo === 3a. PLUGIN partition tree (RANGE day + HASH device sub-partitions) ===
SELECT range_start::date, range_end::date, tier,
       count(*) AS hash_subpartitions
FROM timeflux.chunk
WHERE hypertable_id = (
    SELECT id FROM timeflux.hypertable
    WHERE schema_name = 'public' AND view_name = 'pp_plugin'
)
GROUP BY range_start, range_end, tier
ORDER BY range_start;

\echo === 3b. PLUGIN delta table: query (plain heap, no partition overhead) ===
EXPLAIN (COSTS OFF)
SELECT device_id, count(*), sum(val)::bigint
FROM pp_plugin_delta
WHERE ts >= date_trunc('day', now()) - interval '1 day'
  AND ts <  date_trunc('day', now())
GROUP BY device_id ORDER BY device_id;

EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)
SELECT device_id, count(*), sum(val)::bigint
FROM pp_plugin_delta
WHERE ts >= date_trunc('day', now()) - interval '1 day'
  AND ts <  date_trunc('day', now())
GROUP BY device_id ORDER BY device_id;

\echo === 3c. PLUGIN unified view: query (UNION ALL delta + row_store) ===
EXPLAIN (COSTS OFF)
SELECT device_id, count(*), sum(val)::bigint
FROM pp_plugin
WHERE ts >= date_trunc('day', now()) - interval '1 day'
  AND ts <  date_trunc('day', now())
GROUP BY device_id ORDER BY device_id;

EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)
SELECT device_id, count(*), sum(val)::bigint
FROM pp_plugin
WHERE ts >= date_trunc('day', now()) - interval '1 day'
  AND ts <  date_trunc('day', now())
GROUP BY device_id ORDER BY device_id;


-- -------------------------------------------------------
-- 4. CORRECTNESS: all three tables return same results
-- -------------------------------------------------------
CREATE TEMP TABLE r_plain AS
SELECT device_id, count(*) AS cnt, sum(val)::bigint AS s
FROM pp_plain
WHERE ts >= date_trunc('day', now()) - interval '1 day'
  AND ts <  date_trunc('day', now())
GROUP BY device_id ORDER BY device_id;

CREATE TEMP TABLE r_native AS
SELECT device_id, count(*) AS cnt, sum(val)::bigint AS s
FROM pp_native
WHERE ts >= date_trunc('day', now()) - interval '1 day'
  AND ts <  date_trunc('day', now())
GROUP BY device_id ORDER BY device_id;

CREATE TEMP TABLE r_plugin AS
SELECT device_id, count(*) AS cnt, sum(val)::bigint AS s
FROM pp_plugin
WHERE ts >= date_trunc('day', now()) - interval '1 day'
  AND ts <  date_trunc('day', now())
GROUP BY device_id ORDER BY device_id;

SELECT 'plugin_vs_plain' AS check_name,
       CASE WHEN NOT EXISTS (SELECT * FROM r_plugin EXCEPT SELECT * FROM r_plain
         UNION ALL SELECT * FROM r_plain EXCEPT SELECT * FROM r_plugin)
       THEN 'PASS' ELSE 'FAIL' END AS result;

SELECT 'plugin_vs_native_part' AS check_name,
       CASE WHEN NOT EXISTS (SELECT * FROM r_plugin EXCEPT SELECT * FROM r_native
         UNION ALL SELECT * FROM r_native EXCEPT SELECT * FROM r_plugin)
       THEN 'PASS' ELSE 'FAIL' END AS result;


-- -------------------------------------------------------
-- 5. TIMING SUMMARY
-- -------------------------------------------------------
CREATE TEMP TABLE pp_timing (approach text, elapsed_ms numeric, scan_model text);

DO $$ DECLARE t0 timestamp; e numeric;
BEGIN
    t0 := clock_timestamp();
    PERFORM device_id, count(*), sum(val)::bigint
    FROM pp_plain
    WHERE ts >= date_trunc('day', now()) - interval '1 day'
      AND ts <  date_trunc('day', now())
    GROUP BY device_id ORDER BY device_id;
    e := extract(epoch FROM clock_timestamp() - t0) * 1000.0;
    INSERT INTO pp_timing VALUES ('1_plain_heap', e, 'Scans ALL 200K rows');
END $$;

DO $$ DECLARE t0 timestamp; e numeric;
BEGIN
    t0 := clock_timestamp();
    PERFORM device_id, count(*), sum(val)::bigint
    FROM pp_native
    WHERE ts >= date_trunc('day', now()) - interval '1 day'
      AND ts <  date_trunc('day', now())
    GROUP BY device_id ORDER BY device_id;
    e := extract(epoch FROM clock_timestamp() - t0) * 1000.0;
    INSERT INTO pp_timing VALUES ('2_native_range_part', e, 'Partition pruning → 1 of 3 partitions');
END $$;

DO $$ DECLARE t0 timestamp; e numeric;
BEGIN
    t0 := clock_timestamp();
    PERFORM device_id, count(*), sum(val)::bigint
    FROM pp_plugin_delta
    WHERE ts >= date_trunc('day', now()) - interval '1 day'
      AND ts <  date_trunc('day', now())
    GROUP BY device_id ORDER BY device_id;
    e := extract(epoch FROM clock_timestamp() - t0) * 1000.0;
    INSERT INTO pp_timing VALUES ('3_timeflux_delta', e, 'Hot delta: plain heap (fast write path)');
END $$;

DO $$ DECLARE t0 timestamp; e numeric;
BEGIN
    t0 := clock_timestamp();
    PERFORM device_id, count(*), sum(val)::bigint
    FROM pp_plugin
    WHERE ts >= date_trunc('day', now()) - interval '1 day'
      AND ts <  date_trunc('day', now())
    GROUP BY device_id ORDER BY device_id;
    e := extract(epoch FROM clock_timestamp() - t0) * 1000.0;
    INSERT INTO pp_timing VALUES ('4_timeflux_unified_view', e, 'UNION ALL: delta (hot) + row_store (pruned)');
END $$;

\echo ============================================
\echo PARTITION PRUNING PERFORMANCE COMPARISON
\echo ============================================
SELECT approach,
       round(elapsed_ms, 3) AS ms,
       scan_model
FROM pp_timing
ORDER BY elapsed_ms;

SELECT 'speedup_vs_plain' AS metric,
       round(
           (SELECT elapsed_ms FROM pp_timing WHERE approach = '1_plain_heap') /
           (SELECT elapsed_ms FROM pp_timing WHERE approach = '4_timeflux_unified_view'), 2
       )::text || 'x' AS value;

\echo ==== [Partition Pruning Demo] END ====

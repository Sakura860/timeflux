\set ON_ERROR_STOP on
\timing on

\echo ==== [TimeFlux Perf Compare] START ====
\echo ==== 0. Load extension and configure modes ====
CREATE EXTENSION IF NOT EXISTS timeflux;
SELECT timeflux_verify() AS extension_status;

SET client_min_messages = notice;
SET timeflux.window_mode = 'kernel_fastpath';
SET timeflux.range_mode = 'pruning_only';

\echo ==== 1. Prepare benchmark tables ====
DROP TABLE IF EXISTS tf_perf_metrics;
DROP TABLE IF EXISTS tf_perf_plain;

CREATE TABLE tf_perf_metrics (
  device_id int,
  ts timestamp,
  val int
);

CREATE TABLE tf_perf_plain (
  device_id int,
  ts timestamp,
  val int
);

-- Default row count is 200k. This gsql build does not support psql's \if,
-- so edit this value directly if you want a larger benchmark.
\set rows 200000

\echo ==== Loading :rows rows into plugin table ====
INSERT INTO tf_perf_metrics
SELECT (g % 256) AS device_id,
       ('2026-01-01 00:00:00'::timestamp + (g || ' seconds')::interval) AS ts,
       (g % 100) AS val
FROM generate_series(1, :rows) AS g;

INSERT INTO tf_perf_plain SELECT * FROM tf_perf_metrics;

ALTER TABLE tf_perf_metrics SET (time_column='ts');

ANALYZE tf_perf_metrics;
ANALYZE tf_perf_plain;

\echo ==== 2. Range query perf: WITH TimeFlux plugin ====
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)
SELECT count(*), sum(val)
FROM tf_perf_metrics
WHERE ts >= '2026-01-01 06:00:00'::timestamp
  AND ts <  '2026-01-02 06:00:00'::timestamp;

\echo ==== 3. Range query perf: WITHOUT TimeFlux plugin ====
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)
SELECT count(*), sum(val)
FROM tf_perf_plain
WHERE ts >= '2026-01-01 06:00:00'::timestamp
  AND ts <  '2026-01-02 06:00:00'::timestamp;

\echo ==== 4. Window query perf: WITH TimeFlux plugin ====
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)
SELECT device_id,
       ts,
       sum(val) OVER (
         PARTITION BY device_id
         ORDER BY ts
         ROWS BETWEEN 16 PRECEDING AND CURRENT ROW
       ) AS rolling_sum,
       count(*) OVER (
         PARTITION BY device_id
         ORDER BY ts
         ROWS BETWEEN 16 PRECEDING AND CURRENT ROW
       ) AS rolling_count
FROM tf_perf_metrics
WHERE ts >= '2026-01-01 06:00:00'::timestamp
  AND ts <  '2026-01-02 06:00:00'::timestamp;

\echo ==== 5. Window query perf: WITHOUT TimeFlux plugin ====
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)
SELECT device_id,
       ts,
       sum(val) OVER (
         PARTITION BY device_id
         ORDER BY ts
         ROWS BETWEEN 16 PRECEDING AND CURRENT ROW
       ) AS rolling_sum,
       count(*) OVER (
         PARTITION BY device_id
         ORDER BY ts
         ROWS BETWEEN 16 PRECEDING AND CURRENT ROW
       ) AS rolling_count
FROM tf_perf_plain
WHERE ts >= '2026-01-01 06:00:00'::timestamp
  AND ts <  '2026-01-02 06:00:00'::timestamp;

\echo ==== 6. Result equivalence checks ====
WITH plugin_range AS (
    SELECT count(*) AS cnt, sum(val) AS total
    FROM tf_perf_metrics
    WHERE ts >= '2026-01-01 06:00:00'::timestamp
      AND ts <  '2026-01-02 06:00:00'::timestamp
),
plain_range AS (
    SELECT count(*) AS cnt, sum(val) AS total
    FROM tf_perf_plain
    WHERE ts >= '2026-01-01 06:00:00'::timestamp
      AND ts <  '2026-01-02 06:00:00'::timestamp
)
SELECT 'range_result_same' AS check_name,
       CASE WHEN plugin_range.cnt = plain_range.cnt
              AND plugin_range.total = plain_range.total
            THEN 'PASS' ELSE 'FAIL' END AS result
FROM plugin_range, plain_range;

WITH plugin_window AS (
    SELECT device_id,
           ts,
           sum(val) OVER (
             PARTITION BY device_id
             ORDER BY ts
             ROWS BETWEEN 16 PRECEDING AND CURRENT ROW
           ) AS rolling_sum,
           count(*) OVER (
             PARTITION BY device_id
             ORDER BY ts
             ROWS BETWEEN 16 PRECEDING AND CURRENT ROW
           ) AS rolling_count
    FROM tf_perf_metrics
    WHERE ts >= '2026-01-01 06:00:00'::timestamp
      AND ts <  '2026-01-02 06:00:00'::timestamp
),
plain_window AS (
    SELECT device_id,
           ts,
           sum(val) OVER (
             PARTITION BY device_id
             ORDER BY ts
             ROWS BETWEEN 16 PRECEDING AND CURRENT ROW
           ) AS rolling_sum,
           count(*) OVER (
             PARTITION BY device_id
             ORDER BY ts
             ROWS BETWEEN 16 PRECEDING AND CURRENT ROW
           ) AS rolling_count
    FROM tf_perf_plain
    WHERE ts >= '2026-01-01 06:00:00'::timestamp
      AND ts <  '2026-01-02 06:00:00'::timestamp
),
delta AS (
    (SELECT * FROM plugin_window EXCEPT SELECT * FROM plain_window)
    UNION ALL
    (SELECT * FROM plain_window EXCEPT SELECT * FROM plugin_window)
)
SELECT 'window_result_same' AS check_name,
       CASE WHEN NOT EXISTS (SELECT 1 FROM delta) THEN 'PASS' ELSE 'FAIL' END AS result;

\echo ==== [TimeFlux Perf Compare] END ====

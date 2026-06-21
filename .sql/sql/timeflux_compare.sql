\set ON_ERROR_STOP on
\timing on

\echo ==== [TimeFlux Compare] START ====
\echo ==== 0. Load extension and configure modes ====
CREATE EXTENSION IF NOT EXISTS timeflux;
SELECT timeflux_verify() AS extension_status;

SET client_min_messages = notice;
SET timeflux.window_mode = 'kernel_fastpath';
SET timeflux.range_mode = 'pruning_only';

\echo ==== 1. Prepare plugin table and plain table ====
DROP TABLE IF EXISTS tf_cmp_metrics;
DROP TABLE IF EXISTS tf_cmp_plain;

CREATE TABLE tf_cmp_metrics (
  device_id int,
  ts timestamp,
  val int
);

CREATE TABLE tf_cmp_plain (
  device_id int,
  ts timestamp,
  val int
);

INSERT INTO tf_cmp_metrics VALUES
  (1, '2026-02-01 00:00:00', 10),
  (1, '2026-02-01 01:00:00', 20),
  (1, '2026-02-01 02:00:00', 30),
  (2, '2026-02-02 00:00:00', 40),
  (2, '2026-02-02 01:00:00', 50),
  (2, '2026-02-03 00:00:00', 60);

INSERT INTO tf_cmp_plain SELECT * FROM tf_cmp_metrics;

-- Only this table is marked as a TimeFlux time-series table.
ALTER TABLE tf_cmp_metrics SET (time_column='ts');

\echo ==== 2. Range query plan: WITH TimeFlux plugin ====
EXPLAIN (COSTS OFF)
SELECT *
FROM tf_cmp_metrics
WHERE ts >= '2026-02-01 00:00:00'::timestamp
  AND ts <  '2026-02-03 00:00:00'::timestamp
ORDER BY device_id, ts;

\echo ==== 3. Range query result: WITH TimeFlux plugin ====
SELECT *
FROM tf_cmp_metrics
WHERE ts >= '2026-02-01 00:00:00'::timestamp
  AND ts <  '2026-02-03 00:00:00'::timestamp
ORDER BY device_id, ts;

\echo ==== 4. Range query plan: WITHOUT TimeFlux plugin ====
EXPLAIN (COSTS OFF)
SELECT *
FROM tf_cmp_plain
WHERE ts >= '2026-02-01 00:00:00'::timestamp
  AND ts <  '2026-02-03 00:00:00'::timestamp
ORDER BY device_id, ts;

\echo ==== 5. Range query result: WITHOUT TimeFlux plugin ====
SELECT *
FROM tf_cmp_plain
WHERE ts >= '2026-02-01 00:00:00'::timestamp
  AND ts <  '2026-02-03 00:00:00'::timestamp
ORDER BY device_id, ts;

\echo ==== 6. Window query plan: WITH TimeFlux plugin ====
EXPLAIN (COSTS OFF)
SELECT device_id,
       ts,
       sum(val) OVER (
         PARTITION BY device_id
         ORDER BY ts
         ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
       ) AS rolling_sum,
       count(*) OVER (
         PARTITION BY device_id
         ORDER BY ts
         ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
       ) AS rolling_count
FROM tf_cmp_metrics
ORDER BY device_id, ts;

\echo ==== 7. Window query result: WITH TimeFlux plugin ====
SELECT device_id,
       ts,
       sum(val) OVER (
         PARTITION BY device_id
         ORDER BY ts
         ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
       ) AS rolling_sum,
       count(*) OVER (
         PARTITION BY device_id
         ORDER BY ts
         ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
       ) AS rolling_count
FROM tf_cmp_metrics
ORDER BY device_id, ts;

\echo ==== 8. Window query plan: WITHOUT TimeFlux plugin ====
EXPLAIN (COSTS OFF)
SELECT device_id,
       ts,
       sum(val) OVER (
         PARTITION BY device_id
         ORDER BY ts
         ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
       ) AS rolling_sum,
       count(*) OVER (
         PARTITION BY device_id
         ORDER BY ts
         ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
       ) AS rolling_count
FROM tf_cmp_plain
ORDER BY device_id, ts;

\echo ==== 9. Window query result: WITHOUT TimeFlux plugin ====
SELECT device_id,
       ts,
       sum(val) OVER (
         PARTITION BY device_id
         ORDER BY ts
         ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
       ) AS rolling_sum,
       count(*) OVER (
         PARTITION BY device_id
         ORDER BY ts
         ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
       ) AS rolling_count
FROM tf_cmp_plain
ORDER BY device_id, ts;

\echo ==== 10. Result equivalence checks ====
WITH plugin_range AS (
    SELECT * FROM tf_cmp_metrics
    WHERE ts >= '2026-02-01 00:00:00'::timestamp
      AND ts <  '2026-02-03 00:00:00'::timestamp
),
plain_range AS (
    SELECT * FROM tf_cmp_plain
    WHERE ts >= '2026-02-01 00:00:00'::timestamp
      AND ts <  '2026-02-03 00:00:00'::timestamp
),
delta AS (
    (SELECT * FROM plugin_range EXCEPT SELECT * FROM plain_range)
    UNION ALL
    (SELECT * FROM plain_range EXCEPT SELECT * FROM plugin_range)
)
SELECT 'range_result_same' AS check_name,
       CASE WHEN NOT EXISTS (SELECT 1 FROM delta) THEN 'PASS' ELSE 'FAIL' END AS result;

WITH plugin_window AS (
    SELECT device_id,
           ts,
           sum(val) OVER (
             PARTITION BY device_id
             ORDER BY ts
             ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
           ) AS rolling_sum,
           count(*) OVER (
             PARTITION BY device_id
             ORDER BY ts
             ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
           ) AS rolling_count
    FROM tf_cmp_metrics
),
plain_window AS (
    SELECT device_id,
           ts,
           sum(val) OVER (
             PARTITION BY device_id
             ORDER BY ts
             ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
           ) AS rolling_sum,
           count(*) OVER (
             PARTITION BY device_id
             ORDER BY ts
             ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
           ) AS rolling_count
    FROM tf_cmp_plain
),
delta AS (
    (SELECT * FROM plugin_window EXCEPT SELECT * FROM plain_window)
    UNION ALL
    (SELECT * FROM plain_window EXCEPT SELECT * FROM plugin_window)
)
SELECT 'window_result_same' AS check_name,
       CASE WHEN NOT EXISTS (SELECT 1 FROM delta) THEN 'PASS' ELSE 'FAIL' END AS result;

\echo ==== [TimeFlux Compare] END ====

\set ON_ERROR_STOP on
\echo ==== [TimeFlux Feature Test] START ====

-- 1) 扩展与函数冒烟
CREATE EXTENSION IF NOT EXISTS timeflux;
SELECT 'verify_loaded' AS test_name,
       CASE WHEN timeflux_verify() = '[TimeFlux] extension loaded'
            THEN 'PASS' ELSE 'FAIL' END AS result;

-- 1.1) 默认模式：无妥协主路径（内核窗口 + 分区裁剪）
SET timeflux.window_mode = 'kernel_fastpath';
SET timeflux.range_mode = 'pruning_only';
SELECT 'window_mode_default' AS test_name,
       CASE WHEN current_setting('timeflux.window_mode') = 'kernel_fastpath'
            THEN 'PASS' ELSE 'FAIL' END AS result;
SELECT 'range_mode_default' AS test_name,
       CASE WHEN current_setting('timeflux.range_mode') = 'pruning_only'
            THEN 'PASS' ELSE 'FAIL' END AS result;

-- 2) 准备测试表数据（含上边界点，便于验证 < upper）
DROP TABLE IF EXISTS tf_metrics;
CREATE TABLE tf_metrics (
  device_id int,
  ts timestamp,
  val int
);

INSERT INTO tf_metrics VALUES
    (1, '2026-02-01 00:00:00', 10),
    (1, '2026-02-01 01:00:00', 20),
    (2, '2026-02-02 00:00:00', 30),
    (2, '2026-02-03 00:00:00', 40);

-- This openGauss build does not support orientation='timeseries'.
-- Use time_column reloption directly, which also enables timeflux_is_timeseries().
ALTER TABLE tf_metrics SET (time_column='ts');

-- 3) 计划检查：TimeRangeScan
\echo ==== EXPLAIN TimeRangeScan ====
EXPLAIN (COSTS OFF)
SELECT *
FROM tf_metrics
WHERE ts >= '2026-02-01 00:00:00'::timestamp
  AND ts <  '2026-02-03 00:00:00'::timestamp;

SELECT 'range_plan_check_note' AS test_name,
       'Inspect EXPLAIN output: supported range query should use TimeFluxTimeRangeScan' AS result;

DELETE FROM plan_table WHERE statement_id = 'tf_range_native_path';
EXPLAIN PLAN SET statement_id='tf_range_native_path' FOR
SELECT *
FROM tf_metrics
WHERE ts >= '2026-02-01 00:00:00'::timestamp
  AND ts <  '2026-02-03 00:00:00'::timestamp;
SELECT 'range_timeflux_scan_used' AS test_name,
       CASE WHEN EXISTS (
            SELECT 1 FROM plan_table
            WHERE statement_id = 'tf_range_native_path'
              AND operation = 'TimeFluxTimeRangeScan'
       )
       THEN 'PASS' ELSE 'FAIL' END AS result;

-- 4) 结果检查：范围过滤语义（应过滤掉 ts='2026-02-03 00:00:00'）
SELECT 'range_row_count' AS test_name,
       CASE WHEN (
            SELECT count(*)
            FROM tf_metrics
            WHERE ts >= '2026-02-01 00:00:00'::timestamp
              AND ts <  '2026-02-03 00:00:00'::timestamp
       ) = 3
       THEN 'PASS' ELSE 'FAIL' END AS result;

SELECT 'range_upper_exclusive' AS test_name,
       CASE WHEN EXISTS (
            SELECT 1
            FROM tf_metrics
            WHERE ts = '2026-02-03 00:00:00'::timestamp
              AND ts >= '2026-02-01 00:00:00'::timestamp
              AND ts <  '2026-02-03 00:00:00'::timestamp
       )
       THEN 'FAIL' ELSE 'PASS' END AS result;

-- 5) 计划检查：TimeWindowAgg
\echo ==== EXPLAIN TimeWindowAgg ====
EXPLAIN (COSTS OFF)
SELECT device_id,
       ts,
       sum(val) OVER (
           PARTITION BY device_id
           ORDER BY ts
           ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
       ) AS rolling_sum
FROM tf_metrics;

SELECT 'window_plan_check_note' AS test_name,
       'Inspect EXPLAIN output: supported window query should use TimeFluxTimeWindowAgg' AS result;

DELETE FROM plan_table WHERE statement_id = 'tf_window_native_path';
EXPLAIN PLAN SET statement_id='tf_window_native_path' FOR
SELECT device_id,
       ts,
       sum(val) OVER (
           PARTITION BY device_id
           ORDER BY ts
           ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
       ) AS rolling_sum
FROM tf_metrics;
SELECT 'window_timeflux_agg_used' AS test_name,
       CASE WHEN EXISTS (
            SELECT 1 FROM plan_table
            WHERE statement_id = 'tf_window_native_path'
              AND operation = 'TimeFluxTimeWindowAgg'
       )
       THEN 'PASS' ELSE 'FAIL' END AS result;

-- 6) 结果检查：窗口聚合正确性
WITH actual AS (
    SELECT device_id, ts,
           sum(val) OVER (
               PARTITION BY device_id
               ORDER BY ts
               ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
           ) AS rolling_sum
    FROM tf_metrics
),
expected AS (
    SELECT * FROM (VALUES
        (1, '2026-02-01 00:00:00'::timestamp, 10::bigint),
        (1, '2026-02-01 01:00:00'::timestamp, 30::bigint),
        (2, '2026-02-02 00:00:00'::timestamp, 30::bigint),
        (2, '2026-02-03 00:00:00'::timestamp, 70::bigint)
    ) AS t(device_id, ts, rolling_sum)
),
delta AS (
    (SELECT * FROM actual EXCEPT SELECT * FROM expected)
    UNION ALL
    (SELECT * FROM expected EXCEPT SELECT * FROM actual)
)
SELECT 'window_result_match' AS test_name,
       CASE WHEN NOT EXISTS (SELECT 1 FROM delta)
            THEN 'PASS' ELSE 'FAIL' END AS result;

-- 7) 扩展覆盖：范围边界与变体
SELECT 'range_only_lower' AS test_name,
       CASE WHEN (
            SELECT count(*)
            FROM tf_metrics
            WHERE ts >= '2026-02-02 00:00:00'::timestamp
       ) = 2
       THEN 'PASS' ELSE 'FAIL' END AS result;

SELECT 'range_only_upper' AS test_name,
       CASE WHEN (
            SELECT count(*)
            FROM tf_metrics
            WHERE ts < '2026-02-02 00:00:00'::timestamp
       ) = 2
       THEN 'PASS' ELSE 'FAIL' END AS result;

SELECT 'range_reverse_operands' AS test_name,
       CASE WHEN (
            SELECT count(*)
            FROM tf_metrics
            WHERE '2026-02-01 00:00:00'::timestamp <= ts
              AND ts < '2026-02-03 00:00:00'::timestamp
       ) = 3
       THEN 'PASS' ELSE 'FAIL' END AS result;

SELECT 'range_strict_bounds' AS test_name,
       CASE WHEN (
            SELECT count(*)
            FROM tf_metrics
            WHERE ts >  '2026-02-01 00:00:00'::timestamp
              AND ts <= '2026-02-03 00:00:00'::timestamp
       ) = 3
       THEN 'PASS' ELSE 'FAIL' END AS result;

-- 8) NULL 与混合谓词
INSERT INTO tf_metrics VALUES (9, NULL, 999);

SELECT 'range_null_ts_not_matched' AS test_name,
       CASE WHEN (
            SELECT count(*)
            FROM tf_metrics
            WHERE ts >= '2026-02-01 00:00:00'::timestamp
              AND ts <  '2026-02-03 00:00:00'::timestamp
       ) = 3
       THEN 'PASS' ELSE 'FAIL' END AS result;

SELECT 'range_with_extra_pred' AS test_name,
       CASE WHEN (
            SELECT count(*)
            FROM tf_metrics
            WHERE ts >= '2026-02-01 00:00:00'::timestamp
              AND ts <  '2026-02-03 00:00:00'::timestamp
              AND device_id = 1
       ) = 2
       THEN 'PASS' ELSE 'FAIL' END AS result;

SELECT 'no_ts_predicate_bypass' AS test_name,
       CASE WHEN (
            SELECT count(*)
            FROM tf_metrics
            WHERE device_id = 2
       ) = 2
       THEN 'PASS' ELSE 'FAIL' END AS result;

-- 9) 非时序表回退行为
DROP TABLE IF EXISTS tf_plain;
CREATE TABLE tf_plain (
  id int,
  ts timestamp,
  val int
);
INSERT INTO tf_plain VALUES
  (1, '2026-02-01 00:00:00', 10),
  (2, '2026-02-02 00:00:00', 20);

\echo ==== EXPLAIN non-timeseries fallback ====
EXPLAIN (COSTS OFF)
SELECT *
FROM tf_plain
WHERE ts >= '2026-02-01 00:00:00'::timestamp
  AND ts <  '2026-02-03 00:00:00'::timestamp;

-- 自动化断言：普通表计划中不应出现 TimeFlux 节点
DELETE FROM plan_table WHERE statement_id = 'tf_plain_non_ts';
EXPLAIN PLAN SET statement_id='tf_plain_non_ts' FOR
SELECT *
FROM tf_plain
WHERE ts >= '2026-02-01 00:00:00'::timestamp
  AND ts <  '2026-02-03 00:00:00'::timestamp;
SELECT 'plain_table_no_timeflux_plan' AS test_name,
       CASE WHEN EXISTS (
            SELECT 1 FROM plan_table
            WHERE statement_id = 'tf_plain_non_ts'
              AND operation = 'TimeFluxTimeRangeScan'
       )
       THEN 'FAIL' ELSE 'PASS' END AS result;

SELECT 'plain_table_result' AS test_name,
       CASE WHEN (
            SELECT count(*)
            FROM tf_plain
            WHERE ts >= '2026-02-01 00:00:00'::timestamp
              AND ts <  '2026-02-03 00:00:00'::timestamp
       ) = 2
       THEN 'PASS' ELSE 'FAIL' END AS result;

-- 10) 窗口聚合变体：UNBOUNDED PRECEDING
WITH actual AS (
    SELECT device_id, ts,
           sum(val) OVER (
               PARTITION BY device_id
               ORDER BY ts
               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
           ) AS rolling_sum
    FROM tf_metrics
    WHERE ts IS NOT NULL
),
expected AS (
    SELECT * FROM (VALUES
        (1, '2026-02-01 00:00:00'::timestamp, 10::bigint),
        (1, '2026-02-01 01:00:00'::timestamp, 30::bigint),
        (2, '2026-02-02 00:00:00'::timestamp, 30::bigint),
        (2, '2026-02-03 00:00:00'::timestamp, 70::bigint)
    ) AS t(device_id, ts, rolling_sum)
),
delta AS (
    (SELECT * FROM actual EXCEPT SELECT * FROM expected)
    UNION ALL
    (SELECT * FROM expected EXCEPT SELECT * FROM actual)
)
SELECT 'window_unbounded_match' AS test_name,
       CASE WHEN NOT EXISTS (SELECT 1 FROM delta)
            THEN 'PASS' ELSE 'FAIL' END AS result;

-- 11) 窗口模式回退验证：wrapper 路径仍可用（灰度回退）
SET timeflux.window_mode = 'wrapper';
SET timeflux.range_mode = 'pruning_only';

WITH actual AS (
    SELECT device_id, ts,
           sum(val) OVER (
               PARTITION BY device_id
               ORDER BY ts
               ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
           ) AS rolling_sum
    FROM tf_metrics
    WHERE ts IS NOT NULL
),
expected AS (
    SELECT * FROM (VALUES
        (1, '2026-02-01 00:00:00'::timestamp, 10::bigint),
        (1, '2026-02-01 01:00:00'::timestamp, 30::bigint),
        (2, '2026-02-02 00:00:00'::timestamp, 30::bigint),
        (2, '2026-02-03 00:00:00'::timestamp, 70::bigint)
    ) AS t(device_id, ts, rolling_sum)
),
delta AS (
    (SELECT * FROM actual EXCEPT SELECT * FROM expected)
    UNION ALL
    (SELECT * FROM expected EXCEPT SELECT * FROM actual)
)
SELECT 'wrapper_mode_window_exec' AS test_name,
       CASE WHEN NOT EXISTS (SELECT 1 FROM delta)
            THEN 'PASS' ELSE 'FAIL' END AS result;

-- 回切主路径，确保后续默认使用无妥协路径
SET timeflux.window_mode = 'kernel_fastpath';
SET timeflux.range_mode = 'pruning_only';

\echo ==== SAMPLE OUTPUT (range query) ====
SELECT *
FROM tf_metrics
WHERE ts >= '2026-02-01 00:00:00'::timestamp
  AND ts <  '2026-02-03 00:00:00'::timestamp
ORDER BY ts;

\echo ==== SAMPLE OUTPUT (window query) ====
SELECT device_id, ts,
       sum(val) OVER (
           PARTITION BY device_id
           ORDER BY ts
           ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
       ) AS rolling_sum
FROM tf_metrics
ORDER BY device_id, ts;

\echo ==== [TimeFlux Feature Test] END ====
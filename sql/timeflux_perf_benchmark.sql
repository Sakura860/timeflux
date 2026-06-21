\set ON_ERROR_STOP on
\timing on

\echo ==== [TimeFlux Perf Benchmark] START ====

CREATE EXTENSION IF NOT EXISTS timeflux;
SELECT timeflux_verify();

DROP TABLE IF EXISTS tf_bench_metrics;
CREATE TABLE tf_bench_metrics (
  device_id int,
  ts timestamp,
  val int
);
ALTER TABLE tf_bench_metrics SET (time_column='ts');

-- 约 100k 行，便于本地快速压测；可按需放大。
INSERT INTO tf_bench_metrics
SELECT (g % 128) AS device_id,
       ('2026-01-01 00:00:00'::timestamp + (g || ' seconds')::interval) AS ts,
       (g % 100) AS val
FROM generate_series(1, 100000) AS g;

ANALYZE tf_bench_metrics;

\echo ---- Case A: wrapper/pruning_only ----
SET timeflux.window_mode = 'wrapper';
SET timeflux.range_mode = 'pruning_only';

EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)
SELECT device_id, ts,
       sum(val) OVER (
         PARTITION BY device_id
         ORDER BY ts
         ROWS BETWEEN 16 PRECEDING AND CURRENT ROW
       ) AS rolling_sum
FROM tf_bench_metrics
WHERE ts >= '2026-01-01 06:00:00'::timestamp
  AND ts <  '2026-01-02 06:00:00'::timestamp;

\echo ---- Case B: kernel_fastpath/pruning_only ----
SET timeflux.window_mode = 'kernel_fastpath';
SET timeflux.range_mode = 'pruning_only';

EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)
SELECT device_id, ts,
       sum(val) OVER (
         PARTITION BY device_id
         ORDER BY ts
         ROWS BETWEEN 16 PRECEDING AND CURRENT ROW
       ) AS rolling_sum
FROM tf_bench_metrics
WHERE ts >= '2026-01-01 06:00:00'::timestamp
  AND ts <  '2026-01-02 06:00:00'::timestamp;

\echo ---- Case C: unbounded frame ----
SET timeflux.window_mode = 'kernel_fastpath';
SET timeflux.range_mode = 'pruning_only';

EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)
SELECT device_id, ts,
       sum(val) OVER (
         PARTITION BY device_id
         ORDER BY ts
         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS rolling_sum
FROM tf_bench_metrics
WHERE ts >= '2026-01-01 00:00:00'::timestamp
  AND ts <  '2026-01-03 00:00:00'::timestamp;

\echo ==== [TimeFlux Perf Benchmark] END ====

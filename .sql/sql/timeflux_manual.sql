\set ON_ERROR_STOP on

CREATE EXTENSION IF NOT EXISTS timeflux;

SELECT timeflux_verify();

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

SELECT timeflux_mark_table('tf_metrics'::regclass, 'ts');

EXPLAIN (COSTS OFF)
SELECT *
FROM tf_metrics
WHERE ts >= '2026-02-01 00:00:00'::timestamp
  AND ts <  '2026-02-03 00:00:00'::timestamp;

SELECT *
FROM tf_metrics
WHERE ts >= '2026-02-01 00:00:00'::timestamp
  AND ts <  '2026-02-03 00:00:00'::timestamp
ORDER BY ts;

EXPLAIN (COSTS OFF)
SELECT device_id,
       ts,
       sum(val) OVER (PARTITION BY device_id ORDER BY ts
                      ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rolling_sum
FROM tf_metrics;

SELECT device_id,
       ts,
       sum(val) OVER (PARTITION BY device_id ORDER BY ts
                      ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rolling_sum
FROM tf_metrics
ORDER BY device_id, ts;
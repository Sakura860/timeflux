# TimeFlux+ End-to-End Benchmark

This directory contains a complete comparison test for the TimeFlux+ task
requirements. It runs the same deterministic, out-of-order IoT sensor workload
through:

1. Native openGauss tables.
2. TimeFlux+ managed storage/write path.
3. TimeFlux+ marked time-series table for query executor fast paths.

The test records performance and asserts that native and plugin results are
identical.

## Run

Build and install the extension first:

```bash
make -C contrib/timeflux
make -C contrib/timeflux install
```

Run against an existing openGauss database:

```bash
cd contrib/timeflux
PGPORT=25632 PGDATABASE=postgres ROWS=20000 DEVICES=128 ./test/run_timeflux_plus_e2e.sh
```

You can also pass port and database positionally:

```bash
./test/run_timeflux_plus_e2e.sh 25632 postgres
```

Logs are written under `contrib/timeflux/test/results/`.

## What It Tests

- Write scheduler: inserts out-of-order sensor rows through the
  `timeflux.write_row()` trigger created by `timeflux.create_timeseries_table()`.
- Storage manager: validates `timeflux.hypertable` and `timeflux.chunk` catalog
  creation and calls `timeflux.lifecycle_tick()`.
- Predictor: calls `tfp.tick()` and `tfp.advise()`.
- Query executor: compares range aggregate and rolling window queries on a
  native table and a `timeflux_mark_table()` marked table, and prints EXPLAIN
  plans for manual TimeRangeScan/TimeWindowAgg inspection.
- MOT coordinator: calls `tfp_mot.status()` as a smoke check. Environments
  without MOT support are reported in `component_checks` instead of hiding the
  condition.

## Output Tables

The SQL creates these tables in schema `tfp_test`:

- `tfp_test.perf_metrics`: native vs plugin elapsed time in milliseconds,
  row counts, result-equality flag, and notes.
- `tfp_test.correctness_checks`: EXCEPT-based row/result differences. Any
  non-zero diff raises an exception.
- `tfp_test.component_checks`: smoke results for catalog, predictor,
  lifecycle, and MOT.

The final log includes:

```sql
SELECT * FROM tfp_test.component_checks ORDER BY component_name;
SELECT * FROM tfp_test.correctness_checks ORDER BY check_name;
SELECT * FROM tfp_test.perf_metrics ORDER BY metric_name;
```

## Correctness Contract

The test fails if any of these are not identical between native and plugin
paths:

- Full written row set.
- Time-range aggregate result.
- Rolling window aggregate result.

The write test sets `timeflux.write_buffer_rows = 1` so no backend-local tail
batch remains unflushed at test end. Query performance is measured separately
on the marked time-series table to exercise TimeFlux+ query planning.

#ifndef TF_PARTITION_H
#define TF_PARTITION_H

#include "postgres.h"
#include "fmgr.h"

/*
 * tf_partition -- two-tier partition DDL generation, dynamic ADD PARTITION,
 * and write routing.
 *
 * Phase 1: CREATE TABLE with RANGE(time)+HASH(device) partition + initial
 *           partitions + data migration + view replacement.
 * Phase 2: dynamic partition ADD + route_target real implementation.
 */

/* SQL-callable: SELECT timeflux.route_target(view, ts, device); */
extern "C" Datum timeflux_route_target(PG_FUNCTION_ARGS);

/*
 * Build the column-definition list for a source table by querying pg_catalog.
 * Returns a palloc'd string like "col1 int NOT NULL, col2 text NOT NULL, ..."
 * suitable for pasting into a CREATE TABLE statement.
 * Caller must pfree().
 */
extern char *tf_build_column_defs(Oid source_relid);

/*
 * Create the row-store backing table with two-tier partitioning.
 */
extern Oid tf_create_row_backing_table(
    const char *schema_name,
    const char *table_name,
    Oid         source_relid,
    const char *time_col,
    const char *device_col,
    int         num_hash_parts,
    const char *initial_partition_start,
    int         num_initial_partitions);

/*
 * Add a single day-partition (with hash subpartitions) to a range-hash
 * partitioned table. Returns true on success.
 */
extern bool tf_add_range_partition(
    const char *schema_name,
    const char *table_name,
    const char *partition_name,
    const char *values_less_than,
    int         num_hash_parts);

/*
 * Move all rows from one table to another.
 * Returns the number of rows moved.
 */
extern int64 tf_migrate_data(
    const char *src_schema, const char *src_table,
    const char *dst_schema, const char *dst_table);

/*
 * Generate a partition name like "p_20260608" from a boundary date string
 * (format: "YYYY-MM-DD HH24:MI:SS+00").
 */
extern void tf_gen_partition_name(const char *boundary_date, char *out, size_t out_sz);

/*
 * Drop a table and create a view with the same name.
 */
extern bool tf_replace_table_with_view(
    const char *schema_name,
    const char *table_name,
    const char *row_backing_schema,
    const char *row_backing_table);

/* ------------------------------------------------------------------
 * Phase 2: routing & dynamic partition management
 * ------------------------------------------------------------------ */

/*
 * Result of tf_route_row: the target range partition and hash subpartition
 * index for a given (hypertable, timestamp, device) tuple.
 */
struct TfRouteTarget {
    char range_partition[NAMEDATALEN];   /* e.g. "p_20260608" */
    int  subpartition_index;             /* 0 .. num_hash_parts-1 */
};

/*
 * Compute the target (range_partition, subpartition_index) for a row.
 *
 *   schema_name / view_name : identify the hypertable in the catalog.
 *   ts_literal  : timestamptz literal, e.g. '2026-06-08 00:00:00+00'
 *   device_val  : device column value as text (stringified int or text)
 *
 * Uses openGauss's built-in hashtext() via SPI for the hash computation.
 * Returns true on success, filling *result.
 */
extern bool tf_route_row(
    const char *schema_name,
    const char *view_name,
    const char *ts_literal,
    const char *device_val,
    TfRouteTarget *result);

/*
 * Ensure the hypertable has partitions covering at least `ahead_count` days
 * into the future from `reference_ts` (timestamptz literal).
 *
 * Creates any missing daily partitions (each with num_hash_parts subpartitions)
 * via ALTER TABLE ADD PARTITION.
 *
 * Returns the number of partitions created.
 */
extern int tf_ensure_future_partitions(
    const char *schema_name,
    const char *table_name,
    int         num_hash_parts,
    const char *reference_ts,
    int         ahead_count);

#endif /* TF_PARTITION_H */

#ifndef TF_CATALOG_H
#define TF_CATALOG_H

#include "postgres.h"
#include "fmgr.h"

/*
 * tf_catalog -- read/write the timeflux.* metadata catalog via SPI.
 *
 * Phase 0: row-count helpers + SQL-callable self-check.
 * Phase 1: register/lookup hypertable + chunk rows.
 */

extern int64 tf_count_hypertables(void);
extern int64 tf_count_chunks(void);

/* SQL-callable: SELECT timeflux.catalog_selfcheck(); */
extern "C" Datum timeflux_catalog_selfcheck(PG_FUNCTION_ARGS);

/*
 * Register a new hypertable in timeflux.hypertable.
 * Returns the assigned hypertable.id (serial).
 *
 * col_relid may be InvalidOid (0) when the column-store backing table
 * hasn't been created yet (lazy creation in Phase 4).
 */
extern int32 tf_register_hypertable(
    const char *schema_name,
    const char *view_name,
    Oid         row_relid,
    Oid         col_relid,
    const char *time_column,
    const char *device_column,
    const char *chunk_interval,
    int         num_hash_parts,
    int         hot_days,
    int         warm_days,
    int         cold_days,
    const char *cold_codec);

/*
 * Lookup a hypertable by view name.  Returns true and fills *result Oids
 * on success; false if not found.  Pass NULL for any field you don't need.
 */
struct TfHypertableRow {
    int32  id;
    char   schema_name[NAMEDATALEN];
    char   view_name[NAMEDATALEN];
    Oid    row_relid;
    Oid    col_relid;
    char   time_column[NAMEDATALEN];
    char   device_column[NAMEDATALEN];
    int    num_hash_parts;
    int    hot_days;
    int    warm_days;
    int    cold_days;
    char   cold_codec[NAMEDATALEN];
};

extern bool tf_get_hypertable_by_view(
    const char *schema_name,
    const char *view_name,
    TfHypertableRow *result);

/*
 * Register a chunk (time partition) in timeflux.chunk.
 * Returns the assigned chunk.id (serial).
 */
extern int32 tf_register_chunk(
    int32       hypertable_id,
    const char *partition_name,
    const char *range_start,   /* timestamptz literal, e.g. '2026-06-08 00:00:00+00' */
    const char *range_end,
    const char *tier,           /* 'hot' | 'warm' | 'cold' */
    const char *orientation,    /* 'row' | 'column' */
    bool        is_readonly,
    bool        mot_mirrored);

#endif /* TF_CATALOG_H */

/*
 * tf_catalog.cpp -- TimeFlux+ metadata-catalog access (SPI).
 *
 * Phase 0: minimal SPI helpers + a self-check function.
 * Phase 1: register/lookup hypertable and chunk rows.
 */
#include "timeflux.h"
#include "tf_catalog.h"

#include "executor/spi.h"
#include "utils/builtins.h"

/*
 * Execute a simple utility (DDL) statement via SPI.
 */
static void tf_spi_exec_ddl(const char *stmt)
{
    int rc;

    rc = SPI_connect();
    if (rc != SPI_OK_CONNECT)
        ereport(ERROR,
                (errmsg("timeflux: SPI_connect failed (rc=%d) for DDL: %s", rc, stmt)));

    rc = SPI_execute(stmt, false /* read_only */, 0);
    if (rc < 0) {
        SPI_finish();
        ereport(ERROR,
                (errmsg("timeflux: SPI_execute DDL failed (rc=%d) for: %s", rc, stmt)));
    }
    SPI_finish();
}

/*
 * Execute an INSERT...RETURNING id via SPI and return the id as int32.
 * `stmt` must be a complete SQL string with properly quoted values.
 */
static int32 tf_spi_insert_returning_int32(const char *stmt)
{
    int rc;
    int32 result = 0;

    rc = SPI_connect();
    if (rc != SPI_OK_CONNECT)
        ereport(ERROR,
                (errmsg("timeflux: SPI_connect failed (rc=%d)", rc)));

    rc = SPI_execute(stmt, false /* read_only */, 0);
    if (rc != SPI_OK_INSERT && rc != SPI_OK_INSERT_RETURNING &&
        rc != SPI_OK_UTILITY) {
        SPI_finish();
        ereport(ERROR,
                (errmsg("timeflux: INSERT...RETURNING failed (rc=%d) for: %s", rc, stmt)));
    }

    /* SPI_OK_INSERT / SPI_OK_INSERT_RETURNING / SPI_OK_UTILITY:
     * the RETURNING row is available through SPI_tuptable. */
    if (SPI_processed > 0 && SPI_tuptable != NULL) {
        bool  isnull = true;
        Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
        if (!isnull)
            result = DatumGetInt32(d);
    }

    SPI_finish();
    return result;
}

/*
 * Count rows in a table via SPI.
 */
static int64 tf_count_rows_in(const char *qualified_table)
{
    int64 result = 0;
    char  query[128];
    int   rc;

    rc = SPI_connect();
    if (rc != SPI_OK_CONNECT)
        ereport(ERROR,
                (errmsg("timeflux: SPI_connect failed (rc=%d)", rc)));

    (void) snprintf(query, sizeof(query), "SELECT count(*) FROM %s", qualified_table);

    rc = SPI_execute(query, true /* read_only */, 0);
    if (rc == SPI_OK_SELECT && SPI_processed == 1) {
        bool  isnull = true;
        Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
        if (!isnull)
            result = DatumGetInt64(d);
    }

    SPI_finish();
    return result;
}

/* ---------------------------------------------------------------- */

int64 tf_count_hypertables(void)
{
    return tf_count_rows_in(TIMEFLUX_SCHEMA ".hypertable");
}

int64 tf_count_chunks(void)
{
    return tf_count_rows_in(TIMEFLUX_SCHEMA ".chunk");
}

/* ----------------------------------------------------------------
 * Phase 1 catalog CRUD — plain SPI_execute with formatted SQL.
 * All values originate from trusted internal sources (catalog names,
 * function arguments already validated), so SQL injection is not a
 * concern.
 * ---------------------------------------------------------------- */

int32 tf_register_hypertable(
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
    const char *cold_codec)
{
    char query[1024];

    if (OidIsValid(col_relid))
        snprintf(query, sizeof(query),
            "INSERT INTO " TIMEFLUX_SCHEMA ".hypertable "
            "(schema_name, view_name, row_relid, col_relid, "
            " time_column, device_column, chunk_interval, num_hash_parts, "
            " hot_days, warm_days, cold_days, cold_codec) "
            "VALUES ('%s', '%s', %u, %u, '%s', '%s', '%s'::interval, %d, %d, %d, %d, '%s') "
            "RETURNING id",
            schema_name, view_name, row_relid, col_relid,
            time_column, device_column, chunk_interval,
            num_hash_parts, hot_days, warm_days, cold_days,
            cold_codec);
    else
        snprintf(query, sizeof(query),
            "INSERT INTO " TIMEFLUX_SCHEMA ".hypertable "
            "(schema_name, view_name, row_relid, col_relid, "
            " time_column, device_column, chunk_interval, num_hash_parts, "
            " hot_days, warm_days, cold_days, cold_codec) "
            "VALUES ('%s', '%s', %u, NULL, '%s', '%s', '%s'::interval, %d, %d, %d, %d, '%s') "
            "RETURNING id",
            schema_name, view_name, row_relid,
            time_column, device_column, chunk_interval,
            num_hash_parts, hot_days, warm_days, cold_days,
            cold_codec);

    return tf_spi_insert_returning_int32(query);
}

bool tf_get_hypertable_by_view(
    const char *schema_name,
    const char *view_name,
    TfHypertableRow *result)
{
    int  rc;
    bool found = false;
    char query[512];

    rc = SPI_connect();
    if (rc != SPI_OK_CONNECT)
        ereport(ERROR,
                (errmsg("timeflux: SPI_connect failed (rc=%d)", rc)));

    snprintf(query, sizeof(query),
        "SELECT id, schema_name, view_name, row_relid, col_relid, "
        "time_column, device_column, num_hash_parts, "
        "hot_days, warm_days, cold_days, cold_codec "
        "FROM " TIMEFLUX_SCHEMA ".hypertable "
        "WHERE schema_name = '%s' AND view_name = '%s'",
        schema_name, view_name);

    rc = SPI_execute(query, true /* read_only */, 0);
    if (rc != SPI_OK_SELECT) {
        SPI_finish();
        ereport(ERROR,
                (errmsg("timeflux: SPI_execute SELECT failed (rc=%d)", rc)));
    }

    if (SPI_processed > 0 && result != NULL) {
        bool  isnull = false;

        Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
        result->id = isnull ? 0 : DatumGetInt32(d);

        char *s = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2);
        if (s) { strlcpy(result->schema_name, s, NAMEDATALEN); pfree(s); }

        s = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 3);
        if (s) { strlcpy(result->view_name, s, NAMEDATALEN); pfree(s); }

        d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 4, &isnull);
        result->row_relid = isnull ? InvalidOid : DatumGetObjectId(d);

        d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 5, &isnull);
        result->col_relid = isnull ? InvalidOid : DatumGetObjectId(d);

        s = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 6);
        if (s) { strlcpy(result->time_column, s, NAMEDATALEN); pfree(s); }

        s = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 7);
        if (s) { strlcpy(result->device_column, s, NAMEDATALEN); pfree(s); }

        d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 8, &isnull);
        result->num_hash_parts = isnull ? 0 : DatumGetInt32(d);

        d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 9, &isnull);
        result->hot_days = isnull ? 0 : DatumGetInt32(d);

        d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 10, &isnull);
        result->warm_days = isnull ? 0 : DatumGetInt32(d);

        d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 11, &isnull);
        result->cold_days = isnull ? 0 : DatumGetInt32(d);

        s = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 12);
        if (s) { strlcpy(result->cold_codec, s, NAMEDATALEN); pfree(s); }

        found = true;
    }

    SPI_finish();
    return found;
}

int32 tf_register_chunk(
    int32       hypertable_id,
    const char *partition_name,
    const char *range_start,
    const char *range_end,
    const char *tier,
    const char *orientation,
    bool        is_readonly,
    bool        mot_mirrored)
{
    char query[768];

    snprintf(query, sizeof(query),
        "INSERT INTO " TIMEFLUX_SCHEMA ".chunk "
        "(hypertable_id, partition_name, range_start, range_end, "
        " tier, orientation, is_readonly, mot_mirrored) "
        "VALUES (%d, '%s', '%s'::timestamptz, '%s'::timestamptz, "
        " '%s', '%s', %s, %s) "
        "RETURNING id",
        hypertable_id, partition_name, range_start, range_end,
        tier, orientation,
        is_readonly ? "true" : "false",
        mot_mirrored ? "true" : "false");

    return tf_spi_insert_returning_int32(query);
}

extern "C" Datum timeflux_catalog_selfcheck(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(timeflux_catalog_selfcheck);

/*
 * timeflux.catalog_selfcheck() -> text
 * Proves the .so can reach the catalog via SPI and reports current row counts.
 */
Datum timeflux_catalog_selfcheck(PG_FUNCTION_ARGS)
{
    int64 n_hyper = tf_count_hypertables();
    int64 n_chunk = tf_count_chunks();
    char  msg[160];

    (void) snprintf(msg, sizeof(msg),
        "[timeflux] catalog OK via SPI: hypertables=" INT64_FORMAT ", chunks=" INT64_FORMAT,
        n_hyper, n_chunk);

    PG_RETURN_TEXT_P(cstring_to_text(msg));
}

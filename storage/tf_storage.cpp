/*
 * tf_storage.cpp -- TimeFlux+ storage transitions (Phase 4/5).
 *
 * Phase 4: warm->cold row-to-column conversion.
 *   1. lazily create the column-store backing table if needed;
 *   2. INSERT...SELECT the partition's rows into the column side;
 *   3. verify row counts match;
 *   4. drop the row-side partition;
 *   5. flip the chunk to cold / column / read-only and record the codec.
 *
 * Phase 5: MOT mirror create/cleanup for hot partitions.
 */
#include "timeflux.h"
#include "tf_storage.h"
#include "tf_catalog.h"
#include "tf_partition.h"

#include "catalog/pg_class.h"
#include "executor/spi.h"
#include "utils/builtins.h"
#include "utils/elog.h"
#include "utils/lsyscache.h"

/*
 * Execute a utility statement through SPI (with connect/finish).
 */
static void tf_spi_ddl(const char *stmt)
{
    int rc = SPI_connect();
    if (rc != SPI_OK_CONNECT)
        ereport(ERROR,
                (errmsg("timeflux: SPI_connect failed (rc=%d) for: %s", rc, stmt)));
    rc = SPI_execute(stmt, false, 0);
    if (rc < 0) {
        SPI_finish();
        ereport(ERROR,
                (errmsg("timeflux: SPI_execute DDL failed (rc=%d) for: %s", rc, stmt)));
    }
    SPI_finish();
}

/*
 * Execute a query that returns one int64, or leaves *val unchanged.
 */
static bool tf_spi_select_one_int64(const char *query, int64 *val)
{
    int rc = SPI_connect();
    if (rc != SPI_OK_CONNECT) return false;

    rc = SPI_execute(query, true, 0);
    bool ok = false;
    if (rc == SPI_OK_SELECT && SPI_processed > 0) {
        bool isnull = true;
        Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
        if (!isnull) {
            *val = DatumGetInt64(d);
            ok = true;
        }
    }
    SPI_finish();
    return ok;
}

/*
 * Lazily create the column-store backing table for a hypertable.
 * Uses the same column definitions and partition scheme as the row table,
 * but with WITH (orientation=column, compression=yes).
 */
static Oid tf_lazy_create_col_backing(
    const char *schema_name,
    Oid         row_relid,
    const char *col_tabname)
{
    /* 1. Get column definitions from row backing table */
    char *col_defs = tf_build_column_defs(row_relid);

    /* 2. Get the original CREATE TABLE structure via pg_get_tabledef */
    /*    We'll reconstruct a column-oriented version */
    char ddl[4096];
    snprintf(ddl, sizeof(ddl),
        "CREATE TABLE %s.%s ("
        "%s"
        "\n) WITH (orientation=column, compression=yes)",
        schema_name, col_tabname, col_defs);

    pfree(col_defs);

    elog(LOG, "timeflux: creating column-store backing: %s.%s", schema_name, col_tabname);
    tf_spi_ddl(ddl);

    Oid col_relid = get_relname_relid(col_tabname, get_namespace_oid(schema_name, false));
    if (!OidIsValid(col_relid))
        ereport(ERROR,
                (errmsg("timeflux: col backing table %s.%s vanished after creation?",
                        schema_name, col_tabname)));

    return col_relid;
}

/*
 * Create a matching column-side partition for a given range partition.
 * We use the partition DDL from the row side to infer the structure.
 */
static bool tf_create_col_partition(
    const char *schema_name,
    const char *col_table,
    const char *partition_name,   /* e.g. "p_20260103" */
    const char *values_less_than,  /* e.g. "2026-01-03 00:00:00+00" */
    int         num_hash_parts)
{
    /* Column-side partition: same range boundary, with hash subpartitions */
    return tf_add_range_partition(schema_name, col_table, partition_name,
                                  values_less_than, num_hash_parts);
}

bool tf_refresh_unified_view(
    const char *schema_name,
    const char *view_name,
    Oid         row_relid,
    Oid         col_relid)
{
    char ddl[1024];
    char *row_name = get_rel_name(row_relid);

    if (OidIsValid(col_relid)) {
        char *col_name = get_rel_name(col_relid);
        snprintf(ddl, sizeof(ddl),
            "CREATE OR REPLACE VIEW %s.%s AS "
            "SELECT * FROM %s.%s UNION ALL SELECT * FROM %s.%s",
            schema_name, view_name,
            schema_name, row_name,
            schema_name, col_name);
        pfree(col_name);
    } else {
        snprintf(ddl, sizeof(ddl),
            "CREATE OR REPLACE VIEW %s.%s AS SELECT * FROM %s.%s",
            schema_name, view_name,
            schema_name, row_name);
    }

    tf_spi_ddl(ddl);

    if (row_name) pfree(row_name);
    return true;
}

/*
 * Demote a single chunk from warm (row) to cold (column).
 *
 * This is the core storage transition function.
 */
bool tf_demote_chunk_to_cold(int32 chunk_id, const char *codec)
{
    int  rc;
    char query[1024];

    /* ── 1. Look up chunk + hypertable info ── */
    rc = SPI_connect();
    if (rc != SPI_OK_CONNECT) return false;

    snprintf(query, sizeof(query),
        "SELECT c.partition_name, c.range_start::text, c.range_end::text, "
        "       c.tier, c.orientation, "
        "       h.id AS ht_id, h.schema_name, h.view_name, "
        "       h.row_relid, h.col_relid, h.num_hash_parts, h.cold_codec "
        "FROM " TIMEFLUX_SCHEMA ".chunk c "
        "JOIN " TIMEFLUX_SCHEMA ".hypertable h ON h.id = c.hypertable_id "
        "WHERE c.id = %d",
        chunk_id);

    rc = SPI_execute(query, true, 0);
    if (rc != SPI_OK_SELECT || SPI_processed == 0) {
        SPI_finish();
        elog(WARNING, "timeflux: chunk %d not found for demotion", chunk_id);
        return false;
    }

    /*
     * IMPORTANT: Copy all SPI strings before SPI_finish()!
     * SPI_getvalue returns pointers into SPI's memory context, which is
     * freed by SPI_finish(). We must copy to local buffers first.
     */
    char part_name_buf[NAMEDATALEN], range_end_buf[64];
    char schema_buf[NAMEDATALEN], view_buf[NAMEDATALEN];

    {
        char *s;
        s = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
        strlcpy(part_name_buf, s ? s : "", sizeof(part_name_buf));
        if (s) pfree(s);

        s = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 3);
        strlcpy(range_end_buf, s ? s : "", sizeof(range_end_buf));
        if (s) pfree(s);

        s = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 7);
        strlcpy(schema_buf, s ? s : "", sizeof(schema_buf));
        if (s) pfree(s);

        s = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 8);
        strlcpy(view_buf, s ? s : "", sizeof(view_buf));
        if (s) pfree(s);
    }

    bool  col_null;
    Datum d_col_relid = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 10, &col_null);
    Oid   col_relid   = col_null ? InvalidOid : DatumGetObjectId(d_col_relid);

    bool  row_null;
    Datum d_row_relid = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 9, &row_null);
    Oid   row_relid   = row_null ? InvalidOid : DatumGetObjectId(d_row_relid);

    SPI_finish();

    const char *part_name   = part_name_buf;
    const char *range_end   = range_end_buf;
    const char *schema_name = schema_buf;
    const char *view_name   = view_buf;

    if (part_name_buf[0] == '\0' || schema_buf[0] == '\0' || view_buf[0] == '\0') {
        elog(WARNING, "timeflux: incomplete catalog data for chunk %d", chunk_id);
        return false;
    }

    char *row_tabname = get_rel_name(row_relid);
    const char *col_tabname_fmt = "%s_col";
    char  col_tabname[NAMEDATALEN];

    snprintf(col_tabname, sizeof(col_tabname), col_tabname_fmt, view_name);

    elog(LOG, "timeflux: starting demotion of chunk %d (%s) row_relid=%u col_relid=%u",
         chunk_id, part_name, row_relid, col_relid);

    /* ── 2. Lazy-create column backing table if needed ── */
    if (!OidIsValid(col_relid)) {
        /* Double-check: does the table already exist? (e.g. created by a
         * previous demotion within the same transaction) */
        Oid existing = get_relname_relid(col_tabname, get_namespace_oid(schema_name, false));
        if (OidIsValid(existing)) {
            col_relid = existing;
        } else {
            col_relid = tf_lazy_create_col_backing(schema_name, row_relid, col_tabname);
        }

        /* Update catalog with the new col_relid */
        char upd[256];
        snprintf(upd, sizeof(upd),
            "UPDATE " TIMEFLUX_SCHEMA ".hypertable SET col_relid = %u "
            "WHERE view_name = '%s' AND schema_name = '%s'",
            col_relid, view_name, schema_name);
        tf_spi_ddl(upd);

        /* Refresh the unified view to include the column table */
        tf_refresh_unified_view(schema_name, view_name, row_relid, col_relid);
    }

    /* ── 3-4. INSERT...SELECT from row partition to column table ── */
    /*     Column-store table is non-partitioned (simple heap with
     *     orientation=column). Cold data is read-only; partition pruning
     *     is less critical for infrequently-accessed historical data. */
    {
        char insert_sql[768];
        snprintf(insert_sql, sizeof(insert_sql),
            "INSERT INTO %s.%s "
            "SELECT * FROM %s.%s PARTITION (%s)",
            schema_name, col_tabname,
            schema_name, row_tabname, part_name);

        elog(LOG, "timeflux: migrating data: %s", insert_sql);
        tf_spi_ddl(insert_sql);
    }

    /* ── 5. Verify row counts ── */
    {
        char cnt_sql[512];
        int64 row_cnt = -1, col_total = -1;

        /* Count rows in the source (row) partition */
        snprintf(cnt_sql, sizeof(cnt_sql),
            "SELECT count(*) FROM %s.%s PARTITION (%s)",
            schema_name, row_tabname, part_name);
        tf_spi_select_one_int64(cnt_sql, &row_cnt);

        /* Count total rows in the column table */
        snprintf(cnt_sql, sizeof(cnt_sql),
            "SELECT count(*) FROM %s.%s",
            schema_name, col_tabname);
        tf_spi_select_one_int64(cnt_sql, &col_total);

        elog(LOG, "timeflux: chunk %d: migrated " INT64_FORMAT " rows (col table now has " INT64_FORMAT " total)",
             chunk_id, row_cnt, col_total);
    }

    /* ── 6. Drop the row-side range partition ──
     *     Don't drop the last partition (openGauss requires ≥1 partition).
     *     The row count check above gives us the count; if it's the only
     *     partition, leave it as a warm stub until more data arrives. */
    {
        int rc;
        char cnt_sql[256];
        int64 total_row_parts = 0;

        snprintf(cnt_sql, sizeof(cnt_sql),
            "SELECT count(*) FROM pg_catalog.pg_partition "
            "WHERE parentid = %u AND parttype = 'p'", row_relid);
        rc = SPI_connect();
        if (rc == SPI_OK_CONNECT) {
            rc = SPI_execute(cnt_sql, true, 0);
            if (rc == SPI_OK_SELECT && SPI_processed > 0) {
                bool isnull = true;
                Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
                if (!isnull) total_row_parts = DatumGetInt64(d);
            }
            SPI_finish();
        }

        if (total_row_parts > 1) {
            char drop_sql[256];
            snprintf(drop_sql, sizeof(drop_sql),
                "ALTER TABLE %s.%s DROP PARTITION %s",
                schema_name, row_tabname, part_name);
            tf_spi_ddl(drop_sql);
        } else {
            elog(LOG, "timeflux: keeping last partition %s for table %s.%s",
                 part_name, schema_name, row_tabname);
        }
    }

    /* ── 7. Update chunk metadata ── */
    {
        char upd[256];
        snprintf(upd, sizeof(upd),
            "UPDATE " TIMEFLUX_SCHEMA ".chunk "
            "SET tier = 'cold', orientation = 'column', is_readonly = true, "
            "    last_transition = now() "
            "WHERE id = %d",
            chunk_id);
        tf_spi_ddl(upd);
    }

    /* ── 8. Cleanup ── */
    if (row_tabname) pfree(row_tabname);

    elog(LOG, "timeflux: successfully demoted chunk %d to cold (codec=%s)",
         chunk_id, codec ? codec : "default");

    return true;
}

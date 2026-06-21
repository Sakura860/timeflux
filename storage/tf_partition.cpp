/*
 * tf_partition.cpp -- TimeFlux+ partitioning & routing.
 *
 * Phase 1: CREATE TABLE with RANGE(time)+HASH(device) two-tier partitioning,
 *          data migration, and view replacement.
 * Phase 2: dynamic partition ADD + route_target real implementation.
 */
#include "timeflux.h"
#include "tf_partition.h"
#include "tf_catalog.h"

#include "executor/spi.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"

/* ---------- internal helpers ---------- */

/*
 * Execute a utility (DDL) statement through SPI.
 * read_only=false signals this is a DDL/DML.
 */
static void tf_spi_exec_utility(const char *stmt)
{
    int rc;

    rc = SPI_connect();
    if (rc != SPI_OK_CONNECT)
        ereport(ERROR,
                (errmsg("timeflux: SPI_connect failed (rc=%d) for: %s", rc, stmt)));

    rc = SPI_execute(stmt, false /* read_only */, 0);
    if (rc < 0)
    {
        SPI_finish();
        ereport(ERROR,
                (errmsg("timeflux: SPI_execute(utility) failed (rc=%d) for: %s", rc, stmt)));
    }
    SPI_finish();
}

/*
 * Append a column definition line to buf.
 * Formats: "colname type [NOT NULL]"  (no DEFAULT for simplicity).
 */
static void tf_append_column_def(StringInfo buf, const char *colname,
                                 const char *coltype, bool attnotnull)
{
    if (buf->len > 0)
        appendStringInfoChar(buf, ',');
    appendStringInfoChar(buf, '\n');
    /* quote identifiers that need it */
    appendStringInfo(buf, "    %s %s", colname, coltype);
    if (attnotnull)
        appendStringInfoString(buf, " NOT NULL");
}

/*
 * Compute a partition boundary string by adding `day_offset` days to `start_date`.
 * `start_date` format: "YYYY-MM-DD HH24:MI:SS+00"
 * Uses SPI to compute via SQL to get correct timezone/DST handling.
 */
static void tf_compute_boundary(const char *start_date, int day_offset,
                                char *out, size_t out_sz)
{
    int  rc;
    char query[256];

    rc = SPI_connect();
    if (rc != SPI_OK_CONNECT) {
        /* Degrade gracefully */
        snprintf(out, out_sz, "%s", start_date);
        return;
    }

    snprintf(query, sizeof(query),
        "SELECT to_char(('%s'::timestamptz + interval '%d days') AT TIME ZONE 'UTC', "
        "'YYYY-MM-DD HH24:MI:SS+00')",
        start_date, day_offset);

    rc = SPI_execute(query, true /* read_only */, 0);
    if (rc == SPI_OK_SELECT && SPI_processed > 0) {
        char *s = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
        if (s && s[0] != '\0')
            strlcpy(out, s, out_sz);
        else
            snprintf(out, out_sz, "%s", start_date);
        if (s) pfree(s);
    } else {
        snprintf(out, out_sz, "%s", start_date);
    }

    SPI_finish();
}

/*
 * Generate a partition name like "p_20260608" from a boundary date string.
 */
void tf_gen_partition_name(const char *boundary_date, char *out, size_t out_sz)
{
    /*
     * boundary_date is an ISO-8601 timestamptz literal, e.g.
     * "2026-01-02T00:00:00+00" or "2026-01-02 00:00:00+00".
     * Extract the date part (first 10 chars: YYYY-MM-DD) and strip dashes
     * to produce a compact partition name like "p_20260102".
     */
    char buf[16];
    int  di = 0;

    for (int si = 0; boundary_date[si] != '\0' && si < 10 && di < 15; si++) {
        char c = boundary_date[si];
        if (c >= '0' && c <= '9')
            buf[di++] = c;
    }
    buf[di] = '\0';

    snprintf(out, out_sz, "p_%s", buf);
}

/* ---------- public API ---------- */

char *tf_build_column_defs(Oid source_relid)
{
    int       rc;
    StringInfoData buf;
    initStringInfo(&buf);

    rc = SPI_connect();
    if (rc != SPI_OK_CONNECT)
        ereport(ERROR,
                (errmsg("timeflux: SPI_connect failed (rc=%d)", rc)));

    char query[256];
    snprintf(query, sizeof(query),
        "SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod), "
        "a.attnotnull "
        "FROM pg_catalog.pg_attribute a "
        "WHERE a.attrelid = %u "
        "  AND a.attnum > 0 "
        "  AND NOT a.attisdropped "
        "ORDER BY a.attnum",
        source_relid);

    rc = SPI_execute(query, true /* read_only */, 0);
    if (rc != SPI_OK_SELECT) {
        SPI_finish();
        pfree(buf.data);
        ereport(ERROR,
                (errmsg("timeflux: cannot read column definitions for relation OID %u", source_relid)));
    }

    for (int i = 0; i < SPI_processed; i++) {
        char *colname, *coltype;
        bool  attnotnull;

        colname = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1);
        coltype = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 2);

        {
            bool  isnull = true;
            Datum d = SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 3, &isnull);
            attnotnull = (!isnull && DatumGetBool(d));
        }

        if (colname && coltype) {
            tf_append_column_def(&buf, colname, coltype, attnotnull);
        }

        if (colname) pfree(colname);
        if (coltype) pfree(coltype);
    }

    SPI_finish();

    if (buf.len == 0) {
        pfree(buf.data);
        ereport(ERROR,
                (errmsg("timeflux: source table (OID %u) has no columns", source_relid)));
    }

    return buf.data;
}

Oid tf_create_row_backing_table(
    const char *schema_name,
    const char *table_name,
    Oid         source_relid,
    const char *time_col,
    const char *device_col,
    int         num_hash_parts,
    const char *initial_partition_start,
    int         num_initial_partitions)
{
    char *col_defs;
    StringInfoData ddl;
    int  rc;

    /* 1. Get column definitions from source table */
    col_defs = tf_build_column_defs(source_relid);

    /*
     * 2. Build the CREATE TABLE statement.
     *    openGauss syntax for RANGE+HASH two-tier partitioning:
     *      PARTITION BY RANGE(col) SUBPARTITION BY HASH(col)
     *      (
     *          PARTITION p0 VALUES LESS THAN (...)
     *          (
     *              SUBPARTITION p0_sp0,
     *              SUBPARTITION p0_sp1,
     *              ...
     *          ),
     *          PARTITION p1 VALUES LESS THAN (...)
     *          (
     *              SUBPARTITION p1_sp0,
     *              ...
     *          )
     *      )
     */
    StringInfoData range_parts;
    initStringInfo(&range_parts);

    for (int i = 0; i < num_initial_partitions; i++) {
        char boundary[64];
        char part_name[32];

        tf_compute_boundary(initial_partition_start, i + 1, boundary, sizeof(boundary));
        tf_gen_partition_name(boundary, part_name, sizeof(part_name));

        if (i > 0)
            appendStringInfoChar(&range_parts, ',');
        appendStringInfo(&range_parts,
            "\n    PARTITION %s VALUES LESS THAN ('%s')",
            part_name, boundary);

        /* Add subpartition list for this range partition */
        appendStringInfoString(&range_parts, "\n    (");
        for (int j = 0; j < num_hash_parts; j++) {
            if (j > 0)
                appendStringInfoChar(&range_parts, ',');
            appendStringInfo(&range_parts,
                "\n        SUBPARTITION %s_sp%d", part_name, j);
        }
        appendStringInfoString(&range_parts, "\n    )");
    }

    /* 3. Build the full CREATE TABLE statement */
    initStringInfo(&ddl);
    appendStringInfo(&ddl,
        "CREATE TABLE %s.%s (\n"
        "%s\n"
        ") WITH (time_column = '%s')\n"
        "PARTITION BY RANGE(%s)\n"
        "SUBPARTITION BY HASH(%s)\n"
        "(\n"
        "%s\n"
        ")",
        schema_name, table_name,
        col_defs,
        time_col,
        time_col,
        device_col,
        range_parts.data);

    pfree(col_defs);
    pfree(range_parts.data);

    /* 5. Execute the DDL */
    elog(LOG, "timeflux: creating row backing table: %s.%s", schema_name, table_name);

    rc = SPI_connect();
    if (rc != SPI_OK_CONNECT)
        ereport(ERROR,
                (errmsg("timeflux: SPI_connect failed (rc=%d)", rc)));

    rc = SPI_execute(ddl.data, false /* read_only */, 0);
    if (rc < 0) {
        SPI_finish();
        elog(ERROR, "timeflux: CREATE TABLE failed: %s", ddl.data);
    }

    SPI_finish();

    pfree(ddl.data);

    /* 6. Look up the OID of the newly created table */
    Oid relid = get_relname_relid(table_name, get_namespace_oid(schema_name, false));
    if (!OidIsValid(relid))
        ereport(ERROR,
                (errmsg("timeflux: newly created table %s.%s vanished?", schema_name, table_name)));

    return relid;
}

bool tf_add_range_partition(
    const char *schema_name,
    const char *table_name,
    const char *partition_name,
    const char *values_less_than,
    int         num_hash_parts)
{
    StringInfoData ddl;
    initStringInfo(&ddl);

    appendStringInfo(&ddl,
        "ALTER TABLE %s.%s ADD PARTITION %s VALUES LESS THAN ('%s')",
        schema_name, table_name, partition_name, values_less_than);

    /* Include hash subpartitions */
    appendStringInfoString(&ddl, "\n(");
    for (int j = 0; j < num_hash_parts; j++) {
        if (j > 0)
            appendStringInfoChar(&ddl, ',');
        appendStringInfo(&ddl,
            "\n    SUBPARTITION %s_sp%d", partition_name, j);
    }
    appendStringInfoString(&ddl, "\n)");

    elog(LOG, "timeflux: adding partition: %s", ddl.data);

    tf_spi_exec_utility(ddl.data);
    pfree(ddl.data);
    return true;
}

int64 tf_migrate_data(
    const char *src_schema, const char *src_table,
    const char *dst_schema, const char *dst_table)
{
    int   rc;
    int64 rows = 0;

    char query[640];
    snprintf(query, sizeof(query),
        "INSERT INTO %s.%s SELECT * FROM %s.%s",
        dst_schema, dst_table, src_schema, src_table);

    rc = SPI_connect();
    if (rc != SPI_OK_CONNECT)
        ereport(ERROR,
                (errmsg("timeflux: SPI_connect failed (rc=%d)", rc)));

    rc = SPI_execute(query, false /* read_only */, 0);
    if (rc == SPI_OK_INSERT)
        rows = SPI_processed;
    else if (rc < 0) {
        SPI_finish();
        ereport(ERROR,
                (errmsg("timeflux: data migration INSERT failed (rc=%d)", rc)));
    }

    SPI_finish();
    return rows;
}

bool tf_replace_table_with_view(
    const char *schema_name,
    const char *table_name,
    const char *row_backing_schema,
    const char *row_backing_table)
{
    StringInfoData ddl;
    initStringInfo(&ddl);

    /*
     * Step 1: Rename old table to <table_name>_old.
     * Step 2: Create the replacement view.
     * If rename fails (dependencies, permissions), we error out before the
     * view is created.
     */
    appendStringInfo(&ddl,
        "ALTER TABLE %s.%s RENAME TO %s_old",
        schema_name, table_name, table_name);
    tf_spi_exec_utility(ddl.data);
    resetStringInfo(&ddl);

    /* Step 2: Create the view */
    appendStringInfo(&ddl,
        "CREATE VIEW %s.%s AS SELECT * FROM %s.%s",
        schema_name, table_name,
        row_backing_schema, row_backing_table);
    tf_spi_exec_utility(ddl.data);
    resetStringInfo(&ddl);

    pfree(ddl.data);

    elog(LOG, "timeflux: replaced table %s.%s with view over %s.%s",
         schema_name, table_name, row_backing_schema, row_backing_table);

    return true;
}

extern "C" Datum timeflux_route_target(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(timeflux_route_target);

/* ========================================================================
 * Phase 2: route_target real implementation + dynamic partition management
 * ======================================================================== */

/*
 * Compute the hash subpartition index for a device value.
 * Uses openGauss's built-in hash function via SPI to match the internal
 * HASH partitioning behaviour exactly.
 */
static int tf_hash_device(const char *device_val, int num_hash_parts)
{
    int  rc;
    int  hash_val = 0;
    char query[256];

    rc = SPI_connect();
    if (rc != SPI_OK_CONNECT)
        return 0;  /* fallback */

    /* hashtext() is openGauss's built-in text hash; use hashint4 if numeric. */
    snprintf(query, sizeof(query),
        "SELECT hashtext('%s')", device_val);

    rc = SPI_execute(query, true /* read_only */, 0);
    if (rc == SPI_OK_SELECT && SPI_processed > 0) {
        bool  isnull = true;
        Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
        if (!isnull)
            hash_val = DatumGetInt32(d);
    }

    SPI_finish();

    /* Map to [0, num_hash_parts) */
    if (hash_val < 0)
        hash_val = -hash_val;
    return hash_val % num_hash_parts;
}

bool tf_route_row(
    const char *schema_name,
    const char *view_name,
    const char *ts_literal,
    const char *device_val,
    TfRouteTarget *result)
{
    /* 1. Look up the hypertable */
    TfHypertableRow ht;
    if (!tf_get_hypertable_by_view(schema_name, view_name, &ht)) {
        elog(WARNING, "timeflux: hypertable \"%s.%s\" not found for routing",
             schema_name, view_name);
        return false;
    }

    /* 2. Compute the range partition boundary (next midnight UTC after ts) */
    {
        int  rc;
        char query[256];

        rc = SPI_connect();
        if (rc != SPI_OK_CONNECT)
            return false;

        snprintf(query, sizeof(query),
            "SELECT to_char((date_trunc('day', '%s'::timestamptz) + interval '1 day') "
            "AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS+00')",
            ts_literal);

        rc = SPI_execute(query, true /* read_only */, 0);
        if (rc == SPI_OK_SELECT && SPI_processed > 0) {
            char boundary[64];
            char *s = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
            if (s && s[0] != '\0') {
                strlcpy(boundary, s, sizeof(boundary));
                tf_gen_partition_name(boundary, result->range_partition,
                                      sizeof(result->range_partition));
            }
            if (s) pfree(s);
        }

        SPI_finish();
    }

    /* 3. Compute hash subpartition index */
    result->subpartition_index = tf_hash_device(device_val, ht.num_hash_parts);

    return true;
}

int tf_ensure_future_partitions(
    const char *schema_name,
    const char *table_name,
    int         num_hash_parts,
    const char *reference_ts,
    int         ahead_count)
{
    int  rc;
    int  created = 0;
    char last_boundary[64];
    char query[512];

    rc = SPI_connect();
    if (rc != SPI_OK_CONNECT)
        return 0;

    /*
     * Find the latest existing partition boundary for this table.
     * We query pg_partition for partitions whose parentid matches our table.
     */
    snprintf(query, sizeof(query),
        "SELECT to_char(max(to_timestamp(substr(relname, 3), 'YYYYMMDD') + interval '1 day') "
        "       AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS+00') "
        "FROM pg_catalog.pg_partition "
        "WHERE parentid = (SELECT oid FROM pg_catalog.pg_class "
        "                  WHERE relname = '%s' "
        "                  AND relnamespace = "
        "                    (SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = '%s')) "
        "  AND parttype = 'p'",   /* 'p' = real partition, 'r' = root */
        table_name, schema_name);

    rc = SPI_execute(query, true /* read_only */, 0);
    if (rc == SPI_OK_SELECT && SPI_processed > 0) {
        char *s = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
        if (s && s[0] != '\0')
            strlcpy(last_boundary, s, sizeof(last_boundary));
        else
            strlcpy(last_boundary, reference_ts, sizeof(last_boundary));
        if (s) pfree(s);
    } else {
        strlcpy(last_boundary, reference_ts, sizeof(last_boundary));
    }

    /*
     * Compute the desired last boundary: reference_ts + ahead_count days,
     * truncated to day boundary.
     */
    char needed_boundary[64];
    snprintf(query, sizeof(query),
        "SELECT to_char(date_trunc('day', '%s'::timestamptz + interval '%d days') "
        "AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS+00')",
        reference_ts, ahead_count);

    rc = SPI_execute(query, true /* read_only */, 0);
    if (rc == SPI_OK_SELECT && SPI_processed > 0) {
        char *s = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
        if (s && s[0] != '\0')
            strlcpy(needed_boundary, s, sizeof(needed_boundary));
        else
            strlcpy(needed_boundary, reference_ts, sizeof(needed_boundary));
        if (s) pfree(s);
    } else {
        strlcpy(needed_boundary, reference_ts, sizeof(needed_boundary));
    }

    SPI_finish();

    elog(LOG, "timeflux: ensure_future_partitions for %s.%s: last=%s needed=%s",
         schema_name, table_name, last_boundary, needed_boundary);

    /*
     * Create partitions day by day until we reach needed_boundary.
     * Each CREATE goes through its own SPI connection (via tf_add_range_partition).
     */
    char current_start[64];
    strlcpy(current_start, last_boundary, sizeof(current_start));

    for (int i = 0; i < ahead_count + 2; i++) {  /* +2 safety margin */
        char next_boundary[64];
        char part_name[32];

        /* Compute next_boundary = current_start + 1 day, and check existence
         * in a single SPI connection to reduce overhead. */
        {
            int rc2 = SPI_connect();
            if (rc2 != SPI_OK_CONNECT)
                break;

            /* Step A: compute next boundary */
            snprintf(query, sizeof(query),
                "SELECT to_char(('%s'::timestamptz + interval '1 day') "
                "AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS+00')",
                current_start);

            rc2 = SPI_execute(query, true /* read_only */, 0);
            if (rc2 == SPI_OK_SELECT && SPI_processed > 0) {
                char *s = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
                if (s && s[0] != '\0')
                    strlcpy(next_boundary, s, sizeof(next_boundary));
                else
                    strlcpy(next_boundary, current_start, sizeof(next_boundary));
                if (s) pfree(s);
            } else {
                strlcpy(next_boundary, current_start, sizeof(next_boundary));
            }

            /* Step B: check if partition already exists (same SPI connection) */
            tf_gen_partition_name(next_boundary, part_name, sizeof(part_name));
            snprintf(query, sizeof(query),
                "SELECT 1 FROM pg_catalog.pg_partition "
                "WHERE parentid = "
                "  (SELECT oid FROM pg_catalog.pg_class "
                "   WHERE relname = '%s' AND relnamespace = "
                "     (SELECT oid FROM pg_catalog.pg_namespace "
                "      WHERE nspname = '%s')) "
                "  AND relname = '%s'",
                table_name, schema_name, part_name);
            rc2 = SPI_execute(query, true, 0);
            bool already = (rc2 == SPI_OK_SELECT && SPI_processed > 0);

            SPI_finish();

            /* Add partition if it doesn't exist (this does its own SPI) */
            if (!already) {
                tf_add_range_partition(schema_name, table_name,
                                       part_name, next_boundary,
                                       num_hash_parts);
                created++;
            }
        }

        strlcpy(current_start, next_boundary, sizeof(current_start));

        /* Stop if we've passed the needed boundary */
        if (strcmp(current_start, needed_boundary) >= 0 && created > 0)
            break;
    }

    return created;
}

/*
 * timeflux.route_target(view_name text, ts timestamptz, device text) -> text
 *
 * Phase 2: real implementation. Returns a structured text:
 *   "<schema>.<row_table>.<range_partition>.<subpartition_index>"
 * or NULL if the hypertable is not found.
 */
Datum timeflux_route_target(PG_FUNCTION_ARGS)
{
    char        *view_name  = text_to_cstring(PG_GETARG_TEXT_P(0));
    /* ts is used only via the text-literal conversion below */
    PG_GETARG_TIMESTAMPTZ(1);  /* consume arg to avoid "unused" */
    char        *device_val = text_to_cstring(PG_GETARG_TEXT_P(2));

    TfRouteTarget target;
    TfHypertableRow ht;
    char result[NAMEDATALEN * 3 + 32];
    char ts_literal[64];

    /*
     * Convert TimestampTz to a literal string via the type output function.
     * timestamptz_out() is the standard I/O conversion function registered
     * for the timestamptz type.
     */
    {
        Datum ts_datum = PG_GETARG_DATUM(1);
        Datum str_datum = DirectFunctionCall1(timestamptz_out, ts_datum);
        char *s = DatumGetCString(str_datum);
        strlcpy(ts_literal, s, sizeof(ts_literal));
        pfree(s);
    }

    /* Try public schema first, then any schema */
    if (!tf_get_hypertable_by_view("public", view_name, &ht)) {
        bool found = false;
        /* Scan all schemas via a simple check */
        int rc = SPI_connect();
        if (rc == SPI_OK_CONNECT) {
            char query[256];
            snprintf(query, sizeof(query),
                "SELECT schema_name FROM " TIMEFLUX_SCHEMA ".hypertable "
                "WHERE view_name = '%s' LIMIT 1", view_name);
            rc = SPI_execute(query, true, 0);
            if (rc == SPI_OK_SELECT && SPI_processed > 0) {
                char *sname = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
                if (sname) {
                    found = tf_get_hypertable_by_view(sname, view_name, &ht);
                    pfree(sname);
                }
            }
            SPI_finish();
        }
        if (!found) {
            ereport(NOTICE,
                    (errmsg("timeflux.route_target: hypertable \"%s\" not found", view_name)));
            PG_RETURN_NULL();
        }
    }

    if (!tf_route_row(ht.schema_name, view_name, ts_literal, device_val, &target)) {
        PG_RETURN_NULL();
    }

    char *row_name = get_rel_name(ht.row_relid);
    snprintf(result, sizeof(result), "%s.%s.%s.%d",
             ht.schema_name,
             row_name ? row_name : "???",
             target.range_partition,
             target.subpartition_index);

    PG_RETURN_TEXT_P(cstring_to_text(result));
}

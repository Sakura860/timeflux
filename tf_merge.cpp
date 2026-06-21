/*
 * tf_merge.cpp — Phase 5 hot-delta → row-store merge.
 *
 * Moves rows from the plain-heap delta table into the partitioned row-store
 * backing table via INSERT … SELECT + DELETE in one transaction.
 */
#include "timeflux.h"
#include "tf_merge.h"

#include "catalog/namespace.h"
#include "executor/spi.h"
#include "utils/builtins.h"
#include "utils/elog.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"

/*
 * tf_delta_merge_one — merge delta rows for one hypertable.
 *
 * Takes the hypertable *view* OID as input.
 * Derives _delta and _row table names, then:
 *   1. INSERT INTO _row SELECT * FROM _delta
 *   2. TRUNCATE _delta          (fast, no WAL-per-row)
 *   3. Return rows moved.
 *
 * TRUNCATE is safe here because a concurrent flush writes to the *buffered*
 * path first and only materialises into _delta on the next flush() call.
 * The merge is expected to run between flush batches.
 */
int tf_delta_merge_one(Oid view_relid)
{
    if (!OidIsValid(view_relid))
        return 0;

    char *view_name = get_rel_name(view_relid);
    if (view_name == NULL)
        return 0;

    Oid   ns_oid     = get_rel_namespace(view_relid);
    char *ns_name    = get_namespace_name(ns_oid);
    char  q_ns[NAMEDATALEN * 2];
    strlcpy(q_ns, quote_identifier(ns_name), sizeof(q_ns));
    pfree(ns_name);

    char delta_name[NAMEDATALEN], row_name[NAMEDATALEN];
    snprintf(delta_name, sizeof(delta_name), "%s_delta", view_name);
    snprintf(row_name,   sizeof(row_name),   "%s_row",   view_name);
    pfree(view_name);

    Oid delta_oid = get_relname_relid(delta_name, ns_oid);
    Oid row_oid   = get_relname_relid(row_name,   ns_oid);
    if (!OidIsValid(delta_oid) || !OidIsValid(row_oid))
        return 0;

    /* Count rows in delta. */
    int rc = SPI_connect();
    if (rc != SPI_OK_CONNECT) {
        elog(WARNING, "timeflux.delta_merge: SPI_connect failed");
        return 0;
    }
    char sql[640];
    snprintf(sql, sizeof(sql), "SELECT count(*) FROM %s.%s",
             q_ns, quote_identifier(delta_name));
    rc = SPI_execute(sql, true, 0);
    int64 delta_rows = 0;
    if (rc == SPI_OK_SELECT && SPI_processed > 0) {
        bool isnull = true;
        Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
        delta_rows = isnull ? 0 : DatumGetInt64(d);
    }
    SPI_finish();
    if (delta_rows == 0)
        return 0;

    /* ── INSERT INTO row-store ── */
    rc = SPI_connect();
    if (rc != SPI_OK_CONNECT) {
        elog(WARNING, "timeflux.delta_merge: SPI_connect failed for INSERT");
        return 0;
    }

    char q_row[NAMEDATALEN * 2], q_delta[NAMEDATALEN * 2];
    strlcpy(q_row,   quote_identifier(row_name),   sizeof(q_row));
    strlcpy(q_delta, quote_identifier(delta_name), sizeof(q_delta));

    snprintf(sql, sizeof(sql),
             "INSERT INTO %s.%s SELECT * FROM %s.%s",
             q_ns, q_row, q_ns, q_delta);
    rc = SPI_execute(sql, false, 0);
    int64 moved = (rc == SPI_OK_INSERT) ? SPI_processed : 0;
    SPI_finish();

    if (moved <= 0) {
        elog(LOG, "timeflux.delta_merge: 0 rows moved %s.%s → %s.%s",
             q_ns, q_delta, q_ns, q_row);
        return 0;
    }

    /* ── TRUNCATE delta (fast cleanup) ── */
    rc = SPI_connect();
    if (rc != SPI_OK_CONNECT) {
        elog(WARNING, "timeflux.delta_merge: SPI_connect failed for TRUNCATE");
        return (int)moved;
    }

    snprintf(sql, sizeof(sql), "TRUNCATE TABLE %s.%s", q_ns, q_delta);
    rc = SPI_execute(sql, false, 0);
    SPI_finish();

    elog(LOG, "timeflux.delta_merge: %s.%s → %s.%s moved=" INT64_FORMAT,
         q_ns, q_delta, q_ns, q_row, moved);
    return (int)moved;
}

/*
 * tf_delta_merge_all — iterate over registered hypertables and merge.
 */
int tf_delta_merge_all(void)
{
    int total = 0;
    int rc = SPI_connect();
    if (rc != SPI_OK_CONNECT)
        return 0;

    /* Find all row-store tables that belong to a TimeFlux hypertable. */
    rc = SPI_execute(
        "SELECT r.oid, r.relnamespace "
        "FROM pg_class r "
        "JOIN timeflux.hypertable h ON h.row_relid = r.oid",
        true, 0);

    if (rc != SPI_OK_SELECT) {
        SPI_finish();
        return 0;
    }

    int n = SPI_processed;
    for (int i = 0; i < n; i++) {
        bool isnull = true;
        Datum d = SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1, &isnull);
        if (isnull) continue;
        Oid row_relid = DatumGetObjectId(d);

        char *row_name = get_rel_name(row_relid);
        if (row_name == NULL) continue;
        int row_len = strlen(row_name);
        if (row_len <= 4 || strcmp(row_name + row_len - 4, "_row") != 0) {
            pfree(row_name);
            continue;
        }
        /* Derive view name: strip "_row" suffix. */
        char view_name[NAMEDATALEN];
        memcpy(view_name, row_name, row_len - 4);
        view_name[row_len - 4] = '\0';
        pfree(row_name);

        Oid ns_oid  = get_rel_namespace(row_relid);
        Oid view_oid = get_relname_relid(view_name, ns_oid);
        if (!OidIsValid(view_oid)) continue;

        SPI_finish();
        total += tf_delta_merge_one(view_oid);
        rc = SPI_connect();
        if (rc != SPI_OK_CONNECT) break;
    }
    SPI_finish();
    return total;
}

/* ========================================================================
 * SQL-callable: SELECT timeflux.delta_merge();
 * ======================================================================== */
extern "C" Datum timeflux_delta_merge(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(timeflux_delta_merge);

Datum timeflux_delta_merge(PG_FUNCTION_ARGS)
{
    PG_RETURN_INT32(tf_delta_merge_all());
}

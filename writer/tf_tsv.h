/*
 * tf_tsv.h -- shared TSV→SQL conversion helper.
 *
 * Used by the write trigger (direct flush) and the WAL→table flush path
 * to avoid duplicating the TSV-parsing + INSERT-building logic.
 */
#ifndef TF_TSV_H
#define TF_TSV_H

#include "postgres.h"
#include "executor/spi.h"

static inline void
tf_tsv_append_values(StringInfo sql, const char *tuple_data, int tuple_len)
{
    const char *p = tuple_data;
    const char *end = tuple_data + tuple_len;
    bool first = true;

    appendStringInfoChar(sql, '(');
    while (p < end) {
        const char *tab = (const char *) memchr(p, '\t', end - p);
        int col_len = tab ? (int)(tab - p) : (int)(end - p);

        if (!first) {
            appendStringInfoChar(sql, ',');
        }
        first = false;

        appendStringInfoChar(sql, '\'');
        for (int i = 0; i < col_len; i++) {
            if (p[i] == '\'') {
                appendStringInfoChar(sql, '\'');
            }
            appendStringInfoChar(sql, p[i]);
        }
        appendStringInfoChar(sql, '\'');

        p += col_len;
        if (tab) {
            p++;
        }
    }
    appendStringInfoChar(sql, ')');
}

/*
 * Build and execute "INSERT INTO schema.table VALUES (...)" from a TSV row.
 *
 *   schema / tabname  : target table
 *   tuple_data / len  : TSV-formatted row ("col1\tcol2\t...\tcolN")
 *
 * Returns true on SPI_OK_INSERT, false on failure (with elog WARNING).
 */
static inline bool
tf_tsv_insert_row(const char *schema, const char *tabname,
                  const char *tuple_data, int tuple_len)
{
    StringInfoData sql;
    initStringInfo(&sql);
    appendStringInfo(&sql, "INSERT INTO %s.%s VALUES ",
                     schema, tabname);
    tf_tsv_append_values(&sql, tuple_data, tuple_len);

    int rc = SPI_connect();
    bool ok = false;
    if (rc == SPI_OK_CONNECT) {
        rc = SPI_execute(sql.data, false, 0);
        ok = (rc == SPI_OK_INSERT);
        if (!ok)
            elog(WARNING, "timeflux: INSERT failed (rc=%d): %s", rc, sql.data);
        SPI_finish();
    } else {
        elog(WARNING, "timeflux: SPI_connect failed (rc=%d) during flush", rc);
    }

    pfree(sql.data);
    return ok;
}

static inline bool
tf_tsv_insert_rows(const char *schema, const char *tabname,
                   const char *const *tuple_data, const int *tuple_lens,
                   int nrows)
{
    if (nrows <= 0) {
        return true;
    }

    StringInfoData sql;
    initStringInfo(&sql);
    appendStringInfo(&sql, "INSERT INTO %s.%s VALUES ", schema, tabname);
    for (int i = 0; i < nrows; i++) {
        if (i > 0) {
            appendStringInfoChar(&sql, ',');
        }
        tf_tsv_append_values(&sql, tuple_data[i], tuple_lens[i]);
    }

    int rc = SPI_connect();
    bool ok = false;
    if (rc == SPI_OK_CONNECT) {
        rc = SPI_execute(sql.data, false, 0);
        ok = (rc == SPI_OK_INSERT);
        if (!ok) {
            elog(WARNING, "timeflux: batch INSERT failed (rc=%d, rows=%d): %s",
                 rc, nrows, sql.data);
        }
        SPI_finish();
    } else {
        elog(WARNING, "timeflux: SPI_connect failed (rc=%d) during batch flush", rc);
    }

    pfree(sql.data);
    return ok;
}

#endif /* TF_TSV_H */

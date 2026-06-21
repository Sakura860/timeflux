#include "timeflux_storage_api.h"

#include "timeflux.h"
#include "tf_catalog.h"
#include "tf_partition.h"
#include "tf_writer.h"
#include "tf_wal.h"
#include "tf_flush.h"
#include "timeflux_consumer.hpp"

#include "catalog/pg_class.h"
#include "commands/dbcommands.h"
#include "executor/spi.h"
#include "utils/builtins.h"
#include "utils/elog.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/syscache.h"

static int timeflux_default_hot_days = TIMEFLUX_DEFAULT_HOT_DAYS;
static int timeflux_default_warm_days = TIMEFLUX_DEFAULT_WARM_DAYS;
static int timeflux_default_cold_days = TIMEFLUX_DEFAULT_COLD_DAYS;
static int timeflux_lifecycle_interval_sec = 60;
static char* timeflux_default_codec = NULL;
static bool g_storage_gucs_defined = false;
static bool g_storage_initialized = false;

static bool tf_guc_exists(const char* name)
{
    /* Use GetConfigOption with missing_ok=true — see timeflux_guc_exists. */
    const char *val = GetConfigOption(name, true, false);
    return val != NULL;
}

static bool timeflux_predictor_flush_callback(const TfFlushStats* stats)
{
    if (stats == NULL) {
        return false;
    }
    timeflux::predictor::BatchAdvice advice = timeflux::predictor::read_batch_advice();
    if (!advice.fresh || advice.decision.batch_size == 0) {
        return false;
    }
    return stats->total_buffered_rows >= (int)advice.decision.batch_size;
}

extern "C" PG_FUNCTION_INFO_V1(timeflux_create_timeseries_table);
extern "C" PG_FUNCTION_INFO_V1(timeflux_ensure_partitions);

static bool tf_column_exists_in(Oid relid, const char* colname)
{
    bool found = false;
    int rc = SPI_connect();
    if (rc != SPI_OK_CONNECT) {
        ereport(ERROR, (errmsg("timeflux: SPI_connect failed (rc=%d)", rc)));
    }

    char query[256];
    snprintf(query, sizeof(query),
        "SELECT 1 FROM pg_catalog.pg_attribute "
        "WHERE attrelid = %u AND attname = '%s' "
        "AND attnum > 0 AND NOT attisdropped LIMIT 1",
        relid, colname);
    rc = SPI_execute(query, true, 0);
    found = (rc == SPI_OK_SELECT && SPI_processed > 0);
    SPI_finish();
    return found;
}

static bool tf_is_already_hypertable(const char* schema, const char* view)
{
    TfHypertableRow row;
    return tf_get_hypertable_by_view(schema, view, &row);
}

static char tf_relkind(Oid relid)
{
    HeapTuple tp = SearchSysCache1(RELOID, ObjectIdGetDatum(relid));
    char kind = '\0';
    if (HeapTupleIsValid(tp)) {
        kind = ((Form_pg_class)GETSTRUCT(tp))->relkind;
        ReleaseSysCache(tp);
    }
    return kind;
}

static void tf_install_write_trigger(const char* schema_name, const char* view_name)
{
    int rc = SPI_connect();
    if (rc != SPI_OK_CONNECT) {
        ereport(ERROR, (errmsg("timeflux: SPI_connect failed while installing write trigger")));
    }

    char ddl[1024];
    snprintf(ddl, sizeof(ddl),
        "CREATE TRIGGER timeflux_write_row_instead "
        "INSTEAD OF INSERT ON %s.%s "
        "FOR EACH ROW EXECUTE PROCEDURE timeflux.write_row()",
        schema_name, view_name);
    rc = SPI_execute(ddl, false, 0);
    SPI_finish();
    if (rc < 0) {
        ereport(ERROR,
            (errmsg("timeflux: failed to install write trigger on %s.%s (rc=%d)",
                schema_name, view_name, rc)));
    }
}

void timeflux_storage_init(void)
{
    if (!g_storage_gucs_defined) {
        if (!tf_guc_exists("timeflux.default_hot_days")) {
            DefineCustomIntVariable("timeflux.default_hot_days",
                "Default hot-days for new hypertables.",
                NULL, &timeflux_default_hot_days, TIMEFLUX_DEFAULT_HOT_DAYS,
                0, 365, PGC_USERSET, 0, NULL, NULL, NULL);
        }
        if (!tf_guc_exists("timeflux.default_warm_days")) {
            DefineCustomIntVariable("timeflux.default_warm_days",
                "Default warm-days for new hypertables.",
                NULL, &timeflux_default_warm_days, TIMEFLUX_DEFAULT_WARM_DAYS,
                0, 365, PGC_USERSET, 0, NULL, NULL, NULL);
        }
        if (!tf_guc_exists("timeflux.default_cold_days")) {
            DefineCustomIntVariable("timeflux.default_cold_days",
                "Default cold-days for new hypertables.",
                NULL, &timeflux_default_cold_days, TIMEFLUX_DEFAULT_COLD_DAYS,
                0, 3650, PGC_USERSET, 0, NULL, NULL, NULL);
        }
        if (!tf_guc_exists("timeflux.lifecycle_interval")) {
            DefineCustomIntVariable("timeflux.lifecycle_interval",
                "How often lifecycle scans should run, in seconds.",
                NULL, &timeflux_lifecycle_interval_sec, 60,
                10, 86400, PGC_SIGHUP, 0, NULL, NULL, NULL);
        }
        if (!tf_guc_exists("timeflux.default_codec")) {
            DefineCustomStringVariable("timeflux.default_codec",
                "Default compression codec for cold column-store partitions.",
                NULL, &timeflux_default_codec, "zstd",
                PGC_USERSET, 0, NULL, NULL, NULL);
        }
        if (!tf_guc_exists("timeflux.write_buffer_rows")) {
            DefineCustomIntVariable("timeflux.write_buffer_rows",
                "Rows per buffer shard before flush is triggered.",
                NULL, &timeflux_write_buffer_rows, 10000,
                1, 1000000, PGC_USERSET, 0, NULL, NULL, NULL);
        }
        if (!tf_guc_exists("timeflux.write_buffer_memory")) {
            DefineCustomIntVariable("timeflux.write_buffer_memory",
                "Maximum per-backend buffer memory in MB before flush is triggered.",
                NULL, &timeflux_write_buffer_memory, 64,
                4, 4096, PGC_USERSET, 0, NULL, NULL, NULL);
        }
        if (!tf_guc_exists("timeflux.write_buffer_timeout")) {
            DefineCustomIntVariable("timeflux.write_buffer_timeout",
                "Maximum age in ms of oldest buffered row before flush is triggered.",
                NULL, &timeflux_write_buffer_timeout, 500,
                50, 60000, PGC_USERSET, 0, NULL, NULL, NULL);
        }
        g_storage_gucs_defined = true;
    }

    if (!g_storage_initialized) {
        tf_register_predictor_callback(timeflux_predictor_flush_callback);
        tf_writer_init();
        if (tf_wal_init()) {
            int recovered = tf_wal_recover();
            if (recovered > 0) {
                elog(LOG, "timeflux: WAL recovery replayed %d rows", recovered);
            }
        }
        g_storage_initialized = true;
    }
}

void timeflux_storage_fini(void)
{
    if (!g_storage_initialized) {
        return;
    }
    tf_register_predictor_callback(NULL);
    tf_wal_close();
    tf_writer_fini();
    g_storage_initialized = false;
}

extern "C" Datum timeflux_create_timeseries_table(PG_FUNCTION_ARGS)
{
    Oid src_relid = PG_GETARG_OID(0);
    char* time_col = NameStr(*PG_GETARG_NAME(1));
    char* device_col = NameStr(*PG_GETARG_NAME(2));
    int num_hash = PG_ARGISNULL(4) ? 8 : PG_GETARG_INT32(4);
    int hot_days = PG_ARGISNULL(5) ? timeflux_default_hot_days : PG_GETARG_INT32(5);
    int warm_days = PG_ARGISNULL(6) ? timeflux_default_warm_days : PG_GETARG_INT32(6);
    int cold_days = PG_ARGISNULL(7) ? timeflux_default_cold_days : PG_GETARG_INT32(7);
    char* codec_arg = PG_ARGISNULL(8) ? NULL : text_to_cstring(PG_GETARG_TEXT_P(8));
    const char* cold_codec = codec_arg ? codec_arg : (timeflux_default_codec ? timeflux_default_codec : "zstd");
    const char* chunk_interval = "1 day";

    char src_schema[NAMEDATALEN];
    char src_table[NAMEDATALEN];
    char row_table[NAMEDATALEN];
    char min_ts[64];
    char max_ts[64];

    if (!OidIsValid(src_relid)) {
        ereport(ERROR, (errmsg("timeflux: source table does not exist")));
    }

    char* sname = get_namespace_name(get_rel_namespace(src_relid));
    char* tname = get_rel_name(src_relid);
    if (!sname || !tname) {
        ereport(ERROR, (errmsg("timeflux: cannot resolve source table OID %u", src_relid)));
    }
    strlcpy(src_schema, sname, sizeof(src_schema));
    strlcpy(src_table, tname, sizeof(src_table));
    pfree(sname);
    pfree(tname);

    if (tf_relkind(src_relid) != RELKIND_RELATION) {
        ereport(ERROR, (errmsg("timeflux: \"%s.%s\" is not a regular table", src_schema, src_table)));
    }
    if (tf_is_already_hypertable(src_schema, src_table)) {
        ereport(ERROR, (errmsg("timeflux: \"%s.%s\" is already registered", src_schema, src_table)));
    }
    if (!tf_column_exists_in(src_relid, time_col) || !tf_column_exists_in(src_relid, device_col)) {
        ereport(ERROR, (errmsg("timeflux: time or device column does not exist in \"%s.%s\"", src_schema, src_table)));
    }

    int rc = SPI_connect();
    if (rc != SPI_OK_CONNECT) {
        ereport(ERROR, (errmsg("timeflux: SPI_connect failed")));
    }
    char query[640];
    snprintf(query, sizeof(query),
        "SELECT to_char(date_trunc('day', COALESCE(min(%s), now())) AT TIME ZONE 'UTC', "
        "'YYYY-MM-DD HH24:MI:SS+00'), "
        "to_char(date_trunc('day', COALESCE(max(%s), now())) AT TIME ZONE 'UTC' + interval '2 day', "
        "'YYYY-MM-DD HH24:MI:SS+00') FROM %s.%s",
        time_col, time_col, src_schema, src_table);
    rc = SPI_execute(query, true, 0);
    if (rc == SPI_OK_SELECT && SPI_processed > 0) {
        char* s = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
        strlcpy(min_ts, (s && s[0]) ? s : "2026-01-01 00:00:00+00", sizeof(min_ts));
        if (s) {
            pfree(s);
        }
        s = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2);
        strlcpy(max_ts, (s && s[0]) ? s : "2026-01-10 00:00:00+00", sizeof(max_ts));
        if (s) {
            pfree(s);
        }
    } else {
        strlcpy(min_ts, "2026-01-01 00:00:00+00", sizeof(min_ts));
        strlcpy(max_ts, "2026-01-10 00:00:00+00", sizeof(max_ts));
    }
    SPI_finish();

    strlcpy(row_table, src_table, sizeof(row_table));
    if (strlcat(row_table, "_row", sizeof(row_table)) >= sizeof(row_table)) {
        ereport(ERROR, (errmsg("timeflux: table name too long for _row suffix")));
    }

    int num_parts = 2;
    rc = SPI_connect();
    if (rc != SPI_OK_CONNECT) {
        ereport(ERROR, (errmsg("timeflux: SPI_connect failed")));
    }
    snprintf(query, sizeof(query),
        "SELECT greatest(extract(day FROM '%s'::timestamptz - '%s'::timestamptz)::int + 1, 2)",
        max_ts, min_ts);
    rc = SPI_execute(query, true, 0);
    if (rc == SPI_OK_SELECT && SPI_processed > 0) {
        bool isnull = true;
        Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
        num_parts = isnull ? 2 : DatumGetInt32(d);
    }
    SPI_finish();

    Oid row_relid = tf_create_row_backing_table(src_schema, row_table, src_relid,
        time_col, device_col, num_hash, min_ts, num_parts);
    int64 rows_migrated = tf_migrate_data(src_schema, src_table, src_schema, row_table);

    /* ── Phase 5: create hot-delta table (plain heap, no partitions) ── */
    char delta_table[NAMEDATALEN];
    strlcpy(delta_table, src_table, sizeof(delta_table));
    if (strlcat(delta_table, "_delta", sizeof(delta_table)) >= sizeof(delta_table))
        ereport(ERROR, (errmsg("timeflux: table name too long for _delta suffix")));

    {
        char delta_ddl[1024];
        int drc = SPI_connect();
        if (drc != SPI_OK_CONNECT)
            ereport(ERROR, (errmsg("timeflux: SPI_connect failed during delta creation")));
        snprintf(delta_ddl, sizeof(delta_ddl),
            "CREATE TABLE %s.%s (LIKE %s.%s INCLUDING DEFAULTS)",
            src_schema, delta_table, src_schema, src_table);
        drc = SPI_execute(delta_ddl, false, 0);
        if (drc < 0)
            ereport(ERROR, (errmsg("timeflux: failed to create hot-delta table %s.%s",
                src_schema, delta_table)));
        SPI_finish();
    }
    Oid delta_relid = get_relname_relid(delta_table, get_namespace_oid(src_schema, false));

    char ddl[1024];
    rc = SPI_connect();
    if (rc != SPI_OK_CONNECT) {
        ereport(ERROR, (errmsg("timeflux: SPI_connect failed during table replacement")));
    }
    snprintf(ddl, sizeof(ddl), "ALTER TABLE %s.%s RENAME TO %s_old", src_schema, src_table, src_table);
    rc = SPI_execute(ddl, false, 0);
    if (rc >= 0) {
        snprintf(ddl, sizeof(ddl), "DROP TABLE %s.%s_old", src_schema, src_table);
        rc = SPI_execute(ddl, false, 0);
    }
    if (rc >= 0) {
        snprintf(ddl, sizeof(ddl),
            "CREATE VIEW %s.%s AS "
            "SELECT * FROM %s.%s "
            "UNION ALL "
            "SELECT * FROM %s.%s",
            src_schema, src_table,
            src_schema, delta_table,
            src_schema, row_table);
        rc = SPI_execute(ddl, false, 0);
    }
    SPI_finish();
    if (rc < 0) {
        ereport(ERROR, (errmsg("timeflux: failed to replace source table with view")));
    }

    int32 ht_id = tf_register_hypertable(src_schema, src_table, row_relid, InvalidOid,
        time_col, device_col, chunk_interval, num_hash, hot_days, warm_days, cold_days, cold_codec);

    char range_starts[32][64];
    char range_ends[32][64];
    int actual = (num_parts > 32) ? 32 : num_parts;
    rc = SPI_connect();
    if (rc != SPI_OK_CONNECT) {
        ereport(ERROR, (errmsg("timeflux: SPI_connect failed")));
    }
    for (int i = 0; i < actual; i++) {
        char q[256];
        snprintf(q, sizeof(q),
            "SELECT to_char('%s'::timestamptz + interval '%d days', 'YYYY-MM-DD HH24:MI:SS+00')",
            min_ts, i);
        rc = SPI_execute(q, true, 0);
        char* s = (rc == SPI_OK_SELECT && SPI_processed > 0)
            ? SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1)
            : NULL;
        strlcpy(range_starts[i], (s && s[0]) ? s : min_ts, 64);
        if (s) {
            pfree(s);
        }
        snprintf(q, sizeof(q),
            "SELECT to_char('%s'::timestamptz + interval '1 day', 'YYYY-MM-DD HH24:MI:SS+00')",
            range_starts[i]);
        rc = SPI_execute(q, true, 0);
        s = (rc == SPI_OK_SELECT && SPI_processed > 0)
            ? SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1)
            : NULL;
        strlcpy(range_ends[i], (s && s[0]) ? s : range_starts[i], 64);
        if (s) {
            pfree(s);
        }
    }
    SPI_finish();

    for (int i = 0; i < actual; i++) {
        char pname[32];
        tf_gen_partition_name(range_ends[i], pname, sizeof(pname));
        tf_register_chunk(ht_id, pname, range_starts[i], range_ends[i], "warm", "row", false, false);
    }

    tf_install_write_trigger(src_schema, src_table);

    ereport(NOTICE,
        (errmsg("timeflux: hypertable \"%s.%s\" created successfully", src_schema, src_table),
            errdetail("row backing: %s.%s | initial partitions: %d | rows migrated: " INT64_FORMAT,
                src_schema, row_table, num_parts, rows_migrated)));
    PG_RETURN_VOID();
}

extern "C" Datum timeflux_ensure_partitions(PG_FUNCTION_ARGS)
{
    char* view_name = NameStr(*PG_GETARG_NAME(0));
    int ahead = PG_ARGISNULL(1) ? 7 : PG_GETARG_INT32(1);
    TfHypertableRow ht;
    if (!tf_get_hypertable_by_view("public", view_name, &ht)) {
        ereport(ERROR, (errmsg("timeflux: hypertable \"%s\" not found", view_name)));
    }
    if (!OidIsValid(ht.row_relid)) {
        ereport(ERROR, (errmsg("timeflux: hypertable \"%s\" has no row backing table", view_name)));
    }
    char* row_tabname = get_rel_name(ht.row_relid);
    int created = tf_ensure_future_partitions(ht.schema_name, row_tabname,
        ht.num_hash_parts, "now", ahead);
    if (row_tabname) {
        pfree(row_tabname);
    }
    PG_RETURN_INT32(created);
}

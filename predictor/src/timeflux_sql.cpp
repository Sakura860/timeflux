// src/timeflux_sql.cpp
// v0.2 SQL surface for tfp_predictor. F003 ships the 7 PG_FUNCTION_INFO_V1
// declarations and skeleton bodies:
//
//   tfp.status()           — 1 row, 4 cols (worker_name, last_tick_us,
//                            freshness, notes). F003 returns whatever
//                            HealthFlags has; F015 will add the notes text.
//   tfp.guc_show()         — 19 rows, one per GUC. F003 returns the
//                            19 hard-coded names with the current inline
//                            storage value. F015 reads the live
//                            current_value + GucSource from the GUC
//                            framework (find_option + GetConfigOption),
//                            so the result matches what `SHOW ...`
//                            would report.
//   tfp.inject_metric()    — stub: returns `false`. F015 will wire to
//                            Collector::inject_sample.
//   tfp.tick()             — calls TickEngine::run_tick, returns the
//                            count. F012/F013/F014 will add tier side
//                            effects; F003's tick_xxx methods are no-ops
//                            so this just returns the input count.
//   tfp.slot_inspect()     — stub: returns `'{}'::jsonb`. F015 will read
//                            the 3 decision slots and serialize to jsonb.
//   tfp.predict()          — reads the latest ForecastFrame; emits 2
//                            series (global_write, global_query) of
//                            (ts, val, kind) for the given horizon.
//   tfp.advise()           — merges the 3 advisor outputs into 3 rows of
//                            (slot text, decision jsonb, fresh boolean).
//                            F003 returned 0 rows; F015 wires it.
//
// All 7 functions call TickEngine::attach_shmem() at the top (idempotent
// no-op if shmem is already attached by the postmaster).
#include "../include/timeflux_shmem.hpp"
#include "../include/timeflux_types.hpp"
#include "../include/timeflux_guc.hpp"
#include "../include/timeflux_tick.hpp"
#include "../include/timeflux_collector.hpp"
#include "../include/timeflux_consumer.hpp"

#include "postgres.h"
#include "fmgr.h"
#include "funcapi.h"
#include "knl/knl_variable.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/elog.h"
#include "utils/guc.h"
#include "utils/guc_tables.h"
#include "utils/jsonb.h"

#include <cstring>
#include <string>
#include <vector>

namespace timeflux::predictor {

// Production factory defined in src/timeflux_tick_og.cpp. Forward-
// declared here so tfp_tick() can construct a fully shmem-wired
// TickEngine per SQL call without dragging in the _og.cpp's
// dependencies.
std::unique_ptr<TickEngine> MakeProductionTickEngine();

// Helper: build a bigint[] of size 5 from the last_tick_us array.
static ArrayType* MakeBigintArray5(const ts_us values[5]) {
    Datum* elems = (Datum*)palloc(sizeof(Datum) * 5);
    for (int i = 0; i < 5; ++i) {
        elems[i] = Int64GetDatum(values[i]);
    }
    return construct_array(elems, 5, INT8OID, 8, true, 'd');
}

// ---- tfp.status --------------------------------------------------------

static void ReadHealthSnapshotV2(ts_us out_last_tick_us[5],
                                  const char** out_freshness,
                                  const char** out_notes) {
    HealthFlags& h = ShmemStore::instance().health();
    for (int i = 0; i < 5; ++i) out_last_tick_us[i] = h.last_tick_us[i];
    // F014: compute freshness on the fly from last_tick_us[] rather
    // than reading the cached h.expired[]. The cached flags are
    // updated only at the end of run_tick(), so on a fresh server
    // (no ticks yet) the cache is zero-init {false,false,false} and
    // would incorrectly report FRESH. The on-the-fly computation
    // is the source of truth: a slot is STALE iff
    // (now - last_tick_us[i]) > 3*period_i. The 3 tiers map to
    // last_tick_us[1] (batch_1s, 1s), [3] (partition_60s, 60s), [4]
    // (table_300s, 300s). The h.expired[] field is still updated
    // by the staleness check (for F016's use) but is not the SQL
    // surface's source of truth.
    const int64 kUsPerSec = 1000LL * 1000LL;
    const int64 now_us = (int64)GetCurrentTimestamp();
    const bool stale_batch     = (now_us - h.last_tick_us[1]) > (int64)(3 * 1   * kUsPerSec);
    const bool stale_partition = (now_us - h.last_tick_us[3]) > (int64)(3 * 60  * kUsPerSec);
    const bool stale_table     = (now_us - h.last_tick_us[4]) > (int64)(3 * 300 * kUsPerSec);
    const bool any_stale = stale_batch || stale_partition || stale_table;
    *out_freshness = any_stale ? "STALE" : "FRESH";

    // F015: build a per-slot "X.Xs ago" notes string. Use a static
    // buffer (the caller copies via CStringGetTextDatum before the
    // next call). 256 bytes is plenty for 3 sub-strings.
    static char notes_buf[256];
    const double batch_age_s     = h.last_tick_us[1] == 0 ? -1.0 : (now_us - h.last_tick_us[1]) / 1e6;
    const double partition_age_s = h.last_tick_us[3] == 0 ? -1.0 : (now_us - h.last_tick_us[3]) / 1e6;
    const double table_age_s     = h.last_tick_us[4] == 0 ? -1.0 : (now_us - h.last_tick_us[4]) / 1e6;
    snprintf(notes_buf, sizeof(notes_buf),
             "batch ticked %.1fs ago; partition ticked %.1fs ago; table ticked %.1fs ago",
             batch_age_s, partition_age_s, table_age_s);
    *out_notes = notes_buf;
}

}  // namespace timeflux::predictor

extern "C" PG_FUNCTION_INFO_V1(tfp_status);
extern "C" Datum tfp_status(PG_FUNCTION_ARGS) {
    using namespace timeflux::predictor;
    TickEngine::attach_shmem();

    FuncCallContext* funcctx;
    if (SRF_IS_FIRSTCALL()) {
        MemoryContext oldcontext;
        funcctx = SRF_FIRSTCALL_INIT();
        oldcontext = MemoryContextSwitchTo(funcctx->multi_call_memory_ctx);

        TupleDesc tupdesc = CreateTemplateTupleDesc(4, false);
        TupleDescInitEntry(tupdesc, (AttrNumber)1, "worker_name",   TEXTOID,      -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)2, "last_tick_us",  INT8ARRAYOID, -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)3, "freshness",     TEXTOID,      -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)4, "notes",         TEXTOID,      -1, 0);
        funcctx->tuple_desc = BlessTupleDesc(tupdesc);
        MemoryContextSwitchTo(oldcontext);
    }
    funcctx = SRF_PERCALL_SETUP();
    if (funcctx->call_cntr != 0) SRF_RETURN_DONE(funcctx);

    ts_us last_tick_us[5];
    const char* freshness;
    const char* notes;
    ReadHealthSnapshotV2(last_tick_us, &freshness, &notes);
    ArrayType* tick_arr = MakeBigintArray5(last_tick_us);

    Datum values[4];
    bool  nulls[4] = {false, false, false, false};
    values[0] = CStringGetTextDatum("timeflux_predictor");
    values[1] = PointerGetDatum(tick_arr);
    values[2] = CStringGetTextDatum(freshness);
    values[3] = CStringGetTextDatum(notes);

    ::HeapTuple tup = ::heap_form_tuple(funcctx->tuple_desc, values, nulls);
    SRF_RETURN_NEXT(funcctx, HeapTupleGetDatum(tup));
}

// ---- tfp.guc_show ------------------------------------------------------

namespace timeflux::predictor {

// The 19 GUC names + a short category for guc_show. Hard-coded in the
// same order as timeflux_guc.hpp's inline variables.
struct GucRow {
    const char* name;
    const char* category;
};

static const GucRow kGucRows[19] = {
    {"timeflux_predictor.enabled",                       "control"},
    {"timeflux_predictor.log_level",                     "control"},
    {"timeflux_predictor.collector.interval_ms",         "collector"},
    {"timeflux_predictor.collector.procfs_sample",       "collector"},
    {"timeflux_predictor.hw.alpha",                      "holt_winters"},
    {"timeflux_predictor.hw.beta",                       "holt_winters"},
    {"timeflux_predictor.hw.gamma",                      "holt_winters"},
    {"timeflux_predictor.hw.season_length",              "holt_winters"},
    {"timeflux_predictor.advisor_batch.interval_ms",     "advisor"},
    {"timeflux_predictor.advisor_partition.interval_ms", "advisor"},
    {"timeflux_predictor.advisor_table.interval_ms",     "advisor"},
    {"timeflux_predictor.peak.write_threshold",          "peak"},
    {"timeflux_predictor.peak.query_threshold",          "peak"},
    {"timeflux_predictor.peak.baseline_window_s",        "peak"},
    {"timeflux_predictor.hot_table.lru_capacity",        "hot_table"},
    {"timeflux_predictor.hot_table.heat_threshold",      "hot_table"},
    {"timeflux_predictor.compression.lz4_level",         "compression"},
    {"timeflux_predictor.compression.zstd_level",        "compression"},
    {"timeflux_predictor.compression.entropy_threshold", "compression"},
};

}  // namespace timeflux::predictor

extern "C" PG_FUNCTION_INFO_V1(tfp_guc_show);
extern "C" Datum tfp_guc_show(PG_FUNCTION_ARGS) {
    using namespace timeflux::predictor;
    TickEngine::attach_shmem();

    FuncCallContext* funcctx;
    if (SRF_IS_FIRSTCALL()) {
        MemoryContext oldcontext;
        funcctx = SRF_FIRSTCALL_INIT();
        oldcontext = MemoryContextSwitchTo(funcctx->multi_call_memory_ctx);

        TupleDesc tupdesc = CreateTemplateTupleDesc(4, false);
        TupleDescInitEntry(tupdesc, (AttrNumber)1, "name",          TEXTOID, -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)2, "current_value", TEXTOID, -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)3, "source",        TEXTOID, -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)4, "category",      TEXTOID, -1, 0);
        funcctx->tuple_desc = BlessTupleDesc(tupdesc);
        MemoryContextSwitchTo(oldcontext);
    }
    funcctx = SRF_PERCALL_SETUP();
    if (funcctx->call_cntr >= 19) SRF_RETURN_DONE(funcctx);

    const GucRow& row = kGucRows[funcctx->call_cntr];

    // F015: read the live GUC value + source from the framework.
    // - find_option(name, false, ERROR) returns the struct config_generic*
    //   for the GUC; its `source` field is the live GucSource.
    // - GetConfigOption(name, true /*missing_ok*/, false /*restrict_superuser*/)
    //   returns the framework-formatted value (e.g., "on"/"off" for booleans,
    //   the integer as a string for ints). The pointer is into a thread-local
    //   buffer that is overwritten on the next GetConfigOption call, so we
    //   feed it straight into CStringGetTextDatum (which pstrdup's it).
    struct config_generic* rec = find_option(row.name, false, ERROR);
    GucSource src = rec->source;
    const char* val_ptr = GetConfigOption(row.name, true, false);
    const char* value = (val_ptr != nullptr) ? val_ptr : "";

    // Map the GucSource enum to a stable string label. The openGauss enum
    // has 13 values (PGC_S_DEFAULT through PGC_S_SESSION); we handle all
    // of them to avoid surprises on different GUC contexts.
    const char* source_label =
        (src == PGC_S_DEFAULT)         ? "default"         :
        (src == PGC_S_DYNAMIC_DEFAULT) ? "dynamic_default" :
        (src == PGC_S_ENV_VAR)         ? "env_var"         :
        (src == PGC_S_FILE)            ? "file"            :
        (src == PGC_S_ARGV)            ? "argv"            :
        (src == PGC_S_DATABASE)        ? "database"        :
        (src == PGC_S_USER)            ? "user"            :
        (src == PGC_S_DATABASE_USER)   ? "database_user"   :
        (src == PGC_S_CLIENT)          ? "client"          :
        (src == PGC_S_OVERRIDE)        ? "override"        :
        (src == PGC_S_INTERACTIVE)     ? "interactive"     :
        (src == PGC_S_TEST)            ? "test"            :
        (src == PGC_S_SESSION)         ? "session"         : "unknown";

    Datum values[4];
    bool  nulls[4] = {false, false, false, false};
    values[0] = CStringGetTextDatum(row.name);
    values[1] = CStringGetTextDatum(value);
    values[2] = CStringGetTextDatum(source_label);
    values[3] = CStringGetTextDatum(row.category);

    ::HeapTuple tup = ::heap_form_tuple(funcctx->tuple_desc, values, nulls);
    SRF_RETURN_NEXT(funcctx, HeapTupleGetDatum(tup));
}

// ---- tfp.inject_metric (F015) ----------------------------------------

extern "C" PG_FUNCTION_INFO_V1(tfp_inject_metric);
extern "C" Datum tfp_inject_metric(PG_FUNCTION_ARGS) {
    using namespace timeflux::predictor;
    TickEngine::attach_shmem();

    Oid          table_oid  = PG_ARGISNULL(0) ? InvalidOid : PG_GETARG_OID(0);
    double       rate       = PG_ARGISNULL(1) ? 0.0        : PG_GETARG_FLOAT8(1);
    int32        duration_s = PG_ARGISNULL(2) ? 0          : PG_GETARG_INT32(2);
    (void)duration_s;  // v0.2: heat decays naturally; explicit expiry is a
                       // future feature (F015 docs: "duration_s accepted but
                       // not enforced; heat remains in heat_map until
                       // natural LRU eviction or a future expiry pass").

    if (table_oid == InvalidOid) {
        ereport(WARNING, (errmsg("tfp.inject_metric: table_oid is NULL")));
        PG_RETURN_BOOL(false);
    }

    // Construct a one-off Collector wired to the singleton's heat_map.
    // No source (no 1s sampling), no metrics ring (no frame push). The
    // Collector instance lives only for this call; inject_sample mutates
    // shmem in place.
    Collector c(nullptr, nullptr, &ShmemStore::instance().heat_map());
    c.inject_sample(static_cast<oid_t>(table_oid), rate);
    PG_RETURN_BOOL(true);
}

// ---- tfp.tick ----------------------------------------------------------

extern "C" PG_FUNCTION_INFO_V1(tfp_tick);
extern "C" Datum tfp_tick(PG_FUNCTION_ARGS) {
    using namespace timeflux::predictor;
    TickEngine::attach_shmem();

    // Args: (table_oid regclass, intervals int[]). F003 ignores the
    // table_oid (F015 will pass it to the relevant tier). F003 also
    // doesn't yet stamp last_tick_us (F012/F013 will).
    Oid table_oid = PG_ARGISNULL(0) ? InvalidOid : PG_GETARG_OID(0);
    (void)table_oid;

    ArrayType* intervals_arr = PG_ARGISNULL(1) ? nullptr : PG_GETARG_ARRAYTYPE_P(1);
    std::vector<int> intervals;
    if (intervals_arr != nullptr) {
        ArrayIterator it = array_create_iterator(intervals_arr, 0);
        Datum v;
        bool isnull;
        while (array_iterate(it, &v, &isnull)) {
            if (!isnull) intervals.push_back((int)DatumGetInt32(v));
        }
        array_free_iterator(it);
    }

    const int64 now_us = (int64)GetCurrentTimestamp();
    auto engine = MakeProductionTickEngine();
    int fired = engine->run_tick(now_us, intervals);
    PG_RETURN_INT32(fired);
}

// ---- tfp.slot_inspect --------------------------------------------------

extern "C" PG_FUNCTION_INFO_V1(tfp_slot_inspect);
extern "C" Datum tfp_slot_inspect(PG_FUNCTION_ARGS) {
    using namespace timeflux::predictor;
    TickEngine::attach_shmem();

    text* slot_text = PG_ARGISNULL(0) ? nullptr : PG_GETARG_TEXT_PP(0);
    char* slot_name = text_to_cstring(slot_text);

    // Build a JSON string. Use snprintf into a stack buffer that we
    // grow via a std::string (the slot's items[] arrays can be up to
    // 256 entries × ~80 chars each ≈ 20KB worst-case; std::string
    // handles the growth).
    std::string json = "{";
    char  numbuf[128];

    auto add_comma = [&]() {
        if (json.size() > 1) json += ",";
    };

    if (std::strcmp(slot_name, "batch") == 0) {
        BatchDecision d;
        bool ok = ShmemStore::instance().slot_batch().read(&d);
        json += "\"slot\":\"batch\"";
        add_comma();
        json += "\"present\":";
        json += (ok ? "true" : "false");
        add_comma();
        snprintf(numbuf, sizeof(numbuf), "\"batch_size\":%u", d.batch_size);
        json += numbuf;
        add_comma();
        snprintf(numbuf, sizeof(numbuf), "\"commit_delay_ms\":%u", d.commit_delay_ms);
        json += numbuf;
        add_comma();
        snprintf(numbuf, sizeof(numbuf),
                 "\"valid_until_us\":%lld", (long long)d.valid_until_us);
        json += numbuf;
        add_comma();
        snprintf(numbuf, sizeof(numbuf),
                 "\"fresh\":\"%s\"",
                 d.fresh == DecisionFreshness::FRESH ? "FRESH" :
                 d.fresh == DecisionFreshness::STALE ? "STALE" : "DEAD");
        json += numbuf;
    } else if (std::strcmp(slot_name, "partition") == 0) {
        PartitionDecision d;
        bool ok = ShmemStore::instance().slot_partition().read(&d);
        json += "\"slot\":\"partition\"";
        add_comma();
        json += "\"present\":";
        json += (ok ? "true" : "false");
        add_comma();
        json += "\"partitions\":[";
        for (uint16 i = 0; i < d.n; ++i) {
            if (i > 0) json += ",";
            const auto& p = d.items[i];
            const char* algo = (p.algo == CompressionAlgo::LZ4) ? "LZ4" :
                               (p.algo == CompressionAlgo::ZSTD) ? "ZSTD" : "NONE";
            snprintf(numbuf, sizeof(numbuf),
                     "{\"oid\":%u,\"algo\":\"%s\",\"level\":%u,\"to_columnar\":%s}",
                     p.part_oid, algo, p.level, p.to_columnar ? "true" : "false");
            json += numbuf;
        }
        json += "]";
        add_comma();
        snprintf(numbuf, sizeof(numbuf),
                 "\"valid_until_us\":%lld,\"fresh\":\"%s\"",
                 (long long)d.valid_until_us,
                 d.fresh == DecisionFreshness::FRESH ? "FRESH" :
                 d.fresh == DecisionFreshness::STALE ? "STALE" : "DEAD");
        json += numbuf;
    } else if (std::strcmp(slot_name, "table") == 0) {
        TableDecision d;
        bool ok = ShmemStore::instance().slot_table().read(&d);
        json += "\"slot\":\"table\"";
        add_comma();
        json += "\"present\":";
        json += (ok ? "true" : "false");
        add_comma();
        json += "\"tables\":[";
        for (uint16 i = 0; i < d.n; ++i) {
            if (i > 0) json += ",";
            const auto& t = d.items[i];
            snprintf(numbuf, sizeof(numbuf),
                     "{\"oid\":%u,\"hot_ttl_minutes\":%u,\"migration_recommended\":%s}",
                     t.table_oid, t.hot_ttl_minutes,
                     t.migration_recommended ? "true" : "false");
            json += numbuf;
        }
        json += "]";
        add_comma();
        snprintf(numbuf, sizeof(numbuf),
                 "\"valid_until_us\":%lld,\"fresh\":\"%s\"",
                 (long long)d.valid_until_us,
                 d.fresh == DecisionFreshness::FRESH ? "FRESH" :
                 d.fresh == DecisionFreshness::STALE ? "STALE" : "DEAD");
        json += numbuf;
    } else {
        pfree(slot_name);
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("tfp.slot_inspect: unknown slot '%s' (expected batch|partition|table)",
                        slot_name)));
    }
    json += "}";
    pfree(slot_name);

    // Cast text -> jsonb via the built-in jsonb_in function.
    Datum jsonb_datum = DirectFunctionCall1(jsonb_in, CStringGetDatum(json.c_str()));
    PG_RETURN_DATUM(jsonb_datum);
}

// ---- tfp.predict (F015) --------------------------------------------

extern "C" PG_FUNCTION_INFO_V1(tfp_predict);
extern "C" Datum tfp_predict(PG_FUNCTION_ARGS) {
    using namespace timeflux::predictor;
    TickEngine::attach_shmem();

    Oid      table_oid = PG_ARGISNULL(0) ? InvalidOid : PG_GETARG_OID(0);
    Interval* horizon  = PG_ARGISNULL(1) ? nullptr    : PG_GETARG_INTERVAL_P(1);
    (void)table_oid;  // F015 v0.2: hot-table-per-oid filter is a future
                       // feature; we emit the 2 global series regardless
                       // of the table_oid arg.

    // Per-call state: forecast frame + horizon. Hoisted to function
    // scope so its type is visible to both first-call and per-call
    // branches. The frame is palloc'd (not stack-allocated) because
    // ForecastFrame is 8656 bytes; an 8.5K stack allocation overflows
    // the compiled frame size (see F015 v0.2 plan §"PredictCallState
    // lifetime").
    struct PredictCallState {
        ForecastFrame* ff;  // heap-allocated to avoid stack overflow
        int horizon_s;
    };
    FuncCallContext* funcctx;

    if (SRF_IS_FIRSTCALL()) {
        MemoryContext oldcontext;
        funcctx = SRF_FIRSTCALL_INIT();
        oldcontext = MemoryContextSwitchTo(funcctx->multi_call_memory_ctx);

        TupleDesc tupdesc = CreateTemplateTupleDesc(3, false);
        TupleDescInitEntry(tupdesc, (AttrNumber)1, "ts",   TIMESTAMPTZOID, -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)2, "val",  FLOAT8OID,      -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)3, "kind", TEXTOID,        -1, 0);
        funcctx->tuple_desc = BlessTupleDesc(tupdesc);

        // Compute horizon in seconds (clamped to [0, 60] — the ForecastFrame
        // exposes 60-element series).
        int horizon_s = 60;
        if (horizon != nullptr) {
            // interval's time field is in microseconds. Convert to seconds.
            horizon_s = (int)(horizon->time / 1000000);
            if (horizon_s < 0)  horizon_s = 0;
            if (horizon_s > 60) horizon_s = 60;
        }

        // Read the latest ForecastFrame via the snap_latest_forecast
        // helper. snap_latest_forecast uses the v1/data/v2 torn-read
        // pattern (same as latest() under the hood) and returns false
        // on empty ring or torn read. F015 calls it exactly once per
        // SQL invocation (inside the first-call branch) and stashes
        // the frame in user_fctx.
        PredictCallState* st = (PredictCallState*)palloc(sizeof(PredictCallState));
        st->ff = (ForecastFrame*)palloc(sizeof(ForecastFrame));
        if (!snap_latest_forecast(ShmemStore::instance().forecasts(), st->ff)) {
            // Empty ring → return 0 rows.
            pfree(st->ff);
            pfree(st);
            MemoryContextSwitchTo(oldcontext);
            SRF_RETURN_DONE(funcctx);
        }
        st->horizon_s = horizon_s;
        funcctx->user_fctx = st;
        MemoryContextSwitchTo(oldcontext);
    }
    funcctx = SRF_PERCALL_SETUP();
    PredictCallState* st = (PredictCallState*)funcctx->user_fctx;

    // Total rows = horizon_s * 2 (global_write, global_query).
    const int total_rows = st->horizon_s * 2;
    if ((int)funcctx->call_cntr >= total_rows) SRF_RETURN_DONE(funcctx);

    const int series = funcctx->call_cntr / st->horizon_s;  // 0=write, 1=query
    const int i      = funcctx->call_cntr % st->horizon_s;

    // ts = forecast frame ts + i seconds (in microseconds, then convert
    // to openGauss TimestampTz).
    const int64 base_us = (int64)st->ff->ts;
    const int64 ts_us   = base_us + (int64)i * 1000000LL;
    TimestampTz ts = (TimestampTz)ts_us;  // openGauss stores timestamptz as int64 us

    const double val = (series == 0) ? st->ff->global_write_pred[i]
                                     : st->ff->global_query_pred[i];
    const char* kind = (series == 0) ? "global_write" : "global_query";

    Datum values[3];
    bool  nulls[3] = {false, false, false};
    values[0] = TimestampTzGetDatum(ts);
    values[1] = Float8GetDatum(val);
    values[2] = CStringGetTextDatum(kind);

    ::HeapTuple tup = ::heap_form_tuple(funcctx->tuple_desc, values, nulls);
    SRF_RETURN_NEXT(funcctx, HeapTupleGetDatum(tup));
}

// ---- tfp.advise (F015) --------------------------------------------

extern "C" PG_FUNCTION_INFO_V1(tfp_advise);
extern "C" Datum tfp_advise(PG_FUNCTION_ARGS) {
    using namespace timeflux::predictor;
    TickEngine::attach_shmem();

    Oid table_oid = PG_ARGISNULL(0) ? InvalidOid : PG_GETARG_OID(0);

    // Set-returning function setup: 3 rows (batch, partition, table).
    FuncCallContext* funcctx;
    if (SRF_IS_FIRSTCALL()) {
        MemoryContext oldcontext;
        funcctx = SRF_FIRSTCALL_INIT();
        oldcontext = MemoryContextSwitchTo(funcctx->multi_call_memory_ctx);

        TupleDesc tupdesc = CreateTemplateTupleDesc(3, false);
        TupleDescInitEntry(tupdesc, (AttrNumber)1, "slot",     TEXTOID,  -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)2, "decision", JSONBOID, -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)3, "fresh",    BOOLOID,  -1, 0);
        funcctx->tuple_desc = BlessTupleDesc(tupdesc);
        MemoryContextSwitchTo(oldcontext);
    }
    funcctx = SRF_PERCALL_SETUP();
    if (funcctx->call_cntr >= 3) SRF_RETURN_DONE(funcctx);

    // Build the jsonb decision for the current slot, then return.
    // Reuses the per-slot serialization logic from tfp_slot_inspect.
    // (Refactor opportunity: extract a SerializeSlot(slot_name, json*)
    // helper and call it from both functions. For F015 v0.2 we keep
    // the duplication to minimize the diff.)
    std::string json;
    const char* slot_name = nullptr;
    bool is_fresh = false;

    if (funcctx->call_cntr == 0) {
        slot_name = "batch";
        BatchAdvice advice = read_batch_advice();
        const BatchDecision& d = advice.decision;
        is_fresh = advice.fresh;
        char buf[256];
        snprintf(buf, sizeof(buf),
                 "{\"slot\":\"batch\",\"present\":%s,"
                 "\"batch_size\":%u,\"commit_delay_ms\":%u,"
                 "\"valid_until_us\":%lld,\"fresh\":\"%s\",\"fallback\":%s}",
                 advice.present ? "true" : "false",
                 d.batch_size, d.commit_delay_ms,
                 (long long)d.valid_until_us,
                 is_fresh ? "FRESH" :
                 d.fresh == DecisionFreshness::STALE ? "STALE" : "DEAD",
                 advice.fallback ? "true" : "false");
        json = buf;
    } else if (funcctx->call_cntr == 1) {
        slot_name = "partition";
        PartitionAdvice advice = read_partition_advice();
        const PartitionDecision& d = advice.decision;
        is_fresh = advice.fresh;
        json = "{\"slot\":\"partition\",\"present\":";
        json += (advice.present ? "true" : "false");
        json += ",\"partitions\":[";
        char buf[128];
        for (uint16 i = 0; i < d.n; ++i) {
            const auto& p = d.items[i];
            // Filter by table_oid if set.
            if (table_oid != InvalidOid && p.part_oid != (oid_t)table_oid) continue;
            if (json.back() != '[') json += ",";
            const char* algo = (p.algo == CompressionAlgo::LZ4) ? "LZ4" :
                               (p.algo == CompressionAlgo::ZSTD) ? "ZSTD" : "NONE";
            snprintf(buf, sizeof(buf),
                     "{\"oid\":%u,\"algo\":\"%s\",\"level\":%u,\"to_columnar\":%s}",
                     p.part_oid, algo, p.level, p.to_columnar ? "true" : "false");
            json += buf;
        }
        snprintf(buf, sizeof(buf), "],\"valid_until_us\":%lld,\"fresh\":\"%s\",\"fallback\":%s}",
                 (long long)d.valid_until_us,
                 is_fresh ? "FRESH" :
                 d.fresh == DecisionFreshness::STALE ? "STALE" : "DEAD",
                 advice.fallback ? "true" : "false");
        json += buf;
    } else {
        slot_name = "table";
        TableAdvice advice = read_table_advice();
        const TableDecision& d = advice.decision;
        is_fresh = advice.fresh;
        json = "{\"slot\":\"table\",\"present\":";
        json += (advice.present ? "true" : "false");
        json += ",\"tables\":[";
        char buf[128];
        for (uint16 i = 0; i < d.n; ++i) {
            const auto& t = d.items[i];
            if (table_oid != InvalidOid && t.table_oid != (oid_t)table_oid) continue;
            if (json.back() != '[') json += ",";
            snprintf(buf, sizeof(buf),
                     "{\"oid\":%u,\"hot_ttl_minutes\":%u,\"migration_recommended\":%s}",
                     t.table_oid, t.hot_ttl_minutes,
                     t.migration_recommended ? "true" : "false");
            json += buf;
        }
        snprintf(buf, sizeof(buf), "],\"valid_until_us\":%lld,\"fresh\":\"%s\",\"fallback\":%s}",
                 (long long)d.valid_until_us,
                 is_fresh ? "FRESH" :
                 d.fresh == DecisionFreshness::STALE ? "STALE" : "DEAD",
                 advice.fallback ? "true" : "false");
        json += buf;
    }

    Datum jsonb_datum = DirectFunctionCall1(jsonb_in, CStringGetDatum(json.c_str()));
    Datum values[3];
    bool  nulls[3] = {false, false, false};
    values[0] = CStringGetTextDatum(slot_name);
    values[1] = jsonb_datum;
    values[2] = BoolGetDatum(is_fresh);

    ::HeapTuple tup = ::heap_form_tuple(funcctx->tuple_desc, values, nulls);
    SRF_RETURN_NEXT(funcctx, HeapTupleGetDatum(tup));
}

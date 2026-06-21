// src/timeflux_mot_sql.cpp
// F004 (v0.2) + F007 (v0.2): 8 PG_FUNCTION_INFO_V1 entry points for the
// tfp_mot SQL surface. F007 replaces the M0 stubs with real implementations
// that call into MirrorManager + TableRegistry + the SPI catalog loader.
//
//   tfp_mot.status            — 1-row composite (mot_engine_state text).
//                                State: OFF / DRY_RUN / ON / WIRING_LOST
//                                based on guc_enabled / guc_dry_run / wired backend.
//   tfp_mot.guc_show          — SRF returning 21 rows from kGucRows[]; each
//                                row reads the live value via
//                                GetConfigOption(name).
//   tfp_mot.mirror_list       — SRF reading TableRegistry::all_sources().
//                                7 columns: source_oid, mirror_oid, mirror_name,
//                                state, last_promote_us, expire_us, cooldown_until_us.
//   tfp_mot.action_log        — SRF reading MirrorManager::recent_actions(since_us).
//                                7 columns: ts, table_oid, action, pre_state, post_state,
//                                errcode, note.
//   tfp_mot.tick              — forwards to MotEngine::run_tick() (F007 iterates
//                                all registered sources and calls decide()).
//   tfp_mot.refresh_cache     — clears TableRegistry, then reloads from
//                                pg_foreign_table via load_table_registry_from_catalog.
//                                Logs the loaded count.
//   tfp_mot.register_table    — syscache-resolves the source's qualified name,
//                                applies guc_mirror_namespace override + suffix,
//                                then calls MirrorManager::register_source(oid, name, server).
//   tfp_mot.unregister_table  — calls MirrorManager::unregister_source(oid).
//
// Each function calls MotEngine::instance().ensure_attached() at the top
// (mirrors predictor's TickEngine::attach_shmem() idiom) and
// sync_mirror_manager_backend() for late-binding the backend pointer.
#include "timeflux_mot_engine.hpp"
#include "timeflux_mot_table_registry.hpp"
#include "timeflux_mot_mirror_manager.hpp"
#include "timeflux_mot_mirror_backend.hpp"
#include "timeflux_mot_guc.hpp"
#include "timeflux_mot_types.hpp"

#include "postgres.h"
#include "fmgr.h"
#include "funcapi.h"
#include "knl/knl_variable.h"
#include "executor/spi.h"
#include "utils/builtins.h"
#include "utils/elog.h"
#include "utils/lsyscache.h"
#include "utils/guc.h"
#include "utils/guc_tables.h"   // for struct config_generic (used at line 137)
#include "utils/palloc.h"       // for MemoryContextAlloc
#include "catalog/pg_class.h"
#include "catalog/namespace.h"

#include <cstring>
#include <new>
#include <string>
#include <vector>

namespace timeflux::mot {

// ---- GUC name table (21 rows, parallel to PRD §7.1) --------------------
struct GucRow {
    const char* name;
    const char* category;
};

static const GucRow kGucRows[21] = {
    {"timeflux_mot.enabled",                       "control"},
    {"timeflux_mot.log_level",                     "control"},
    {"timeflux_mot.tick_interval_ms",              "control"},
    {"timeflux_mot.heat.promote_threshold",        "heat"},
    {"timeflux_mot.heat.idle_threshold",           "heat"},
    {"timeflux_mot.ttl_safety_margin_min",         "heat"},
    {"timeflux_mot.resource.max_mirrors",          "resource"},
    {"timeflux_mot.resource.mot_soft_limit_pct",   "resource"},
    {"timeflux_mot.schema_sync.enabled",           "schema_sync"},
    {"timeflux_mot.write_fanout.enabled",          "write_fanout"},
    {"timeflux_mot.read_routing.enabled",          "read_routing"},
    {"timeflux_mot.trigger.failure_mode",          "write_fanout"},
    {"timeflux_mot.cooldown.after_failure_s",      "cooldown"},
    {"timeflux_mot.cooldown.max_failures",         "cooldown"},
    {"timeflux_mot.mirror.name_suffix",            "mirror"},
    {"timeflux_mot.mirror.namespace",              "mirror"},
    {"timeflux_mot.mirror.index_strategy",         "mirror"},
    {"timeflux_mot.mirror.fillfactor",             "mirror"},
    {"timeflux_mot.monitor.sample_period_s",       "monitor"},
    {"timeflux_mot.stale_fallback_off_s",          "fallback"},
    {"timeflux_mot.dry_run",                       "control"},
};

}  // namespace timeflux::mot

// ---- 1. tfp_mot.status ----------------------------------------------
extern "C" PG_FUNCTION_INFO_V1(tfp_mot_status);
extern "C" Datum tfp_mot_status(PG_FUNCTION_ARGS) {
    using namespace timeflux::mot;
    MotEngine& eng = MotEngine::instance();
    eng.ensure_attached();
    eng.sync_mirror_manager_backend();
    const char* state_str = "OFF";
    if (guc_enabled) {
        if (guc_dry_run) {
            state_str = "DRY_RUN";
        } else if (eng.backend() != nullptr) {
            state_str = "ON";
        } else {
            state_str = "WIRING_LOST";
        }
    }

    // Single-row record with 1 column (mot_engine_state text). Build
    // the tuple directly; no need for SRF machinery for a 1-row return.
    TupleDesc tupdesc;
    if (get_call_result_type(fcinfo, nullptr, &tupdesc) != TYPEFUNC_COMPOSITE) {
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("function returning record called in context "
                        "that cannot accept type record")));
    }
    tupdesc = BlessTupleDesc(tupdesc);

    Datum values[1];
    bool  nulls[1] = {false};
    values[0] = CStringGetTextDatum(state_str);

    ::HeapTuple tup = ::heap_form_tuple(tupdesc, values, nulls);
    PG_RETURN_DATUM(HeapTupleGetDatum(tup));
}

// ---- 2. tfp_mot.guc_show --------------------------------------------
extern "C" PG_FUNCTION_INFO_V1(tfp_mot_guc_show);
extern "C" Datum tfp_mot_guc_show(PG_FUNCTION_ARGS) {
    using namespace timeflux::mot;
    MotEngine::instance().ensure_attached();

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
    if (funcctx->call_cntr >= 21) SRF_RETURN_DONE(funcctx);

    const GucRow& row = kGucRows[funcctx->call_cntr];

    // Live value via GetConfigOption. missing_ok=true so the call doesn't
    // throw if the GUC is somehow not registered (it always should be by
    // _PG_init time). restrict_superuser=false because all 21 GUCs are
    // PGC_SIGHUP, not PGC_SUSET.
    const char* val_ptr = GetConfigOption(row.name, true, false);
    const char* value = (val_ptr != nullptr) ? val_ptr : "";

    // Live source via find_option; map enum to string label.
    struct config_generic* rec = find_option(row.name, false, ERROR);
    GucSource src = rec->source;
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

// ---- 3. tfp_mot.mirror_list (M0: 0 rows) ----------------------------
extern "C" PG_FUNCTION_INFO_V1(tfp_mot_mirror_list);
extern "C" Datum tfp_mot_mirror_list(PG_FUNCTION_ARGS) {
    using namespace timeflux::mot;
    MotEngine::instance().ensure_attached();

    FuncCallContext* funcctx;
    if (SRF_IS_FIRSTCALL()) {
        MemoryContext oldcontext;
        funcctx = SRF_FIRSTCALL_INIT();
        oldcontext = MemoryContextSwitchTo(funcctx->multi_call_memory_ctx);

        TupleDesc tupdesc = CreateTemplateTupleDesc(7, false);
        TupleDescInitEntry(tupdesc, (AttrNumber)1, "source_oid",        OIDOID,  -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)2, "mirror_oid",        OIDOID,  -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)3, "mirror_name",       TEXTOID, -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)4, "state",             TEXTOID, -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)5, "last_promote_us",   INT8OID, -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)6, "expire_us",         INT8OID, -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)7, "cooldown_until_us", INT8OID, -1, 0);
        funcctx->tuple_desc = BlessTupleDesc(tupdesc);
        MemoryContextSwitchTo(oldcontext);
    }
    funcctx = SRF_PERCALL_SETUP();

    // The user_data trick: stash the full mirror list on the first call
    // and walk it on subsequent calls. The list is small (<=32 by spec)
    // so we can materialise it in the multi_call_memory_ctx.
    if (funcctx->user_fctx == nullptr) {
        MemoryContext old = MemoryContextSwitchTo(funcctx->multi_call_memory_ctx);
        std::vector<oid_t>* sources = (std::vector<oid_t>*)
            MemoryContextAlloc(funcctx->multi_call_memory_ctx, sizeof(std::vector<oid_t>));
        new (sources) std::vector<oid_t>();
        TableRegistry* reg = MotEngine::instance().registry();
        if (reg != nullptr) {
            *sources = reg->all_sources();
        }
        funcctx->user_fctx = sources;
        MemoryContextSwitchTo(old);
    }
    std::vector<oid_t>* sources =
        static_cast<std::vector<oid_t>*>(funcctx->user_fctx);
    size_t i = funcctx->call_cntr;
    if (i >= sources->size()) SRF_RETURN_DONE(funcctx);

    TableRegistry* reg = MotEngine::instance().registry();
    const MirrorRecord* rec = reg->find_by_source((*sources)[i]);

    const char* state_name =
        (rec != nullptr && rec->state == MirrorState::HOT)       ? "HOT"       :
        (rec != nullptr && rec->state == MirrorState::COLD)      ? "COLD"      :
        (rec != nullptr && rec->state == MirrorState::RESYNC)    ? "RESYNC"    :
        (rec != nullptr && rec->state == MirrorState::COOLDOWN)  ? "COOLDOWN"  :
        (rec != nullptr && rec->state == MirrorState::REPOPULATE)? "REPOPULATE": "UNKNOWN";

    Datum values[7];
    bool  nulls[7] = {false, false, false, false, false, false, false};
    values[0] = ObjectIdGetDatum((*sources)[i]);
    values[1] = ObjectIdGetDatum(rec ? rec->mirror_oid : 0);
    values[2] = CStringGetTextDatum(rec ? rec->mirror_name : "");
    values[3] = CStringGetTextDatum(state_name);
    values[4] = Int64GetDatum(rec ? rec->last_promote_us : 0);
    values[5] = Int64GetDatum(rec ? rec->expire_us : 0);
    values[6] = Int64GetDatum(rec ? rec->cooldown_until_us : 0);

    ::HeapTuple tup = ::heap_form_tuple(funcctx->tuple_desc, values, nulls);
    SRF_RETURN_NEXT(funcctx, HeapTupleGetDatum(tup));
}

// ---- 4. tfp_mot.action_log (M0: 0 rows) -----------------------------
extern "C" PG_FUNCTION_INFO_V1(tfp_mot_action_log);
extern "C" Datum tfp_mot_action_log(PG_FUNCTION_ARGS) {
    using namespace timeflux::mot;
    MotEngine::instance().ensure_attached();

    ts_us since_us = PG_ARGISNULL(0) ? 0 : PG_GETARG_INT64(0);

    FuncCallContext* funcctx;
    if (SRF_IS_FIRSTCALL()) {
        MemoryContext oldcontext;
        funcctx = SRF_FIRSTCALL_INIT();
        oldcontext = MemoryContextSwitchTo(funcctx->multi_call_memory_ctx);

        TupleDesc tupdesc = CreateTemplateTupleDesc(7, false);
        TupleDescInitEntry(tupdesc, (AttrNumber)1, "ts",         INT8OID, -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)2, "table_oid",  OIDOID,  -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)3, "action",     TEXTOID, -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)4, "pre_state",  TEXTOID, -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)5, "post_state", TEXTOID, -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)6, "errcode",    INT4OID, -1, 0);
        TupleDescInitEntry(tupdesc, (AttrNumber)7, "note",       TEXTOID, -1, 0);
        funcctx->tuple_desc = BlessTupleDesc(tupdesc);
        MemoryContextSwitchTo(oldcontext);
    }
    funcctx = SRF_PERCALL_SETUP();

    if (funcctx->user_fctx == nullptr) {
        MemoryContext old = MemoryContextSwitchTo(funcctx->multi_call_memory_ctx);
        std::vector<ActionLogEntry>* log = (std::vector<ActionLogEntry>*)
            MemoryContextAlloc(funcctx->multi_call_memory_ctx, sizeof(std::vector<ActionLogEntry>));
        new (log) std::vector<ActionLogEntry>();
        MirrorManager* mm = MotEngine::instance().mirror_manager();
        if (mm != nullptr) {
            *log = mm->recent_actions(since_us);
        }
        funcctx->user_fctx = log;
        MemoryContextSwitchTo(old);
    }
    std::vector<ActionLogEntry>* log =
        static_cast<std::vector<ActionLogEntry>*>(funcctx->user_fctx);
    size_t i = funcctx->call_cntr;
    if (i >= log->size()) SRF_RETURN_DONE(funcctx);

    const ActionLogEntry& e = (*log)[i];
    const char* action_name =
        (e.action == MirrorAction::PROMOTE)   ? "PROMOTE"   :
        (e.action == MirrorAction::REFRESH)   ? "REFRESH"   :
        (e.action == MirrorAction::DEMOTE)    ? "DEMOTE"    :
        (e.action == MirrorAction::REPOPULATE)? "REPOPULATE": "NOOP";
    const char* pre_name =
        (e.pre_state  == MirrorState::HOT)        ? "HOT"        :
        (e.pre_state  == MirrorState::COLD)       ? "COLD"       :
        (e.pre_state  == MirrorState::RESYNC)     ? "RESYNC"     :
        (e.pre_state  == MirrorState::COOLDOWN)   ? "COOLDOWN"   :
        (e.pre_state  == MirrorState::REPOPULATE) ? "REPOPULATE" : "UNKNOWN";
    const char* post_name =
        (e.post_state == MirrorState::HOT)        ? "HOT"        :
        (e.post_state == MirrorState::COLD)       ? "COLD"       :
        (e.post_state == MirrorState::RESYNC)     ? "RESYNC"     :
        (e.post_state == MirrorState::COOLDOWN)   ? "COOLDOWN"   :
        (e.post_state == MirrorState::REPOPULATE) ? "REPOPULATE" : "UNKNOWN";

    Datum values[7];
    bool  nulls[7] = {false, false, false, false, false, false, false};
    values[0] = Int64GetDatum(e.ts);
    values[1] = ObjectIdGetDatum(e.table_oid);
    values[2] = CStringGetTextDatum(action_name);
    values[3] = CStringGetTextDatum(pre_name);
    values[4] = CStringGetTextDatum(post_name);
    values[5] = Int32GetDatum(e.errcode);
    values[6] = CStringGetTextDatum(e.note);

    ::HeapTuple tup = ::heap_form_tuple(funcctx->tuple_desc, values, nulls);
    SRF_RETURN_NEXT(funcctx, HeapTupleGetDatum(tup));
}

// ---- 5. tfp_mot.tick ------------------------------------------------
extern "C" PG_FUNCTION_INFO_V1(tfp_mot_tick);
extern "C" Datum tfp_mot_tick(PG_FUNCTION_ARGS) {
    using namespace timeflux::mot;
    MotEngine::instance().ensure_attached();

    int fired = MotEngine::instance().run_tick();   // F002 stub returns 0
    PG_RETURN_INT32(fired);
}

// ---- 6. tfp_mot.refresh_cache ---------------------------------------
// F007: SPI-side catalog loader (defined in timeflux_mot_table_registry_og.cpp).
namespace timeflux::mot {
int load_table_registry_from_catalog(TableRegistry* reg);
}
extern "C" PG_FUNCTION_INFO_V1(tfp_mot_refresh_cache);
extern "C" Datum tfp_mot_refresh_cache(PG_FUNCTION_ARGS) {
    using namespace timeflux::mot;
    MotEngine::instance().ensure_attached();

    TableRegistry* reg = MotEngine::instance().registry();
    if (reg == nullptr) {
        PG_RETURN_BOOL(false);
    }
    reg->clear();
    // Re-populate from the catalog via the SPI loader in the _og TU.
    int loaded = load_table_registry_from_catalog(reg);
    ereport(LOG, (errmsg("tfp_mot.refresh_cache: loaded %d mirror(s) from catalog",
                          loaded)));
    PG_RETURN_BOOL(true);
}

// ---- 7. tfp_mot.register_table (M0: raise ERROR) --------------------
extern "C" PG_FUNCTION_INFO_V1(tfp_mot_register_table);
extern "C" Datum tfp_mot_register_table(PG_FUNCTION_ARGS) {
    using namespace timeflux::mot;
    MotEngine& eng = MotEngine::instance();
    eng.ensure_attached();
    eng.sync_mirror_manager_backend();

    Oid source_oid = PG_GETARG_OID(0);

    // 1. Resolve the source's qualified name via syscache.
    char* nspname = get_namespace_name(get_rel_namespace(source_oid));
    char* relname = get_rel_name(source_oid);
    if (nspname == nullptr || relname == nullptr) {
        if (nspname) pfree(nspname);
        if (relname) pfree(relname);
        ereport(ERROR,
                (errcode(ERRCODE_UNDEFINED_OBJECT),
                 errmsg("tfp_mot.register_table: source OID %u does not exist",
                        (unsigned)source_oid)));
    }
    // 2. Apply the mirror namespace override. The F005 mirror_name
    //    contract says: pass the source's BARE qualified name; the
    //    backend appends the suffix. (Don't pre-append the suffix
    //    here — that produces a doubled suffix when the backend
    //    appends it again.)
    const char* nsp = (guc_mirror_namespace != nullptr && guc_mirror_namespace[0] != '\0')
                      ? guc_mirror_namespace
                      : nspname;
    std::string qualified = std::string(nsp) + "." + std::string(relname);
    // guc_mirror_name_suffix is intentionally NOT applied here; see
    // timeflux_mot_mirror_backend.hpp's IMirrorBackend contract
    // (~line 67-72). F009's trigger fanout may want to override the
    // suffix per-mirror; for now, the backend's default is used.

    // 3. Server name. In production, this is "mot_server" (the FDW
    //    server that owns the MOT mirror). The SQL function is the
    //    single point of truth for the server name; if a deployment
    //    uses a different server, the SQL function should be
    //    parameterized or a GUC should be consulted. For now,
    //    kMotServerName is the right value.
    const char* server_name = kMotServerName;

    // 4. Hand off to MirrorManager. Dry-run gate: in dry-run mode we
    //    still call register_source (so the registry has the entry
    //    visible to tfp_mot.mirror_list), but the SQL function
    //    doesn't pre-create the mirror — decide() will be a no-op
    //    because no backend is wired (set_backend was skipped in
    //    _PG_init when guc_dry_run was true). That's the "no SPI in
    //    dry-run" contract from M1 spec §M1 阶段集成测试门限.
    MirrorManager* mm = eng.mirror_manager();
    bool ok = mm->register_source(source_oid, qualified.c_str(), server_name);

    // F009: install the trigger via the C++ shell (which delegates to
    // the SPI TU). The shell's idempotency is the same as the F008
    // PL/pgSQL helper: pg_trigger pre-check + CREATE TRIGGER. We
    // gate on !guc_dry_run so dry-run sessions don't touch the
    // catalog. The C++ path is F013-friendly: it uses the OID
    // directly (no regclass), so F013's OAT_DROP path can call the
    // same shell on the source OID it pulled from the dropped
    // relation.
    if (ok && !guc_dry_run) {
        bool install_ok = mm->ensure_trigger(source_oid);
        if (!install_ok) {
            ereport(WARNING,
                    (errcode(ERRCODE_FDW_ERROR),
                     errmsg("tfp_mot.register_table: ensure_trigger failed "
                            "for oid=%u", (unsigned)source_oid)));
        }
    }

    pfree(nspname);
    pfree(relname);
    PG_RETURN_BOOL(ok);
}

// ---- 8. tfp_mot.unregister_table (M0: raise ERROR) ------------------
extern "C" PG_FUNCTION_INFO_V1(tfp_mot_unregister_table);
extern "C" Datum tfp_mot_unregister_table(PG_FUNCTION_ARGS) {
    using namespace timeflux::mot;
    MotEngine& eng = MotEngine::instance();
    eng.ensure_attached();
    eng.sync_mirror_manager_backend();

    Oid source_oid = PG_GETARG_OID(0);
    MirrorManager* mm = eng.mirror_manager();

    // F009: drop the trigger via the C++ shell BEFORE unregistering
    // the source. Drop-trigger-first matches the M2 spec
    // §Trigger 注册时序 ("DROP TRIGGER ... BEFORE DROP FOREIGN TABLE")
    // and F013's OAT_DROP path: F013 will see the table drop and
    // call mm->drop_trigger(source_oid) before mm->unregister_source
    // to avoid leaving dangling trigger rows.
    if (!guc_dry_run) {
        bool drop_ok = mm->drop_trigger(source_oid);
        if (!drop_ok) {
            ereport(WARNING,
                    (errcode(ERRCODE_FDW_ERROR),
                     errmsg("tfp_mot.unregister_table: drop_trigger failed "
                            "for oid=%u", (unsigned)source_oid)));
        }
    }

    bool ok = mm->unregister_source(source_oid);
    PG_RETURN_BOOL(ok);
}

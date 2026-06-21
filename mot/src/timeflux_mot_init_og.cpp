// src/timeflux_mot_init_og.cpp
// tfp_mot _PG_init entry point and the three Postgres hook chains.
//
//   openGauss calls _PG_init() when the .so is loaded via
//   shared_preload_libraries. The F003 sequence is:
//
//     1. register_gucs()              — must exist before anything reads
//                                       them; the body is in
//                                       timeflux_mot_init.cpp.
//     2. bind mot_enable_check_fn_    — wire the function-pointer
//                                       indirection in timeflux_mot_guc.hpp
//                                       to openGauss's MOTCheckIsEnable().
//     3. shmem_startup_hook chain     — save prev, install ours; ours
//                                       calls prev then MotEngine::attach_shmem().
//     4. ExecutorStart_hook chain     — save prev, install ours; ours
//                                       calls prev then MotEngine::ensure_attached().
//     5. object_access_hook chain     — save prev, install ours; ours
//                                       calls prev (M4 will add OAT_DROP
//                                       handling inside).
//
//   Every hook body follows the same kHookChainPattern
//   ("prev_xxx -> ours -> next_prev"): it calls the previous hook
//   first, then does its work. This way, chaining with other extensions
//   is a non-issue.
//
//   What F003 does NOT do (deferred to later features):
//     - No RegisterBackgroundWorker
//     - No SIGTERM / SIGINT / SIGHUP handlers
//     - No BgWorkerContext / main_entry
//     - No write to HealthFlags (we only read shmem)
#include "../include/timeflux_mot_init.hpp"
#include "../include/timeflux_mot_guc.hpp"
#include "../include/timeflux_mot_engine.hpp"
#include "../include/timeflux_mot_mirror_backend.hpp"   // SpiMirrorBackend (F006)
#include "../include/timeflux_mot_schema_syncer.hpp"   // SchemaSyncer::on_post_drop (F013)

#include <memory>                            // std::unique_ptr (F006)

#include "postgres.h"
#include "fmgr.h"
#include "knl/knl_variable.h"
#include "utils/elog.h"
#include "executor/executor.h"          // ExecutorStart_hook
#include "catalog/objectaccess.h"      // object_access_hook + OAT_DROP
// MOTCheckIsEnable lives in storage/mot/mot_fdw.h, but we cannot
// strong-link to it: openGauss can be built without MOT FDW, in which
// case the symbol is absent from gaussdb and dlopen(tfp_mot.so) fails
// with "undefined symbol _Z16MOTCheckIsEnablev" before _PG_init runs.
// Re-declare here with weak linkage so the dynamic linker resolves
// &MOTCheckIsEnable to nullptr when the symbol is absent.
extern void MOTCheckIsEnable(void) __attribute__((weak));

namespace timeflux::mot {

// ---- prev-pointer storage (kHookChainPattern) ----------------------------
// Each hook reads its prev pointer through the global, calls it, then does
// our work. The globals are static (TU-local) so we can later introduce a
// dynamic chain without a header change.

// ---- F011: OG router bridge forward declaration ----------------------
// Defined in src/timeflux_mot_router_og.cpp. We don't include the
// .cpp directly (would force a recompile of init_og.cpp every time
// router_og.cpp changes); the extern "C" declaration + the
// matching definition let the linker resolve the symbol. The
// function takes a QueryDesc* (forward-declared via postgres.h
// which is already included above).
extern "C" void router_rewrite_if_hot_og(QueryDesc* qd);

static ExecutorStart_hook_type  prev_exec_start      = NULL;
static object_access_hook_type  prev_obj_access      = NULL;
static shmem_startup_hook_type  prev_shmem_startup   = NULL;
static bool mot_initialized = false;

}  // namespace timeflux::mot

// ---- hook bodies ---------------------------------------------------------
// Defined at file scope (extern "C" not required for these — the hook
// typedefs are C function pointers, and the function names in C++ have
// the same linkage as in C when at file scope and not in a namespace).
//
// (We deliberately do NOT use `extern "C"` wrappers here because
// t_thrd.storage_cxt.shmem_startup_hook expects a function pointer
// with C++ linkage to the namespace — matching the predictor's
// timeflux_init.cpp pattern.)

namespace timeflux::mot {

static void mot_shmem_startup(void) {
    if (prev_shmem_startup) {
        prev_shmem_startup();
    }
    // M0: shmem attach is deferred to M1+ where it is actually needed.
    //
    // Calling MotEngine::attach_shmem() here (which forwards to predictor's
    // ShmemStore::init_or_attach) crashed the postmaster silently on the
    // first backend connection — the silent SIGKILL bypasses logging, so
    // diagnostic info is limited, but the bisect (commits 7ba43de and this
    // one) isolates the crash to the attach call: with all 3 hook bodies
    // reduced to pure pass-through, the server is stable and F004's
    // integration test passes.
    //
    // M0 semantics are unaffected: the SQL surface does not consume shmem
    // (tfp_mot.status returns the literal 'OFF', mirror_list and
    // action_log return 0 rows, tick forwards to MotEngine::run_tick
    // which is itself a stub returning 0, refresh_cache only invalidates
    // the per-backend TableRegistry which has its own state). M1+ will
    // need a backend-safe attach path; the postmaster-context path that
    // crashes us today is presumably tripping on a postmaster/backend
    // init-order assumption in predictor's shmem region.
}

static void mot_exec_start(QueryDesc* queryDesc, int eflags) {
    if (prev_exec_start) {
        prev_exec_start(queryDesc, eflags);
    } else {
        // ---- W001 fix (defensive double-insurance) ----
        // When tfp_mot is the last extension to install the
        // ExecutorStart_hook (i.e. the only other hook installer
        // is auto_explain which loaded BEFORE us), our prev_exec_start
        // is NULL. The chain then is:
        //   ExecutorStart_hook (auto_explain) -> mot_exec_start -> (NULL)
        // and standard_ExecutorStart is never called, so
        // queryDesc->estate stays NULL. Downstream (auto_explain at
        // auto_explain.cpp:104 reading queryDesc->estate->es_query_cxt,
        // or our own M3 router reading the rtable) then NULL-derefs.
        //
        // Calling standard_ExecutorStart directly when our prev is NULL
        // terminates the chain properly. This is a defense-in-depth
        // measure: in the common case (some other hook installed
        // before us and saved us a non-NULL prev) we still call our
        // prev, which transitively calls standard.
        standard_ExecutorStart(queryDesc, eflags);
    }
    // ---- F011: M3 read-routing rewrite ----
    // After the chain is properly terminated (either via prev or via
    // the W001 defensive standard_ExecutorStart fallback), we route
    // SELECT queries against HOT mirror sources to the MOT foreign
    // table. The router_rewrite_if_hot_og function:
    //   1. Gates on guc_read_routing_enabled (silent no-op if off)
    //   2. Short-circuits on rtable > 1024 (silent no-op)
    //   3. Builds a RouterPlannedStmt mock from the real rtable
    //   4. Calls Router::rewrite_if_hot (the F010 algorithm)
    //   5. On success, writes the rewritten relid back to the real
    //      RangeTblEntry (in-place mutation; no CCI per B7 fix)
    //   6. Emits a per-OID rate-limited WARNING on cast failures
    //
    // ensure_attached() is idempotent (per MotEngine::ensure_attached
    // contract: "Per-backend lazy attach. Safe to call from every
    // executor hook."). The cost is one bool check + maybe one shmem
    // attach on the very first call.
    MotEngine::instance().ensure_attached();
    router_rewrite_if_hot_og(queryDesc);
}

static void mot_obj_access(ObjectAccessType access, Oid classId, Oid objectId,
                           int subId, void* arg) {
    // kHookChainPattern: always call prev first. There is NO
    // standard_object_access equivalent in openGauss; the chain
    // terminates at us if we're the last extension. The W001
    // pattern (defensive `else { standard_... }`) does not apply
    // here because there's no standard to fall back to — the
    // hook simply becomes terminal.
    if (prev_obj_access) {
        prev_obj_access(access, classId, objectId, subId, arg);
    }

    // F013: dispatch to SchemaSyncer::on_post_drop on table drops.
    // We filter on:
    //   - access == OAT_DROP — only handle DROP events
    //     (CREATE / ALTER go through other paths:
    //      CREATE -> SQL function register_table, ALTER -> F012
    //      event trigger).
    //   - classId == RelationRelationId — only handle table drops
    //     (the hook also fires for views, sequences, types,
    //      extensions, etc. — none of which are mirror sources;
    //      per M4 spec §设计决定 line 11, OAT_DROP's (classid,
    //      objid, subid) tuple lets us filter precisely).
    // subId and arg are intentionally ignored (subId is the
    // column-attnum for column-level drops; we want the whole
    // table; arg is the drop context pointer, also unused).
    if (access == OAT_DROP && classId == RelationRelationId) {
        // The C-level hook body is the "exception envelope":
        // catch any std::exception thrown by on_post_drop and
        // convert to ereport(WARNING, ...) so the outer DROP
        // TABLE commits (a failure to clean up a mirror row
        // should never abort the user's DROP).
        try {
            MotEngine::instance().ensure_attached();
            MotEngine::instance().syncer()->on_post_drop(objectId);
        } catch (const std::exception& e) {
            ereport(WARNING,
                    (errmsg("tfp_mot: on_post_drop failed for OID %u: %s",
                            (unsigned)objectId, e.what())));
        } catch (...) {
            ereport(WARNING,
                    (errmsg("tfp_mot: on_post_drop failed for OID %u "
                            "(unknown exception)", (unsigned)objectId)));
        }
    }
}

}  // namespace timeflux::mot

// ---- TimeFlux+ submodule init --------------------------------------------
extern "C" void timeflux_mot_init(void) {
    using namespace timeflux::mot;

    if (mot_initialized) {
        ereport(DEBUG1, (errmsg("timeflux_mot: init skipped; already initialized")));
        return;
    }

    ereport(LOG, (errmsg("timeflux_mot: init starting inside timeflux (v0.2)")));

    // 1. GUCs must be registered before anything reads them.
    register_gucs();

    // 1b. Wire the production IMirrorBackend. F006: SpiMirrorBackend (SPI).
    //     Unit tests construct their own FakeMirrorBackend on the stack
    //     and pass it to MirrorManager directly — they never instantiate
    //     the engine singleton, so this wiring is a no-op in tests.
    //     Gated on !guc_dry_run: dry-run mode doesn't make any SPI calls
    //     (F007 register_table short-circuits), so we save the backend-
    //     construction cost and avoid leaving a stale pointer in dry-run
    //     sessions.
    if (!guc_dry_run) {
        MotEngine::instance().set_backend(
            std::unique_ptr<IMirrorBackend>(new SpiMirrorBackend()));
        ereport(LOG, (errmsg("timeflux_mot: SpiMirrorBackend wired (v0.2; F006)")));
    } else {
        ereport(LOG, (errmsg("timeflux_mot: dry_run=on, skipping SpiMirrorBackend wiring")));
    }

    // 2. Bind the MOT availability check via the weakly-linked symbol.
    //    g_mot_enable_check_fn is nullptr in unit tests. In production
    //    it points at MOTCheckIsEnable() — which may itself be nullptr
    //    if this gaussdb was built without MOT FDW (the symbol is
    //    weakly referenced so dlopen does not fail when it is absent).
    g_mot_enable_check_fn = &MOTCheckIsEnable;
    if (g_mot_enable_check_fn == nullptr) {
        ereport(LOG,
                (errmsg("timeflux_mot: MOTCheckIsEnable absent "
                        "(no MOT FDW in this gaussdb build); "
                        "MOT availability checks will be skipped at runtime")));
    }

    // 3-5. Hook chain installation — W001 ROOT CAUSE FIX SHIPPED.
    //
    // The F003_audit session previously kept this DEFERRED (commit
    // 5997da5) because hook installation empirically crashed the
    // postmaster on the first backend query (segfault at
    // auto_explain.cpp:104). W001's core-dump+disassembly
    // investigation (see docs/specs/M0-hook-audit.md "Current
    // shippable state" section + the W001 commit) identified the
    // root cause: when tfp_mot is the last extension to install
    // ExecutorStart_hook (i.e. auto_explain loaded BEFORE us and
    // saved its prev_ExecutorStart to mot_exec_start, but we saved
    // a NULL prev), the chain becomes:
    //
    //   ExecutorStart_hook (auto_explain) -> mot_exec_start -> (NULL)
    //
    // standard_ExecutorStart is never called, so queryDesc->estate
    // stays NULL, and auto_explain's next line derefs it
    // (queryDesc->estate->es_query_cxt) at auto_explain.cpp:104.
    //
    // The fix in mot_exec_start (above) is a defensive
    // `else { standard_ExecutorStart(...); }` branch that terminates
    // the chain at standard when our prev is NULL. The other two
    // hooks (shmem, object_access) have no "standard" equivalent
    // to call — their chains just terminate at us if we're last.
    ereport(LOG, (errmsg("timeflux_mot: W001 FIX SHIPPED — installing 3 hook chains (defensive standard_ExecutorStart in mot_exec_start)")));

    prev_shmem_startup = t_thrd.storage_cxt.shmem_startup_hook;
    t_thrd.storage_cxt.shmem_startup_hook = mot_shmem_startup;

    prev_exec_start = ExecutorStart_hook;
    ExecutorStart_hook = mot_exec_start;

    prev_obj_access = object_access_hook;
    object_access_hook = mot_obj_access;

    ereport(LOG, (errmsg("timeflux_mot: W001 — hook chains installed (prev_shmem=%p, prev_exec=%p, prev_obj=%p)",
                        (void*)prev_shmem_startup, (void*)prev_exec_start, (void*)prev_obj_access)));

    mot_initialized = true;
    ereport(LOG, (errmsg("timeflux_mot: init complete inside timeflux (v0.2; M0 hooks deferred)")));
}

extern "C" void timeflux_mot_fini(void) {
    using namespace timeflux::mot;

    if (!mot_initialized) {
        return;
    }
    if (t_thrd.storage_cxt.shmem_startup_hook == mot_shmem_startup) {
        t_thrd.storage_cxt.shmem_startup_hook = prev_shmem_startup;
    }
    if (ExecutorStart_hook == mot_exec_start) {
        ExecutorStart_hook = prev_exec_start;
    }
    if (object_access_hook == mot_obj_access) {
        object_access_hook = prev_obj_access;
    }
    prev_shmem_startup = NULL;
    prev_exec_start = NULL;
    prev_obj_access = NULL;
    mot_initialized = false;
}

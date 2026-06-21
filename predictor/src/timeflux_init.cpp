// src/timeflux_init.cpp
// Extension load entry point for tfp_predictor (v0.2 redesign).
//
// openGauss calls _PG_init() when the .so is loaded via
// shared_preload_libraries. The v0.2 sequence is:
//
//   1. register_gucs()             — GUC variables and check hooks must
//                                    exist before anything reads them
//                                    (F002). This is process-local to the
//                                    postmaster.
//   2. ShmemStore::request_shmem()  — reserve the size while the
//                                    postmaster is still allocating shared
//                                    memory. After this point the shmem
//                                    region's layout is fixed.
//   3. shmem_startup_hook           — fires inside
//                                    CreateSharedMemoryAndSemaphores after
//                                    the shmem is allocated; we use it to
//                                    call TickEngine::attach_shmem() which
//                                    delegates to ShmemStore::init_or_attach
//                                    (F001). The same call is made (and is
//                                    a no-op) by every SQL function entry
//                                    in src/timeflux_sql.cpp.
//
// What v0.2 does NOT do (relative to v0.1):
//   - No RegisterBackgroundWorker
//   - No SIGTERM / SIGINT / SIGHUP handlers
//   - No BgWorkerContext / main_entry
//   - No openGauss source patches
//
// v0.1's timeflux_workers.cpp is preserved (DEPRECATED banner) as a
// reference for the v0.1 -> v0.2 diff. F012 / F013 / F014 will port the
// tier bodies, try/catch, watchdog, and staleness logic out of that
// file into timeflux_tick.cpp as separate features.
#include "../include/timeflux_init.hpp"
#include "../include/timeflux_guc.hpp"
#include "../include/timeflux_shmem.hpp"
#include "../include/timeflux_tick.hpp"

#include "postgres.h"
#include "fmgr.h"
#include "knl/knl_variable.h"
#include "utils/elog.h"

namespace timeflux::predictor {
// SQL entry points declared in src/timeflux_sql.cpp. We don't include
// that header (it would pull in funcapi.h etc. that we don't need
// here) — the extern "C" declarations below are sufficient.
extern "C" {
Datum tfp_status(PG_FUNCTION_ARGS);
Datum tfp_guc_show(PG_FUNCTION_ARGS);
Datum tfp_inject_metric(PG_FUNCTION_ARGS);
Datum tfp_tick(PG_FUNCTION_ARGS);
Datum tfp_slot_inspect(PG_FUNCTION_ARGS);
Datum tfp_predict(PG_FUNCTION_ARGS);
Datum tfp_advise(PG_FUNCTION_ARGS);
}
}  // namespace timeflux::predictor

// shmem_startup_hook fires inside CreateSharedMemoryAndSemaphores after
// the postmaster has allocated shmem. We use it to attach once, so each
// subsequent SQL function's TickEngine::attach_shmem() is a no-op.
static shmem_startup_hook_type prev_shmem_startup_hook = NULL;
static bool tfp_predictor_initialized = false;

static void tfp_shmem_startup(void) {
    if (prev_shmem_startup_hook) {
        prev_shmem_startup_hook();
    }
    timeflux::predictor::TickEngine::attach_shmem();
}

extern "C" void timeflux_predictor_init(void) {
    using namespace timeflux::predictor;

    if (tfp_predictor_initialized) {
        ereport(DEBUG1, (errmsg("timeflux_predictor: init skipped; already initialized")));
        return;
    }

    ereport(LOG, (errmsg("timeflux_predictor: init starting inside timeflux (v0.2)")));

    // 1. GUCs must be registered before anything reads them.
    register_gucs();

    // 2. Reserve the shmem size while the postmaster is still allocating.
    ShmemStore::instance().request_shmem();

    // 3. Defer shmem attach to the shmem_startup_hook. We do NOT call
    //    RegisterBackgroundWorker; v0.2's "main loop" lives in tfp.tick().
    prev_shmem_startup_hook = t_thrd.storage_cxt.shmem_startup_hook;
    t_thrd.storage_cxt.shmem_startup_hook = tfp_shmem_startup;

    tfp_predictor_initialized = true;
    ereport(LOG, (errmsg("timeflux_predictor: init complete inside timeflux (v0.2)")));
}

extern "C" void timeflux_predictor_fini(void) {
    if (!tfp_predictor_initialized) {
        return;
    }
    if (t_thrd.storage_cxt.shmem_startup_hook == tfp_shmem_startup) {
        t_thrd.storage_cxt.shmem_startup_hook = prev_shmem_startup_hook;
    }
    prev_shmem_startup_hook = NULL;
    tfp_predictor_initialized = false;
}

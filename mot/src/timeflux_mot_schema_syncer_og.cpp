// src/timeflux_mot_schema_syncer_og.cpp
// F012 — M4 schema-syncer C entry + refresh helper.
//
//   This TU is the postgres.h-side companion to the pure-C++
//   src/timeflux_mot_schema_syncer.cpp. It contains:
//
//   1. tfp_mot_sync_after_alter(oid) — the C entry that the
//      PL/pgSQL event trigger wrapper calls. The C entry is
//      a thin dispatcher: it ensures the engine is attached,
//      defensively re-checks guc_schema_sync_enabled, then
//      calls SchemaSyncer::on_post_alter(oid). Any std::exception
//      thrown by on_post_alter is caught and converted to
//      ereport(WARNING, ...) so the outer ALTER always commits.
//
//   2. refresh_table_registry_og() — the helper that
//      SchemaSyncer::on_post_alter calls to refresh the
//      per-backend TableRegistry cache. Issues a
//      `SELECT tfp_mot.refresh_cache()` via SPI. If SPI is
//      unavailable (e.g. we're already in an SPI context, or
//      the .so is being loaded for the first time and
//      MotEngine isn't initialized), the refresh is a
//      silent no-op — the next call to find_by_source will
//      trigger lazy_load() which reads the catalog anyway.
//
//   The PL/pgSQL wrapper is in sql/tfp_mot--1.0.sql. The
//   GUC early-return on guc_schema_sync_enabled is in PL/pgSQL
//   (per spec §设计决定 line 17) — the C entry is only called
//   when the GUC is on. The C entry also re-checks
//   guc_schema_sync_enabled defensively (in case the C entry
//   is called from a future path that doesn't go through the
//   PL/pgSQL wrapper).
//
//   Spec refs:
//     - M4 spec §C 端入口 lines 73-108: C entry body shape
//     - M4 spec §Boundary: STRICT entry, OAT_DROP on F013
#include "timeflux_mot_schema_syncer.hpp"     // SchemaSyncer::on_post_alter
#include "timeflux_mot_engine.hpp"            // MotEngine::instance()
#include "timeflux_mot_guc.hpp"               // guc_schema_sync_enabled
#include "timeflux_mot_table_registry.hpp"    // TableRegistry, load_table_registry_from_catalog

#include "postgres.h"
#include "fmgr.h"
#include "executor/spi.h"
#include "utils/elog.h"
#include "utils/builtins.h"
#include "catalog/pg_foreign_table.h"

#include <cstdio>
#include <exception>

namespace timeflux::mot {

// ---- refresh_table_registry_og -----------------------------------------
// Refresh the per-backend TableRegistry cache by calling the SQL
// function tfp_mot.refresh_cache() (registered in F004). Opens its
// own SPI connection, runs the function, closes the connection.
// Silent no-op if SPI is unavailable or MotEngine isn't initialized.
//
// Used by SchemaSyncer::on_post_alter after a successful resync —
// the new mirror has a different OID (DROP+CREATE), so the cached
// MirrorRecord is stale. The next router/trigger lookup must see
// the new OID.
//
// Spec line 15-17: refresh window < 10ms. During it, the Router
// falls back to the source table (no ERROR). lazy_load() in
// TableRegistry also handles the "cache miss" case by re-scanning
// the catalog, so the refresh is technically optional — but doing
// it eagerly here ensures the router's next lookup doesn't pay
// the catalog-scan cost.
void refresh_table_registry_og() {
    MotEngine& eng = MotEngine::instance();

    // If the engine isn't initialized (e.g. unit tests that
    // construct SchemaSyncer on the stack), skip the refresh.
    // The test's TableRegistry is the one it constructed; we
    // don't know about it from here.
    if (!eng.attached()) {
        return;
    }

    // SPI strategy: handle both normal-SQL and event-trigger contexts.
    // In event-trigger, SPI_connect returns SPI_ERROR_CONNECT (the
    // PL/pgSQL wrapper has SPI open). In that case we use the existing
    // connection and skip the SPI_finish at the end (closing the outer
    // caller's SPI connection would be catastrophic).
    bool spi_owned = false;
    if (SPI_connect_ext(DestSPI, nullptr, nullptr, SPI_OPT_NONATOMIC) == SPI_OK_CONNECT) {
        spi_owned = true;
    }
    // (No else: fall through. Existing connection will be used.)

    // F022 fix: wrap the refresh_cache call in PG_TRY/PG_CATCH so
    // SPI errors raised by the C function (e.g. "cache lookup
    // failed for foreign table" right after a resync's DROP+CREATE)
    // are caught LOCALLY and converted to a DEBUG1. Without the
    // local PG_TRY, the longjmp from the C function inside
    // `SELECT tfp_mot.refresh_cache()` propagates up through the
    // orchestrator + the C entry's PG_TRY (which is too far away
    // — its setjmp buffer is in a different frame than the
    // longjmp's target) and aborts the outer ALTER, rolling back
    // the schema change. The deferred-resync semantics: the resync
    // itself (DROP+CREATE mirror) is in a SAVEPOINT sub-transaction
    // and is rolled back by the SPI error; the user's source ALTER
    // still commits via the F022 C-entry-level PG_TRY fallback;
    // and the next tick's lazy_load() reconciles the registry.
    //
    // Note: PG_TRY at the C entry level (around `on_post_alter`
    // call) was also added in F022, but as defense-in-depth. The
    // LOCAL PG_TRY here is the one that actually catches the
    // refresh_cache error before it propagates.
    PG_TRY();
    {
        // F022b: call the loader directly instead of going through
        // the SQL function. Going through `SELECT tfp_mot.refresh_cache()`
        // re-enters the SQL function dispatch layer, which has
        // problems when SPI is already connected (the SQL function
        // does SPI_connect_ext which fails, and the ERROR aborts the
        // outer tick transaction). Direct C++ call avoids the
        // re-entrancy. The loader's F022b update also tolerates an
        // already-connected SPI.
        MotEngine& eng_for_refresh = MotEngine::instance();
        TableRegistry* reg_for_refresh = eng_for_refresh.registry();
        if (reg_for_refresh != nullptr) {
            load_table_registry_from_catalog(reg_for_refresh);
        }
    }
    PG_CATCH();
    {
        // F022: SPI error from inside refresh_cache. The cache
        // lookup failure (e.g. "cache lookup failed for foreign
        // table" after a resync's DROP+CREATE — the new mirror's
        // catalog row isn't visible yet in the syscache) is a
        // deferred-resync case: the resync's effects are rolled
        // back, but the user's source ALTER commits. Flush the
        // error state, log a DEBUG1, return normally so the
        // orchestrator + C entry continue.
        ErrorData* edata = CopyErrorData();
        FlushErrorState();
        ereport(DEBUG1,
                (errmsg("tfp_mot schema_syncer: refresh_cache SPI error "
                        "(deferred): %s",
                        edata ? edata->message : "(unknown)")));
        if (edata) FreeErrorData(edata);
    }
    PG_END_TRY();

    if (spi_owned) SPI_finish();
}

}  // namespace timeflux::mot

// ---- C entry: tfp_mot_sync_after_alter ----------------------------------
// The C entry that the PL/pgSQL event trigger wrapper calls. Takes
// the source OID as the sole arg; returns void. The C entry is the
// only place the M4 spec's "convert exceptions to WARNING" envelope
// lives — the PL/pgSQL wrapper just dispatches the OID.
//
// SQL signature: tfp_mot_sync_after_alter(oid) RETURNS void LANGUAGE C STRICT
extern "C" PG_FUNCTION_INFO_V1(tfp_mot_sync_after_alter);

extern "C" Datum tfp_mot_sync_after_alter(PG_FUNCTION_ARGS) {
    Oid source_oid = PG_GETARG_OID(0);

    // The C entry is reached from the PL/pgSQL wrapper which has
    // already checked guc_schema_sync_enabled. Defensive re-check
    // here for any future call sites.
    if (!timeflux::mot::guc_schema_sync_enabled) {
        PG_RETURN_VOID();
    }

    // Defensive: ensure MotEngine is attached. attach_shmem is
    // idempotent (per F003 contract). Unit tests construct
    // SchemaSyncer on the stack; if MotEngine is not initialized
    // (no .so loaded), ensure_attached is a no-op.
    try {
        timeflux::mot::MotEngine::instance().ensure_attached();
    } catch (...) {
        // If we can't even attach, emit a WARNING and return.
        // The outer ALTER must not abort.
        ereport(WARNING,
                (errmsg("tfp_mot: schema_syncer could not attach engine "
                        "for OID %u", (unsigned)source_oid)));
        PG_RETURN_VOID();
    }

    // F022 fix: wrap the C++ orchestrator in PG_TRY/PG_CATCH so
    // SPI errors (which longjmp past C++ destructors) are caught
    // and converted to WARNINGs. Without PG_TRY, an SPI error
    // inside the orchestrator (e.g. "cache lookup failed for
    // foreign table" raised by refresh_cache after a resync) would
    // longjmp out of the C entry, abort the outer ALTER, and
    // roll back the schema change — exactly the wrong behavior.
    //
    // The PG_TRY envelope converts the SPI error to a WARNING and
    // lets the outer ALTER commit. The next tick (or manual
    // refresh_cache call) will reconcile the registry. This is
    // the "deferred resync" pattern at the SPI-error level: the
    // resync's effects (DROP+CREATE mirror) are rolled back by the
    // SPI error, but the user's source ALTER still commits; the
    // schema drift is detected on the next tick and re-resynced.
    //
    // F022 also documents the C++ try/catch (which catches C++
    // exceptions inside the orchestrator) is now nested INSIDE
    // the PG_TRY block, so C++ exceptions are converted to
    // ereport(WARNING) and the SPI-error path is also caught.
    PG_TRY();
    {
        // Dispatch to the pure-C++ orchestrator. Catch C++
        // exceptions (engine errors, std::bad_alloc, etc.) and
        // convert to ereport(WARNING). The PG_TRY envelope above
        // catches SPI errors that longjmp past this try block.
        try {
            timeflux::mot::MotEngine::instance().syncer()->on_post_alter(source_oid);
        } catch (const std::exception& e) {
            ereport(WARNING,
                    (errmsg("tfp_mot: sync_after_alter failed for OID %u: %s",
                            (unsigned)source_oid, e.what())));
        } catch (...) {
            ereport(WARNING,
                    (errmsg("tfp_mot: sync_after_alter failed for OID %u "
                            "(unknown exception)", (unsigned)source_oid)));
        }
    }
    PG_CATCH();
    {
        // SPI error escaped from the orchestrator. Flush the
        // error state so we can ereport a WARNING, then return.
        // The outer ALTER will commit (the SPI error is a deferred
        // resync, not a hard failure).
        ErrorData* edata = CopyErrorData();
        FlushErrorState();
        ereport(WARNING,
                (errmsg("tfp_mot: sync_after_alter SPI error for OID %u "
                        "(deferred to next tick): %s",
                        (unsigned)source_oid, edata ? edata->message : "(unknown)")));
        if (edata) FreeErrorData(edata);
    }
    PG_END_TRY();
    PG_RETURN_VOID();
}

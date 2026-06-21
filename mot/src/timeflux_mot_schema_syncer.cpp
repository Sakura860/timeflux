// src/timeflux_mot_schema_syncer.cpp
// F012 — M4 schema-syncer body: post-ALTER resync orchestration.
//
//   This TU is the pure-C++ companion to src/timeflux_mot_schema_syncer_og.cpp
//   (which holds the C entry). The split mirrors F005/F006 (interface
//   vs. SPI) and F010/F011 (algorithm vs. OG bridge):
//
//   - schema_syncer.cpp (this file, pure C++): holds the orchestration
//     logic. Calls MirrorManager::resync, then refreshes the
//     per-backend TableRegistry cache via the tfp_mot.refresh_cache()
//     SQL function. No postgres.h.
//
//   - schema_syncer_og.cpp (postgres.h TU): holds the C entry
//     tfp_mot_sync_after_alter(oid) that the PL/pgSQL event
//     trigger wrapper calls. The C entry is a thin dispatcher
//     that just calls SchemaSyncer::on_post_alter, catches any
//     std::exception, and converts to ereport(WARNING, ...).
//
//   We do NOT catch exceptions in this orchestration layer; the
//   C entry handles all exception-to-WARNING conversion. This
//   keeps this TU postgres.h-free (a design goal of the F012
//   file split; see plan line 24-28).
//
//   Spec refs:
//     - M4 spec §设计决定 line 13-17: SAVEPOINT isolation, refresh
//     - M4 spec §C 端入口 line 99-108: hook body shape
//     - M4 spec §resync 流程 line 113-136: on_post_alter/on_post_drop bodies
#include "timeflux_mot_schema_syncer.hpp"
#include "timeflux_mot_engine.hpp"          // MotEngine::instance().registry()/mirror_manager()
#include "timeflux_mot_mirror_manager.hpp"  // MirrorManager::resync (F012 Task 4)
#include "timeflux_mot_table_registry.hpp"  // TableRegistry::find_by_source
#include "timeflux_mot_guc.hpp"             // guc_schema_sync_enabled (defensive double-check)

namespace timeflux::mot {

// Forward decl for the postgres.h TU's free function. Defined in
// src/timeflux_mot_schema_syncer_og.cpp; calls SPI to invoke
// tfp_mot.refresh_cache() on the per-backend TableRegistry.
extern void refresh_table_registry_og();

// ---- on_post_alter -----------------------------------------------------
// Spec §resync 流程 lines 113-124, with the F012/F013 split applied
// (F012 implements this; F013 will add on_post_drop alongside).
//
// Contract:
//   - source_oid not in TableRegistry: silent return (not our source).
//   - MirrorManager::resync returns false (failure): WARNING emitted
//     by MirrorManager, action log stamped, no exception thrown.
//   - MirrorManager::resync returns true: TableRegistry refreshed
//     via tfp_mot.refresh_cache() (the SQL function from F004).
//   - MirrorManager::resync throws std::exception: propagates up to
//     the C entry (schema_syncer_og.cpp) which catches and converts
//     to ereport(WARNING, ...). This keeps the orchestration layer
//     free of postgres.h ereport macros.
void SchemaSyncer::on_post_alter(oid_t source_oid) {
    MotEngine& eng = MotEngine::instance();

    // Defensive: the PL/pgSQL wrapper should have early-returned on
    // guc_schema_sync_enabled=false, but the C entry is reachable
    // from other call sites (e.g. future DBA tools), so we re-check.
    // Cheap (one bool read).
    if (!guc_schema_sync_enabled) {
        return;
    }

    TableRegistry* reg = eng.registry();
    if (reg == nullptr) {
        return;  // engine not initialized; F002 stub territory
    }
    const MirrorRecord* rec = reg->find_by_source(source_oid);
    if (rec == nullptr) {
        // Not a mirror source. The event trigger fires for ALL
        // tables, not just our mirrored ones; the common case
        // (ALTER on a non-mirror table) is a silent no-op.
        return;
    }

    // Delegate the actual resync to MirrorManager.
    //
    // F022b: deferred-resync pattern. The event trigger's SPI
    // context is unreliable for DROP+CREATE (F012 follow-up
    // notes "cache lookup failed for foreign table"). Instead
    // of calling resync() inline (which fails and aborts the
    // outer ALTER), we just mark the source for deferred
    // resync. The next tick() call drains the pending set
    // and does the actual resync in a clean SPI context.
    //
    // The outer ALTER commits immediately. The user's source
    // schema change is durable. The mirror's schema update
    // happens in the next tick (within ~ms-to-seconds,
    // depending on the next tfp_mot.tick() invocation).
    MirrorManager* mm = eng.mirror_manager();
    if (mm == nullptr) {
        return;  // engine not initialized
    }
    mm->mark_pending_resync(source_oid);

    // The TableRegistry cache is intentionally NOT refreshed
    // here. The mirror OID will change after the resync, but
    // the registry currently holds the OLD OID. The next
    // tick's resync() will update the registry via
    // resync_mirror → state transition → add_or_replace_record
    // (which updates the MirrorRecord's mirror_oid).
    //
    // The Router's lazy_load() also handles cache misses: if
    // a router lookup happens before the resync completes, the
    // lazy_load scans pg_foreign_table and re-populates the
    // cache with whatever's there. The user might briefly see
    // the old mirror OID (if a query fires in the gap), but
    // this is acceptable for v0.1 and matches the "best-effort
    // refresh" pattern documented in M4 spec.
}

// ---- on_post_drop ------------------------------------------------------
// Spec §resync 流程 lines 126-135, with the F012/F013 split applied
// (F012 implements on_post_alter above; F013 adds on_post_drop here).
//
// Contract:
//   - source_oid not in TableRegistry: silent return (not our source;
//     the object_access_hook fires for ALL table drops, not just our
//     mirrored ones).
//   - MirrorManager::unregister_source returns false (not registered):
//     silent return (vacuously nothing to do).
//   - MirrorManager::unregister_source returns true: TableRegistry
//     refreshed via tfp_mot.refresh_cache() (the SQL function from
//     F004). The refresh invalidates the cached MirrorRecord so the
//     next router/trigger lookup doesn't see the stale entry.
//   - MirrorManager::unregister_source throws std::exception: propagates
//     up to the C entry (mot_obj_access in init_og.cpp) which catches
//     and converts to ereport(WARNING, ...). This keeps the orchestration
//     layer free of postgres.h ereport macros.
//
// Timing note (per spec §设计决定 line 11): openGauss's OAT_DROP fires
// BEFORE commit, in the same transaction as the DROP TABLE. At this
// point, the source's pg_class row has already been deleted from the
// current transaction's view. MirrorManager::unregister_source calls
// backend_->drop_mirror which invokes tfp_mot.uninstall_mirror_write_trigger
// (via SPI). That helper has a defensive idempotent branch
// (sql/tfp_mot--1.0.sql:238): if the source row is gone from pg_class,
// it returns false silently (no exception). The mirror's DROP FOREIGN
// TABLE works independently because the mirror is a separate pg_class
// entry that still exists in the current transaction's view.
void SchemaSyncer::on_post_drop(oid_t source_oid) {
    MotEngine& eng = MotEngine::instance();

    // Defensive: the hook is unconditional (DROP cleanup must
    // always run), but re-check for symmetry with F012's C entry.
    // The expected value is always true in production.
    if (!guc_schema_sync_enabled) {
        return;
    }

    TableRegistry* reg = eng.registry();
    if (reg == nullptr) {
        return;  // engine not initialized; F002 stub territory
    }
    const MirrorRecord* rec = reg->find_by_source(source_oid);
    if (rec == nullptr) {
        // Not a mirror source. The object_access_hook fires for
        // ALL table drops, not just our mirrored ones; the
        // common case (DROP on a non-mirror table) is a silent
        // no-op.
        return;
    }

    // Delegate the actual cleanup to MirrorManager. The
    // unregister_source method (added by F007) handles the full
    // sequence:
    //   1. If state == HOT: backend_->drop_mirror(mirror_oid)
    //      (which drops the per-source trigger idempotently +
    //      drops the mirror foreign table).
    //   2. Erases state_, failures_, mirror_name_for_,
    //      server_name_for_, consecutive_write_peak_,
    //      last_warn_us_ maps.
    //   3. TableRegistry::remove(source_oid).
    //
    // Returns true on success (or "not registered"), false on
    // failure. The failure path internally calls record_failure
    // (if the state was HOT and drop_mirror threw). For our
    // purposes, we treat both true and false returns as
    // "clean up attempted" — we proceed to refresh the cache
    // either way. The actual error is observable in the action
    // log (stamp by record_failure).
    //
    // Exceptions (std::exception-derived) propagate naturally to
    // the hook body (mot_obj_access in init_og.cpp) which catches
    // and converts to ereport(WARNING, ...). This mirrors
    // on_post_alter's exception-propagation style (no try/catch
    // around mm->resync) and keeps this TU postgres.h-free.
    MirrorManager* mm = eng.mirror_manager();
    if (mm == nullptr) {
        return;  // engine not initialized
    }
    (void)mm->unregister_source(source_oid);

    // Refresh the per-backend TableRegistry cache so the next
    // router/trigger lookup doesn't see the stale MirrorRecord.
    // The refresh window is < 10ms; during it the Router's
    // lazy_load() will re-scan the catalog and return a
    // "no mirror" answer.
    refresh_table_registry_og();
}

}  // namespace timeflux::mot

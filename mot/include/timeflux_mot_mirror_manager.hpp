// include/timeflux_mot_mirror_manager.hpp
// M1 state machine. Owns per-source running state (state_ + failures_)
// and the action log; delegates DDL to an IMirrorBackend (SpiMirrorBackend
// in production, FakeMirrorBackend in unit tests). Stateless w.r.t. SPI
// or the openGauss catalog — all syscache / SPI calls live in the SQL
// function bodies (sql.cpp) and the backend.
//
//   F007 implements the 11-row decision table from the M1 spec:
//
//     ┌─ UNKNOWN ──register_source──> COLD ──promote──> HOT
//     │                                │              │
//     │                                │              ├──> RESYNC ──> HOT (or COOLDOWN on fail)
//     │                                │              └──> COLD ──drop_mirror──> (back to COLD)
//     │                                │
//     │                                └──> (no promote yet, wait) ──> COLD
//     │
//     └─ (DBA refresh_cache) ──> clears state_ + TableRegistry
//
//   COOLDOWN is a side-channel from any state when the backend throws
//   MirrorBackendError; per-OID failure counter is what distinguishes
//   "transient COOLDOWN → retry on next tick" from "long COOLDOWN → DBA
//   must refresh". See M1 spec §Decision table for the 11 rows.
//
//   Pure C++17; no postgres.h.
#pragma once

#include "timeflux_mot_types.hpp"        // MirrorState / MirrorAction / MirrorRecord / ActionLogEntry
#include "timeflux_mot_mirror_backend.hpp"   // MirrorBackendError (struct used by record_failure)

#include <cstdint>
#include <deque>
#include <map>
#include <set>
#include <string>
#include <vector>

namespace timeflux::mot {

class TableRegistry;     // full type only needed in .cpp

class MirrorManager {
public:
    // No default ctor — the state machine is meaningless without a
    // registry to write records to and a backend to call. Lifetime is
    // bound to MotEngine (which holds the unique_ptr); the manager
    // does NOT take ownership of either pointer.
    MirrorManager(TableRegistry* reg, IMirrorBackend* backend);
    ~MirrorManager();

    // Disable copy (state_ would alias; not safe).
    MirrorManager(const MirrorManager&)            = delete;
    MirrorManager& operator=(const MirrorManager&) = delete;

    // Re-point the backend (used by MotEngine::sync_mirror_manager_backend).
    void set_backend(IMirrorBackend* backend) { backend_ = backend; }

    // ---- Tick-driven decision (M1 spec §Decision table) ----------------
    // Called by MotEngine::run_tick() once per registered source per tick.
    //   source_oid           — registered source OID.
    //   heat                 — current heat from the predictor (synthetic
    //                          value of 0.5 in F007; real value comes from
    //                          tfp_predictor shmem in a later feature).
    //   hot_ttl_minutes      — TTL to stamp on a successful PROMOTE.
    //   migration_recommended — predictor's "strongly recommend" signal.
    void decide(oid_t source_oid, double heat,
                uint32_t hot_ttl_minutes, bool migration_recommended);

    // ---- Manual entry (SQL functions register_table / unregister_table) -
    // The OID-only overload is the test-friendly version: mirror_name is
    // a placeholder. The production path (used by the SQL function)
    // passes the resolved qualified name from syscache.
    bool register_source(oid_t source_oid);
    bool register_source(oid_t source_oid,
                         const char* qualified_mirror_name,
                         const char* server_name);
    bool unregister_source(oid_t source_oid);

    // ---- F012: M4 schema-sync resync (event-trigger path) -------
    // Re-create the source's mirror to match the source's current
    // schema. Called by SchemaSyncer::on_post_alter when an ALTER
    // TABLE on the source is detected. Wraps the old-mirror DROP
    // + new-mirror CREATE in a SAVEPOINT mot_resync sub-transaction
    // (the SAVEPOINT is established INSIDE resync, not in the
    // caller — callers don't need to know about the transactional
    // boundary). On success: transitions state from RESYNC to
    // HOT (or stays HOT if it was HOT), updates MirrorRecord.mirror_oid.
    // On failure: transitions to COOLDOWN, stamps action log with
    // the sqlstate, returns false. The outer ALTER always commits.
    //
    // No-op if the source has no record in the registry
    // (ALTER on a non-mirrored table) — returns true in that case
    // (vacuously "resync succeeded — nothing to do").
    //
    // Note: this orchestrator cannot distinguish a no-op ALTER
    // (SET TABLESPACE, CLUSTER) from a real schema change — the
    // backend's resync_mirror returns the new OID in both cases. The
    // action log will stamp a REFRESH entry on every successful
    // ALTER, even when the columns are identical. F009/F015 is
    // expected to add no-op detection at the backend layer.
    bool resync(oid_t source_oid);

    // ---- Query (used by M2 trigger / M3 router / SQL surface) ----------
    bool       has_mirror(oid_t source_oid) const;
    oid_t      mirror_of(oid_t source_oid) const;
    MirrorState state_of(oid_t source_oid) const;
    uint32_t   failures_of(oid_t source_oid) const;

    // Action log reader. since_us=0 returns everything in the deque.
    // Returned in chronological order (oldest first); newest entries are
    // at the back of the vector.
    std::vector<ActionLogEntry> recent_actions(ts_us since_us) const;

    // ---- F008/F009 trigger write-fanout entry ---------------------------
    // Called by the C entry `tfp_mot_trigger_write_mirror` from the
    // PL/pgSQL wrapper `tfp_mot.mirror_write()`.
    //
    // F009: this is the real SPI path. The pure C++ shell here
    // delegates to the SPI TU (src/timeflux_mot_trigger_og.cpp). The
    // shell only does gating (state == HOT, write_fanout enabled); the
    // SPI TU does the actual INSERT/UPDATE/DELETE INTO mirror using
    // the cached per-backend SpiConnection. Returns the mirror OID
    // written to, or 0 when there's nothing to do (source not HOT,
    // RESYNC, write_fanout disabled, or both new_data/old_data null
    // for the given tg_op).
    //
    // new_data / old_data are the deserialized PL/pgSQL record (or
    // nullptr for the absent one in DELETE/INSERT respectively). The
    // SPI TU uses tg_op + the source's pg_attribute schema to build
    // the actual SQL.
    //
    // Throws MirrorBackendError on SPI failure. The C entry catches
    // and routes to record_trigger_failure (rate-limited WARNING);
    // in strict mode the catch also ereport(ERROR,...) to abort the
    // main transaction.
    oid_t trigger_write_mirror(oid_t source_oid, const char* tg_op,
                               const char* new_data, size_t new_len,
                               const char* old_data, size_t old_len);

    // ---- F009 trigger lifecycle (idempotent) ----------------------------
    // ensure_trigger installs the BEFORE INSERT/UPDATE/DELETE trigger
    // on the source if not already present. The body of the trigger
    // is always tfp_mot.mirror_write() (the PL/pgSQL wrapper). The
    // shell delegates to the SPI TU to run the CREATE TRIGGER DDL.
    // Idempotent: a second call with the trigger already present is
    // a no-op (returns true to mean "in the correct state after this
    // call"). Returns false on SPI failure (logged at WARNING by
    // the C entry / SQL function).
    bool ensure_trigger(oid_t source_oid);

    // drop_trigger removes the per-source trigger if present.
    // Idempotent: a second call with no trigger present is a no-op
    // (returns true). Returns false on SPI failure.
    bool drop_trigger(oid_t source_oid);

    // F008 trigger-failure stamp (rate-limited WARNING + COOLDOWN
    // transition). Wraps record_failure() with a per-OID rate limit
    // (kTriggerWarningRateLimitS = 60s default; see GUC
    // timeflux_mot.trigger.failure_mode for warn-vs-strict).
    // Returns true if a WARNING was emitted by THIS call (false if
    // suppressed by the rate limit).
    bool record_trigger_failure(oid_t source_oid, const MirrorBackendError& err);

    // ---- F022b: deferred-resync entry point ------------------------
    // mark_pending_resync(source_oid): the F012 event trigger path
    // (on_post_alter) calls this to defer the actual resync to
    // the next tick(). The event trigger context's SPI stack is
    // unreliable for DROP+CREATE (F012 follow-up notes "cache
    // lookup failed for foreign table"); doing the work in
    // tick()'s clean SPI context is the fix.
    //
    // The mark is a set entry; multiple mark calls for the same
    // OID are idempotent.
    void mark_pending_resync(oid_t source_oid);

    // take_pending_resync(source_oid): returns true if the source
    // was marked for deferred resync, removing the mark in the
    // same atomic step. decide() calls this at the very start
    // to drain the pending set; if true, the resync is done
    // inline (in tick()'s clean SPI context) and the rest of
    // the state-machine decision runs on the resynced state.
    bool take_pending_resync(oid_t source_oid);

    // ---- F014: M5 prune_to_fit entry point --------------------------
    // Force a HOT -> COLD transition for the given source. Used by
    // ResourceGuard::prune_to_fit to evict the coldest mirrors when
    // the registry is at capacity and a new promote is requested.
    //
    // The body is factored out of the inline demote path in decide()
    // (the HOT branch's `heat < idle OR expired` case). The factored
    // body is byte-for-byte identical to the inlined version. Idempotent
    // on a non-HOT source: returns true (a no-op demote is a successful
    // no-op). Returns false on backend failure (the action log is
    // stamped via record_failure).
    bool demote(oid_t source_oid);

    // ---- Failure translation (called by the SQL function on backend err)
    // Helper exposed for the M2 trigger fanout (F009) which catches
    // MirrorBackendError out-of-band and needs the same "stamp action
    // log + bump failures + go to COOLDOWN" semantics.
    void record_failure(oid_t source_oid, const MirrorBackendError& err);

private:
    // ---- Internal: state transitions ----------------------------------
    // Updates state_ + MirrorRecord (in TableRegistry) + appends to
    // recent_actions_. errcode=0 + note="" for success paths.
    void transition(oid_t source_oid, MirrorState new_state,
                    MirrorAction action, int32_t errcode, const char* note);

    // ---- Internal: build the mirror's qualified name from source_oid ----
    // In tests the name is set via register_source(... , qualified_name)
    // and stored in mirror_name_for_; here we just look it up.
    // Returns "" if the source has no recorded name (test-only path).
    const char* mirror_name_for(oid_t source_oid) const;

    // ---- Internal: monotonic microsecond clock ------------------------
    // Wall clock for state-machine timestamps. gettimeofday-based; F007
    // doesn't need high precision and avoids pulling in postgres.h.
    static ts_us current_time_us();

    TableRegistry*   reg_;
    IMirrorBackend*  backend_;

    // Authoritative per-source state. Diverges from
    // TableRegistry::MirrorRecord.state (which is a persisted snapshot
    // derived from pg_foreign_table) per M1 spec §Public interfaces.
    std::map<oid_t, MirrorState> state_;

    // Per-source consecutive failure counter. Bumped on any backend
    // throw; reset to 0 on a successful PROMOTE / REFRESH. The COOLDOWN
    // transition uses this to decide between transient (failures <
    // guc_cooldown_max_failures) and long (failures >=
    // guc_cooldown_max_failures) cool-down.
    std::map<oid_t, uint32_t>    failures_;

    // Per-source cached mirror_name + server_name (set by the
    // qualified-name overload of register_source). The OID-only
    // overload leaves these empty.
    std::map<oid_t, std::string> mirror_name_for_;
    std::map<oid_t, std::string> server_name_for_;

    // Per-source consecutive write peak (M5 use; F007 just declares).
    std::map<oid_t, uint32_t>    consecutive_write_peak_;

    // Per-source timestamp of the last WARNING emitted by
    // record_trigger_failure (F008). Used to rate-limit log spam at
    // kTriggerWarningRateLimitS seconds per OID. ts_us is the
    // gettimeofday() microsecond clock from current_time_us().
    std::map<oid_t, ts_us>       last_warn_us_;

    // Capped action log; old entries fall off the front when full.
    std::deque<ActionLogEntry>   recent_actions_;

    // F022b: set of OIDs marked by the F012 event trigger for
    // deferred resync. decide() drains the set on every tick.
    std::set<oid_t>              pending_resync_;
};

}  // namespace timeflux::mot

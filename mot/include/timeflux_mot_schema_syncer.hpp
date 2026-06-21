// include/timeflux_mot_schema_syncer.hpp
// M4 schema-syncer (post-ALTER + post-DROP event hooks).
//
//   SchemaSyncer is the orchestrator for M4 schema-drift handling.
//   It is invoked from two openGauss hook entry points:
//
//   1. F012: the PL/pgSQL event trigger tfp_mot_alter_end fires
//      on ddl_command_end for ALTER TABLE / ALTER FOREIGN TABLE.
//      The wrapper calls tfp_mot_sync_after_alter(oid) (C entry
//      in src/timeflux_mot_schema_syncer_og.cpp), which dispatches
//      to on_post_alter(oid) here.
//
//   2. F013: the object_access_hook (OAT_DROP) in
//      src/timeflux_mot_init_og.cpp's mot_obj_access function
//      fires when a table is dropped. F013 adds on_post_drop(oid)
//      to this class; the function signature is identical
//      (takes an OID, returns void, throws on failure).
//
//   The on_post_alter / on_post_drop bodies are pure C++ (no
//   postgres.h). They delegate to MirrorManager::resync(oid) (F012
//   adds this) and MirrorManager::unregister_source(oid) (F007
//   ships this) respectively, then invalidate the per-backend
//   TableRegistry cache via the tfp_mot.refresh_cache() SQL
//   function. The schema_sync_enabled GUC is checked in PL/pgSQL
//   (F012 SQL), NOT in C++ — the C entry is always called when
//   the GUC is on, and the PL/pgSQL wrapper early-returns when
//   the GUC is off.
//
//   Pure C++17; no postgres.h.
#pragma once

#include "timeflux_mot_types.hpp"   // oid_t

namespace timeflux::mot {

class SchemaSyncer {
public:
    SchemaSyncer() = default;
    ~SchemaSyncer() = default;

    // Disable copy (would alias the singleton's state).
    SchemaSyncer(const SchemaSyncer&)            = delete;
    SchemaSyncer& operator=(const SchemaSyncer&) = delete;

    // F012: handle ALTER TABLE on a registered source. Called from
    // the C entry tfp_mot_sync_after_alter(oid) which is invoked by
    // the PL/pgSQL event trigger wrapper. The body:
    //   1. Look up the OID in TableRegistry. If not present, return
    //      silently (the source isn't a mirror source — not our
    //      concern; the event trigger fires for ALL tables, not
    //      just our mirrored ones).
    //   2. Call MirrorManager::resync(source_oid) — wraps the old
    //      mirror DROP + new mirror CREATE in a SAVEPOINT mot_resync
    //      sub-transaction. On success: mirror state stays HOT
    //      (or transitions back to HOT if it was RESYNC).
    //      On failure: state goes to COOLDOWN, an action log entry
    //      is stamped with the sqlstate, the outer ALTER still
    //      commits.
    //   3. Refresh the per-backend TableRegistry cache so the new
    //      mirror_oid is visible to subsequent Router/Trigger
    //      lookups. The refresh window is < 10ms; during it the
    //      Router falls back to the source table (no ERROR).
    //
    // Throws std::runtime_error on internal errors (e.g. SPI
    // connect failure in the resync path). The C entry catches
    // and converts to ereport(WARNING, ...).
    void on_post_alter(oid_t source_oid);

    // F013: handle DROP TABLE on a registered source. Called from
    // the object_access_hook (OAT_DROP) chain via the C entry
    // wired in src/timeflux_mot_init_og.cpp's mot_obj_access
    // body. The body:
    //   1. Defensive guc_schema_sync_enabled check (the hook
    //      is unconditional, but the C entry re-checks for
    //      symmetry with F012's tfp_mot_sync_after_alter path).
    //   2. Look up the OID in TableRegistry. If not present,
    //      return silently (not a mirror source — the
    //      object_access_hook fires for ALL table drops, not
    //      just our mirrored ones).
    //   3. Call MirrorManager::unregister_source(source_oid) —
    //      drops the per-source trigger (idempotent — the
    //      trigger uninstall helper returns false when the
    //      source row is already gone from pg_class, which is
    //      the normal state at OAT_DROP time) + drops the
    //      mirror foreign table + erases the C++ state maps +
    //      removes the MirrorRecord from TableRegistry.
    //   4. Refresh the per-backend TableRegistry cache so the
    //      next router/trigger lookup doesn't see the stale
    //      MirrorRecord.
    //
    // Throws std::exception on internal errors. The hook body
    // in init_og.cpp catches and converts to ereport(WARNING, ...)
    // so the outer DROP TABLE always commits.
    void on_post_drop(oid_t source_oid);
};

}  // namespace timeflux::mot

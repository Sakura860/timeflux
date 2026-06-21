// include/timeflux_mot_types.hpp
// Public value types for tfp_mot. Pure C++17 — must not include postgres.h.
// Layout-stable: the byte-level size of MirrorRecord / ActionLogEntry is part
// of the per-backend cache ABI (read from / written to pg_foreign_table rows).
#pragma once

#include <cstdint>

namespace timeflux::mot {

using oid_t     = uint32_t;
using ts_us     = int64_t;
using version_t = uint32_t;

// ---- Mirror state machine (6 values: 5 from F001 spec + F018 REPOPULATE) -
enum class MirrorState : uint8_t {
    UNKNOWN     = 0,
    COLD        = 1,
    HOT         = 2,
    RESYNC      = 3,
    COOLDOWN    = 4,
    REPOPULATE,  // F018: post-MOT-restart rebuild
};

// ---- Mirror action verb (5 values: 4 from F001 + F018 REPOPULATE) ---------
enum class MirrorAction : uint8_t {
    PROMOTE    = 0,
    REFRESH    = 1,
    DEMOTE     = 2,
    NOOP       = 3,
    REPOPULATE,  // F018: rebuild mirror from source rows after MOT restart
};

// ---- Action log entry (ring buffer record) -------------------------------
struct ActionLogEntry {
    ts_us        ts;
    oid_t        table_oid;
    MirrorAction action;
    MirrorState  pre_state;
    MirrorState  post_state;
    int32_t      errcode;
    char         note[64];
};

// ---- Mirror registry record (one HOT source table) -----------------------
// Layout matches what F007's lazy_load() projects out of pg_foreign_table.
struct MirrorRecord {
    oid_t        source_oid;
    oid_t        mirror_oid;
    MirrorState  state;
    ts_us        last_promote_us;
    ts_us        expire_us;          // = last_promote_us + hot_ttl
    ts_us        cooldown_until_us;
    int32_t      last_errcode;
    char         mirror_name[64];    // openGauss NAMEDATALEN = 64
};

// ---- Spec-pinned constants (frozen by M0 unit tests) ---------------------
inline constexpr int    kMirrorStateCount        = 6;   // UNKNOWN/COLD/HOT/RESYNC/COOLDOWN/REPOPULATE
inline constexpr int    kMirrorActionCount       = 5;   // PROMOTE/REFRESH/DEMOTE/NOOP/REPOPULATE
inline constexpr int    kLogLevelWarning         = 2;   // align with guc_log_level default
inline constexpr MirrorState kStateMachineInitialState = MirrorState::UNKNOWN;
inline constexpr const char* kShmemRegionName          = "timeflux_predictor_shmem";
inline constexpr const char* kDefaultMirrorNameSuffix  = "__mot_mirror";
inline constexpr double       kDefaultHeatPromoteThreshold  = 0.1;
inline constexpr double       kDefaultHeatIdleThreshold     = 0.001;
inline constexpr int          kDefaultTtlSafetyMarginMin   = 5;
inline constexpr int          kDefaultMaxMirrors           = 32;
inline constexpr int          kDefaultStaleFallbackOffS    = 900;
inline constexpr const char* kMirrorFTOptionSource = "mot_mirror_source";
inline constexpr const char* kSavepointName        = "mot_resync";

// F007 — state machine + TableRegistry
inline constexpr int    kActionLogCap              = 1024; // deque cap for recent_actions_
inline constexpr int    kCooldownAfterFailureS     = 300;  // guc_cooldown_after_failure_s default
inline constexpr int    kCooldownMaxFailures       = 5;    // guc_cooldown_max_failures default
inline constexpr int    kStateTransitionTableSize  = 6;    // MirrorState enum size (alias of kMirrorStateCount)
inline constexpr int    kDecisionTableRows         = 11;   // M1 spec §Decision table row count
inline constexpr const char* kMotServerName        = "mot_server"; // FDW server name (F007 register_table)

// F008 — write-fanout trigger surface
inline constexpr const char* kTriggerNamePrefix      = "tfp_mot_mirror_write_"; // pg_trigger name prefix
inline constexpr int         kTriggerWarningRateLimitS = 60;                    // per-OID WARNING interval (seconds)
inline constexpr int         kTriggerFailureModeWarn   = 0;                     // guc_trigger_failure_mode enum value
inline constexpr int         kTriggerFailureModeStrict = 1;                     // guc_trigger_failure_mode enum value

// F009 — per-backend SPI connection cache key.
// The SpiConnection (defined in src/timeflux_mot_trigger_og.cpp) is keyed
// off the MotEngine instance pointer — each backend process has exactly
// one MotEngine singleton, so the pointer is a stable per-backend
// identity. Pinned here so reviewers can grep for it.
inline constexpr const char* kSpiCacheKey = "MotEngine::instance()"; // sentinel: actual key is the pointer value

// F010 — read-routing RTE rewriter (pure-C++ algorithm).
inline constexpr int kMaxRtableSizeForRewrite = 1024; // M3 spec §Spec-pinned constants; gate on list_length(rtable) > 1024 -> skip whole query
// kOperationSelect pins the router's "only rewrite SELECT queries" gate
// to the mock CmdType enum value. The real openGauss CmdType is
// CMD_SELECT=1 (src/include/nodes/parsenodes.h); the F010 mock enum
// mirrors that. F011's OG TU casts the real operation to the mock.
inline constexpr int kOperationSelect = 1; // CMD_SELECT (openGauss CmdType enum value; mock alias)
// kInvalidOid is the OID-sentinel for "no such OID" — openGauss's
// InvalidOid is 0. The router's algorithm checks rec->mirror_oid !=
// InvalidOid before rewriting. Used by MirrorManager (state == HOT
// check) and by F011's OG TU when checking the rewritten relid.
inline constexpr oid_t kInvalidOid = 0; // openGauss InvalidOid

// F011 — ExecutorStart_hook OG bridge (M3 read-routing).
// Per-OID rate limit for the router's fallback WARNING. The router
// emits a WARNING when an RTE in the rtable has an rtekind or relkind
// value outside the mock-enum range (e.g. a new RTEKind openGauss adds
// that we don't know about), or when the writeback fails. The map
// keyed by source OID lives in src/timeflux_mot_router_og.cpp (a
// SEPARATE map from F008's trigger-warning map in MirrorManager).
//
// Why a separate constant: the trigger warning is a per-row event
// in the M2 write-fanout path (DML time); the router warning is a
// per-query event in the M3 read-routing path (executor-start time).
// They never collide (different OIDs, different code paths), but
// naming the constants separately keeps the two warning systems
// discoverable.
inline constexpr int kHookFailureWarnRateLimitS = 60; // per-OID WARNING interval (seconds)

// F012 — M4 schema-sync (post-ALTER event-trigger path).
// The event trigger name. Registered in sql/tfp_mot--1.0.sql via
//   CREATE EVENT TRIGGER tfp_mot_alter_end ON ddl_command_end
//     WHEN TAG IN ('ALTER TABLE', 'ALTER FOREIGN TABLE')
//     EXECUTE PROCEDURE tfp_mot_alter_end_trigger_func();
// The PL/pgSQL wrapper tfp_mot_alter_end_trigger_func() then walks
// pg_event_trigger_ddl_commands() and calls the C entry
// tfp_mot_sync_after_alter(oid) for each DDL row with object_type='table'.
//
// Spec note: the M4 spec writes the constant as `kEventTriggerName` and
// the savepoint as `kResyncSavepointName`. F012 reuses the existing
// F007 constant `kSavepointName` for the savepoint (DRY: both are
// the literal "mot_resync"). The spec names diverge; the bytes don't.
inline constexpr const char* kEventTriggerName = "tfp_mot_alter_end";

// Per-source OID WARNING interval for resync failures. Distinct from
// the router's kHookFailureWarnRateLimitS and the trigger's
// kTriggerWarningRateLimitS — those are read-path / write-path
// warnings; this is the schema-sync path. Same numeric value (60s)
// by spec convention; different map, different semantic.
inline constexpr int kSchemaSyncRetryWarningRateLimitS = 60; // per-OID WARNING interval (seconds)

// F014 — M5 resource-guard prune batch size.
//   prune_to_fit() demotes the coldest existing mirrors until there's
//   room for the new promote. The spec's v0.1 ships batch=1 (one
//   demote per loop iteration) so the per-tick latency is bounded;
//   future M5 tuning can raise this for batched admin operations.
//   The value is referenced by ResourceGuard::prune_to_fit; the unit
//   test pins it via static_assert so a future maintainer who tries
//   to change the value sees the test fail.
inline constexpr int kPruneBatchSize = 1;

// F018: row count per SPI INSERT batch during repopulate. The mirror
// is a MOT table; batched INSERTs keep the per-statement lock window
// small. 1000 is conservative; can be tuned upward if the lock
// contention is shown to be negligible.
inline constexpr int kMirrorRepopulateBatchSize = 1000;

// ---- ABI size pins (mirror row contract) ---------------------------------
// Pinned to a snapshot of the layout on GCC 10.3 (openGauss bundled toolchain).
// If you change the field order, update these AND bump a version comment in
// TableRegistry::lazy_load.
static_assert(sizeof(MirrorRecord)   == 112, "MirrorRecord ABI drift");
static_assert(sizeof(ActionLogEntry) ==  88, "ActionLogEntry ABI drift");

}  // namespace timeflux::mot

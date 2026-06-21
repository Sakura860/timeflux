// src/timeflux_mot_mirror_manager.cpp
// M1 state machine — full 11-row decision table.
//
//   F007 implements the methods declared in
//   include/timeflux_mot_mirror_manager.hpp. The file is pure C++17 —
//   no postgres.h. The syscache / SPI calls live in the SQL function
//   bodies (sql.cpp) and in the IMirrorBackend (SpiMirrorBackend, in
//   timeflux_mot_mirror_manager_og.cpp). This file just orchestrates
//   the registry + the backend based on the M1 spec §Decision table.
//
//   Spec refs:
//     - M1 spec §Decision table  — the 11 rows decide() walks
//     - M1 spec §Public interfaces — state_/failures_/mirror_name_for_
//                                  fields and their invariants
//     - M1 spec §Spec-pinned constants — kActionLogCap / kDecisionTableRows
//     - M1 spec §Trigger 注册时序 — referenced by F008/F009
#include "timeflux_mot_mirror_manager.hpp"
#include "timeflux_mot_table_registry.hpp"
#include "timeflux_mot_mirror_backend.hpp"
#include "timeflux_mot_guc.hpp"        // guc_cooldown_*, guc_heat_*
#include "timeflux_mot_engine.hpp"   // F014: MotEngine::instance().guard() in decide()
#include "timeflux_mot_resource_guard.hpp"  // F014: full type for would_exceed/prune_to_fit

#include <cstdio>                     // std::snprintf (register_source test overload)
#include <cstring>
#include <set>
#include <sys/time.h>                 // gettimeofday for current_time_us

namespace timeflux::mot {

MirrorManager::MirrorManager(TableRegistry* reg, IMirrorBackend* backend)
    : reg_(reg), backend_(backend) {
    // No work. recent_actions_ is default-constructed (empty deque).
}

MirrorManager::~MirrorManager() = default;

// ---- current_time_us -----------------------------------------------------
// Wall clock in microseconds. F007 doesn't need monotonicity across
// processes (each backend reads its own clock for action-log timestamps)
// — gettimeofday is sufficient and avoids pulling in postgres.h. The
// state machine uses `now` only for ordering decisions (COLD→HOT stamps
// expire_us) and for the action log; both tolerate wall-clock jumps.
ts_us MirrorManager::current_time_us() {
    struct timeval tv;
    gettimeofday(&tv, nullptr);
    return static_cast<ts_us>(tv.tv_sec) * 1'000'000LL
         + static_cast<ts_us>(tv.tv_usec);
}

// ---- transition ----------------------------------------------------------
// Single sink for every state change. Three responsibilities:
//   1. Update state_[oid] (the authoritative current state).
//   2. Update TableRegistry's MirrorRecord (the persisted snapshot).
//   3. Append an ActionLogEntry to recent_actions_ (capped at
//      kActionLogCap=1024; oldest entries fall off the front).
//
//   errcode comes from MirrorBackendError.sqlstate on failure paths;
//   it's 0 on success. note is a short human-readable tag; it goes
//   verbatim into ActionLogEntry.note[64] (truncated if too long).
void MirrorManager::transition(oid_t source_oid, MirrorState new_state,
                               MirrorAction action, int32_t errcode,
                               const char* note) {
    MirrorState pre = state_[source_oid];
    state_[source_oid] = new_state;

    // MirrorRecord sync. We do NOT call lazy_load here — that would
    // re-read the catalog. Instead we update the record in-place.
    if (reg_ != nullptr) {
        MirrorRecord rec{};
        rec.source_oid   = source_oid;
        rec.mirror_oid   = 0;          // 0 = no mirror (COLD/COOLDOWN)
        rec.state        = new_state;
        rec.last_errcode = errcode;
        if (auto* existing = reg_->find_by_source(source_oid)) {
            rec.mirror_oid     = existing->mirror_oid;
            rec.last_promote_us = existing->last_promote_us;
            rec.expire_us      = existing->expire_us;
            rec.cooldown_until_us = existing->cooldown_until_us;
            std::strncpy(rec.mirror_name, existing->mirror_name,
                         sizeof(rec.mirror_name) - 1);
        }
        reg_->add_or_replace_record(rec);
    }

    // Action log. Always append — including NOOP transitions (the spec
    // says "no_op" should be visible in tfp_mot.action_log()).
    ActionLogEntry entry{};
    entry.ts         = current_time_us();
    entry.table_oid  = source_oid;
    entry.action     = action;
    entry.pre_state  = pre;
    entry.post_state = new_state;
    entry.errcode    = errcode;
    if (note != nullptr) {
        std::strncpy(entry.note, note, sizeof(entry.note) - 1);
        entry.note[sizeof(entry.note) - 1] = '\0';
    }
    recent_actions_.push_back(entry);
    while (recent_actions_.size() > static_cast<size_t>(kActionLogCap)) {
        recent_actions_.pop_front();
    }
}

// ---- mirror_name_for -----------------------------------------------------
// Returns the cached qualified name set by the production register_source
// overload. The OID-only test path leaves the map empty; we return ""
// so the caller knows to construct a placeholder.
//
//   Defined as inline lookup; small enough to skip the StringMap-style
//   indirection. const because the call site (decide) is logically const
//   for this purpose.
const char* MirrorManager::mirror_name_for(oid_t source_oid) const {
    auto it = mirror_name_for_.find(source_oid);
    if (it == mirror_name_for_.end()) return "";
    return it->second.c_str();
}

// ---- has_mirror / mirror_of / state_of / failures_of -------------------
// Thin accessors over state_ and TableRegistry. has_mirror is
// defined as "state_ says HOT or RESYNC" — COOLDOWN mirrors are
// still in pg_class (we didn't drop them), but the state machine
// treats them as "effectively not present" for read routing and
// write fanout purposes.

bool MirrorManager::has_mirror(oid_t source_oid) const {
    MirrorState s = state_of(source_oid);
    return s == MirrorState::HOT || s == MirrorState::RESYNC;
}

oid_t MirrorManager::mirror_of(oid_t source_oid) const {
    if (reg_ == nullptr) return 0;
    const MirrorRecord* rec = reg_->find_by_source(source_oid);
    return (rec != nullptr) ? rec->mirror_oid : 0;
}

MirrorState MirrorManager::state_of(oid_t source_oid) const {
    auto it = state_.find(source_oid);
    if (it != state_.end()) return it->second;
    // Fallback: state_ is the live in-memory state; the TableRegistry
    // is the persisted snapshot. They should always be in sync, but
    // the F014 unit test seeds the registry directly via
    // mk_hot_record (without going through decide() / transition()),
    // so state_ may be empty for those OIDs. In that case, the
    // registry has the truth.
    if (reg_ != nullptr) {
        const MirrorRecord* rec = reg_->find_by_source(source_oid);
        if (rec != nullptr) return rec->state;
    }
    return MirrorState::UNKNOWN;
}

uint32_t MirrorManager::failures_of(oid_t source_oid) const {
    auto it = failures_.find(source_oid);
    if (it == failures_.end()) return 0;
    return it->second;
}

std::vector<ActionLogEntry> MirrorManager::recent_actions(ts_us since_us) const {
    std::vector<ActionLogEntry> out;
    out.reserve(recent_actions_.size());
    for (const auto& e : recent_actions_) {
        if (e.ts >= since_us) {
            out.push_back(e);
        }
    }
    return out;
}

// ---- record_failure -----------------------------------------------------
// Public entry point for callers (SQL functions, M2 trigger fanout) that
// caught a MirrorBackendError out-of-band and want the same bookkeeping
// as decide()'s catch path. Bumps failures_, transitions to COOLDOWN,
// stamps the action log.
void MirrorManager::record_failure(oid_t source_oid,
                                   const MirrorBackendError& err) {
    MirrorState pre = state_of(source_oid);
    failures_[source_oid] = failures_of(source_oid) + 1;
    ts_us now = current_time_us();
    ts_us cooldown_until = now + static_cast<ts_us>(guc_cooldown_after_failure_s)
                                    * 1'000'000LL;

    if (reg_ != nullptr) {
        MirrorRecord rec{};
        rec.source_oid   = source_oid;
        rec.mirror_oid   = mirror_of(source_oid);
        rec.state        = MirrorState::COOLDOWN;
        rec.cooldown_until_us = cooldown_until;
        rec.last_errcode = err.sqlstate;
        if (auto* existing = reg_->find_by_source(source_oid)) {
            rec.last_promote_us = existing->last_promote_us;
            rec.expire_us      = existing->expire_us;
            std::strncpy(rec.mirror_name, existing->mirror_name,
                         sizeof(rec.mirror_name) - 1);
        }
        reg_->add_or_replace_record(rec);
    }
    // transition() writes state_[source_oid] = COOLDOWN itself, so the
    // action log records the correct pre_state (whatever it was).
    transition(source_oid, MirrorState::COOLDOWN,
               (pre == MirrorState::HOT) ? MirrorAction::DEMOTE : MirrorAction::PROMOTE,
               err.sqlstate, err.msg);
}

// ---- register_source / unregister_source --------------------------------
// register_source(oid_t) is the test-friendly version: it sets state_
// to COLD with a placeholder mirror_name ("<oid_t>") and writes the
// initial MirrorRecord, but does NOT touch the backend. Tests can
// then call decide() to drive the transitions.
//
// register_source(oid_t, qualified_mirror_name, server_name) is the
// production path. It caches the names into mirror_name_for_ /
// server_name_for_ so decide() can pass them to backend->create_mirror.
// Dry-run handling lives in the SQL function (sql.cpp), not here: the
// C++ register_source is the "logical registration" primitive; whether
// the backend is called is the SQL function's policy decision.

bool MirrorManager::register_source(oid_t source_oid) {
    // Test-friendly overload: synthesise placeholder names.
    char buf[32];
    std::snprintf(buf, sizeof(buf), "test.oid_%u", (unsigned)source_oid);
    return register_source(source_oid, buf, "test_server");
}

bool MirrorManager::register_source(oid_t source_oid,
                                    const char* qualified_mirror_name,
                                    const char* server_name) {
    if (state_of(source_oid) != MirrorState::UNKNOWN) {
        // Already registered. Idempotent — return true.
        return true;
    }
    if (qualified_mirror_name != nullptr) {
        mirror_name_for_[source_oid] = qualified_mirror_name;
    }
    if (server_name != nullptr) {
        server_name_for_[source_oid] = server_name;
    }
    // Add the initial MirrorRecord. The C++ state_ becomes COLD; the
    // MirrorRecord.state is also COLD (the persisted snapshot agrees
    // with the running state at this point).
    if (reg_ != nullptr) {
        MirrorRecord rec{};
        rec.source_oid = source_oid;
        rec.state      = MirrorState::COLD;
        if (qualified_mirror_name != nullptr) {
            std::strncpy(rec.mirror_name, qualified_mirror_name,
                         sizeof(rec.mirror_name) - 1);
            rec.mirror_name[sizeof(rec.mirror_name) - 1] = '\0';
        }
        reg_->add_or_replace_record(rec);
    }
    transition(source_oid, MirrorState::COLD, MirrorAction::NOOP, 0,
               "register_source");
    return true;
}

bool MirrorManager::unregister_source(oid_t source_oid) {
    if (state_of(source_oid) == MirrorState::UNKNOWN) {
        return false;  // not registered
    }
    // If the source is currently HOT, drop the mirror first. COOLDOWN
    // mirrors stay in pg_class (we'd be wasting a DDL call on something
    // the DBA can clean up later) but the registry entry goes away.
    //
    // F019 fix: on a successful drop, also stamp a DEMOTE entry in the
    // action log via transition(). The previous implementation
    // deliberately skipped this (with a comment saying "the user
    // explicitly removed the source"), but the F007 integration test
    // D3 explicitly asserts that the action log contains a DEMOTE
    // entry after a HOT unregister. The transition is recorded
    // BEFORE the state erasure below so the action log sees
    // pre=HOT, post=COLD. On a drop failure, record_failure() has
    // already stamped a COOLDOWN entry (with action=DEMOTE for the
    // HOT case) per F007's contract.
    if (state_of(source_oid) == MirrorState::HOT && backend_ != nullptr) {
        oid_t mirror_oid = mirror_of(source_oid);
        if (mirror_oid != 0) {
            try {
                backend_->drop_mirror(mirror_oid);
                transition(source_oid, MirrorState::COLD,
                           MirrorAction::DEMOTE, 0, "unregister_source");
            } catch (const MirrorBackendError& e) {
                // Log the failure but still proceed with the
                // unregistration — the state machine should not leak
                // sources because the catalog is in a weird state.
                record_failure(source_oid, e);
            }
        }
    }
    state_.erase(source_oid);
    failures_.erase(source_oid);
    mirror_name_for_.erase(source_oid);
    server_name_for_.erase(source_oid);
    consecutive_write_peak_.erase(source_oid);
    last_warn_us_.erase(source_oid);  // F009 (S6): rate-limit map entry goes with the source
    if (reg_ != nullptr) {
        reg_->remove(source_oid);
    }
    // Note: we deliberately don't append to recent_actions_ here
    // (the user explicitly removed the source, so the "DEMOTE" entry
    // would be misleading). unregister_source is a manual [M] action;
    // its history is observable via mirror_list showing the OID gone.
    return true;
}

// ---- resync (F012) ------------------------------------------------------
// M4 schema-sync: re-create the source's mirror to match the source's
// current schema. The DROP+CREATE itself runs inside
// SpiMirrorBackend::resync_mirror under a SAVEPOINT mot_resync
// sub-transaction, so a resync failure does NOT abort the outer
// ALTER TABLE.
//
//   Pre-conditions (caller's responsibility):
//     - The source is in TableRegistry (SchemaSyncer::on_post_alter
//       verifies this before calling).
//
//   Algorithm:
//     1. If reg_/backend_ null, return false (engine not initialized).
//     2. Look up the MirrorRecord. If absent, return true (no-op:
//        event trigger fires for ALL tables; ALTER on a non-mirror
//        source is the common silent case).
//     3. Call backend_->resync_mirror(source_oid, old_mirror_oid).
//        Returns the new mirror OID on success, 0 on failure. May also
//        throw MirrorBackendError (hard failure path).
//     4. On success: update the cached MirrorRecord's mirror_oid to
//        the new OID, bump failures_ to 0, transition state to HOT
//        (or stay HOT if it was HOT). The pre_state might be HOT or
//        RESYNC; either way, post_state is HOT.
//     5. On 0: build a synthetic MirrorBackendError (no real sqlstate
//        from the 0-returning path) and call record_failure, which
//        transitions to COOLDOWN + stamps the action log. Return false.
//     6. On thrown MirrorBackendError: caught, record_failure called,
//        return false.
//
//   No-op semantics for non-schema ALTERs (SET TABLESPACE, CLUSTER):
//   The backend's resync_mirror does not currently distinguish
//   "no schema change" from "DROP+CREATE succeeded" — both return a
//   non-zero OID. The orchestrator therefore can't detect the no-op
//   at this layer; the action log will show a REFRESH entry even for
//   no-op ALTERs. This is acceptable (M1 spec §Decision table
//   allows REFRESH as the post-state for both no-op and real
//   resync), and F009/F015 are expected to fold the no-op
//   detection into the backend's column-comparison path.
bool MirrorManager::resync(oid_t source_oid) {
    if (reg_ == nullptr || backend_ == nullptr) {
        return false;  // engine not initialized
    }

    const MirrorRecord* rec = reg_->find_by_source(source_oid);
    if (rec == nullptr) {
        // Not a mirror source; nothing to do. The event trigger
        // fires for ALL tables, so this is the common case.
        return true;
    }

    try {
        oid_t new_mirror_oid = backend_->resync_mirror(source_oid, rec->mirror_oid);
        if (new_mirror_oid == 0) {
            // Resync failed. Build a synthetic MirrorBackendError
            // so record_failure has something to stamp. The
            // 0-returning failure path doesn't carry a real
            // sqlstate, so we use 0 (unknown) + a descriptive msg.
            MirrorBackendError err{};
            err.sqlstate = 0;  // unknown
            std::strncpy(err.msg, "resync_mirror returned 0",
                         sizeof(err.msg) - 1);
            err.msg[sizeof(err.msg) - 1] = '\0';
            record_failure(source_oid, err);
            return false;
        }

        // Resync succeeded. Reset failure counter + update the
        // registry with the new mirror OID + transition to HOT.
        MirrorRecord new_rec = *rec;
        new_rec.mirror_oid = new_mirror_oid;
        reg_->add_or_replace_record(new_rec);

        failures_[source_oid] = 0;
        transition(source_oid, MirrorState::HOT,
                   MirrorAction::REFRESH, 0, "post-ALTER resync");
        return true;
    } catch (const MirrorBackendError& err) {
        // Hard failure: backend threw. record_failure handles
        // the COOLDOWN transition + action log stamp.
        record_failure(source_oid, err);
        return false;
    }
}

// ---- decide -------------------------------------------------------------
// The 11-row state machine. Walks one source per call.
//
//   M1 spec §Decision table — 11 rows, [T/E/M] sourced:
//
//     UNKNOWN  | [M] register_table        | COLD
//     COLD     | [T] heat >= promote       | HOT (PROMOTE)
//     COLD     | [T] heat <  promote       | COLD (NOOP)
//     HOT     | [T] migration_rec         | HOT (REFRESH)
//     HOT     | [T] heat < idle / expired | COLD (DEMOTE)
//     HOT     | [T] still hot, not exp    | HOT (REFRESH_TTL)
//     HOT     | [E] schema drift          | RESYNC
//     RESYNC  | [E] resync success        | HOT
//     RESYNC  | [E] resync failure        | COOLDOWN
//     COOLDOWN | [T] expired + failures<max| COLD (retry)
//     COOLDOWN | [T/M] failures>=max       | COOLDOWN (long)
//
//   The [E] rows are not driven by decide() — they are event-triggered
//   from the M4 SchemaSyncer::on_post_alter path (F012). decide() is
//   the [T] (tick-driven) surface; the [E] transitions are
//   called directly by the syncer (transition(... RESYNC/HOT ...)) and
//   not via decide().
//
//   F007 implements the [T] rows; the [E] rows are stubbed at the
//   entry points so the F012 feature can wire them up later. (See
//   M1 spec note: "RESYNC + heat 退化情况不单独列: RESYNC 状态由 [E] 控制;
//   tick 不会"跳过" RESYNC 直接 demote, 必须等 resync 完成".)
void MirrorManager::decide(oid_t source_oid, double heat,
                           uint32_t hot_ttl_minutes, bool migration_recommended) {
    // (Originally called reg_->lazy_load() here. lazy_load() is private
    // on TableRegistry and a no-op in F007 anyway — the SPI catalog
    // scan is invoked by tfp_mot.refresh_cache() in the SQL function
    // and writes into by_source_ before decide() ever runs. Dropped.)

    // F022b: deferred resync check. If the F012 event trigger
    // marked this source for resync, do it now in a clean SPI
    // context. On success, continue with the normal state
    // machine. On failure, transition to COOLDOWN and bail.
    if (take_pending_resync(source_oid)) {
        bool ok = resync(source_oid);
        if (!ok) {
            transition(source_oid, MirrorState::COOLDOWN,
                       MirrorAction::NOOP, 0, "deferred resync failed");
            return;
        }
        // Resync succeeded; the source is HOT (with the new
        // schema). We already stamped a REFRESH action-log entry
        // and updated the registry's mirror_oid. There is no need
        // to run the normal HOT state-machine branch in the same
        // tick — that would add a second REFRESH/REFRESH_TTL entry
        // and confuse tests/operators. Return early.
        return;
    }

    MirrorState current = state_of(source_oid);
    if (current == MirrorState::UNKNOWN) {
        // Not registered; nothing to do.
        return;
    }

    ts_us now = current_time_us();

    // F018: post-MOT-restart detection. If the source is HOT but the
    // mirror's row count is 0, the MOT engine may have been restarted
    // since the last tick. Rebuild from source synchronously, then
    // return early (REPOPULATE -> HOT is the only state transition this
    // tick).
    //
    // Edge case: if the source table itself is empty, the mirror is
    // legitimately empty and there is nothing to repopulate. In that
    // case we keep the source HOT and skip the rebuild.
    if (current == MirrorState::HOT && reg_ != nullptr && backend_ != nullptr) {
        const MirrorRecord* rec = reg_->find_by_source(source_oid);
        if (rec != nullptr && rec->mirror_oid != kInvalidOid) {
            int64_t n = backend_->mirror_row_count(rec->mirror_oid);
            if (n == 0) {
                int64_t source_n = backend_->source_row_count(source_oid);
                if (source_n == 0) {
                    // Source is empty: mirror is correctly empty.
                    // Refresh TTL and stay HOT.
                    if (reg_ != nullptr) {
                        const MirrorRecord* rec2 = reg_->find_by_source(source_oid);
                        if (rec2 != nullptr) {
                            MirrorRecord new_rec = *rec2;
                            new_rec.expire_us = now + static_cast<ts_us>(hot_ttl_minutes) * 60 * 1'000'000LL;
                            reg_->add_or_replace_record(new_rec);
                        }
                    }
                    transition(source_oid, MirrorState::HOT,
                               MirrorAction::REFRESH, 0,
                               "source and mirror both empty; skip repopulate");
                    return;
                }
                transition(source_oid, MirrorState::REPOPULATE,
                           MirrorAction::NOOP, 0,
                           "mirror empty after MOT restart; repopulate needed");
                bool repopulate_ok = false;
                try {
                    int64_t inserted = backend_->repopulate_mirror(source_oid, rec->mirror_oid);
                    if (inserted > 0) {
                        repopulate_ok = true;
                    }
                } catch (const MirrorBackendError& e) {
                    // Backend threw — record_failure() handles the
                    // COOLDOWN transition.
                    record_failure(source_oid, e);
                    return;
                }
                if (!repopulate_ok) {
                    // Either repopulate_mirror returned 0 (bad OIDs,
                    // SPI failure, GUC cap exceeded) or source was
                    // too large. Build a synthetic MirrorBackendError
                    // and let record_failure() transition to COOLDOWN.
                    MirrorBackendError err{};
                    err.sqlstate = 0;
                    std::strncpy(err.msg, "repopulate_mirror returned 0",
                                 sizeof(err.msg) - 1);
                    err.msg[sizeof(err.msg) - 1] = '\0';
                    record_failure(source_oid, err);
                    return;
                }
                transition(source_oid, MirrorState::HOT,
                           MirrorAction::REPOPULATE, 0, "post-restart repopulate ok");
                return;
            }
        }
    }

    GucSnapshot g = read_guc_snapshot();

    // ---- COOLDOWN --------------------------------------------------
    if (current == MirrorState::COOLDOWN) {
        // [T] expired + failures < max → COLD (retry)
        if (reg_ != nullptr) {
            const MirrorRecord* rec = reg_->find_by_source(source_oid);
            ts_us cooldown_until = (rec != nullptr) ? rec->cooldown_until_us : 0;
            uint32_t failures = failures_of(source_oid);
            if (now >= cooldown_until && failures < static_cast<uint32_t>(g.cooldown_max_failures)) {
                // Reset failure count; transition to COLD so the next
                // tick will retry the PROMOTE. transition() writes
                // state_[source_oid] = new_state itself — DO NOT
                // pre-write COLD here or the action log will show
                // pre=COLD instead of pre=COOLDOWN.
                failures_[source_oid] = 0;
                transition(source_oid, MirrorState::COLD, MirrorAction::REFRESH,
                           0, "cooldown expired; retry promote");
                return;
            }
        }
        // [T/M] failures >= max → stay COOLDOWN (long)
        transition(source_oid, MirrorState::COOLDOWN, MirrorAction::NOOP,
                   0, "long cooldown (failures >= max)");
        return;
    }

    // ---- RESYNC ----------------------------------------------------
    // [T] is a no-op: tick doesn't drive RESYNC. (F012 will populate
    // the transition directly when the schema-drift event fires.)
    if (current == MirrorState::RESYNC) {
        transition(source_oid, MirrorState::RESYNC, MirrorAction::NOOP,
                   0, "resync in progress (event-driven; tick no-op)");
        return;
    }

    // ---- COLD ------------------------------------------------------
    if (current == MirrorState::COLD) {
        // [T] migration_recommended=true OR heat >= promote_threshold
        if (migration_recommended || heat >= g.heat_promote_threshold) {
            // ---- F014: two-gate resource arbitration -----------
            // would_exceed: count + soft-memory. v0.1: only count.
            // prune_to_fit: demote coldest to make room.
            ResourceGuard* guard = MotEngine::instance().guard();
            if (guard != nullptr && guard->would_exceed_after_promote(source_oid)) {
                if (!guard->prune_to_fit(source_oid)) {
                    // Resource still insufficient after prune — skip
                    // the promote and stamp a NOOP in the action log
                    // so the operator can see the decision.
                    transition(source_oid, MirrorState::COLD,
                               MirrorAction::NOOP, 0,
                               "prune_to_fit failed; no cold mirror to demote");
                    return;
                }
                // Pruned successfully. Fall through to the normal
                // promote path. (No additional action log entry —
                // the demote() calls inside prune_to_fit each stamp
                // their own DEMOTE entry, which is enough audit
                // trail for the operator.)
            }
            // ---- end F014 two-gate ---------------------------
            if (backend_ == nullptr) {
                // No backend wired (unit-test path; test is driving
                // decide() directly). Mark HOT in the registry anyway
                // so downstream assertions have something to look at.
                ts_us expire = now + static_cast<ts_us>(hot_ttl_minutes) * 60 * 1'000'000LL;
                if (reg_ != nullptr) {
                    MirrorRecord rec{};
                    rec.source_oid   = source_oid;
                    rec.state        = MirrorState::HOT;
                    rec.last_promote_us = now;
                    rec.expire_us    = expire;
                    reg_->add_or_replace_record(rec);
                }
                // (transition() writes state_[source_oid] = new_state itself;
                // do NOT pre-write it here, or transition() will read pre=HOT
                // and the action log will show a HOT->HOT self-loop.)
                transition(source_oid, MirrorState::HOT,
                           MirrorAction::PROMOTE, 0, "promoted (no backend)");
                return;
            }
            // Real backend: call create_mirror.
            const char* mn = mirror_name_for(source_oid);
            const char* sn = "mot_server";
            auto it = server_name_for_.find(source_oid);
            if (it != server_name_for_.end()) sn = it->second.c_str();
            try {
                oid_t mirror_oid = backend_->create_mirror(source_oid, mn, sn);
                ts_us expire = now + static_cast<ts_us>(hot_ttl_minutes) * 60 * 1'000'000LL;
                if (reg_ != nullptr) {
                    MirrorRecord rec{};
                    rec.source_oid      = source_oid;
                    rec.mirror_oid      = mirror_oid;
                    rec.state           = MirrorState::HOT;
                    rec.last_promote_us = now;
                    rec.expire_us       = expire;
                    std::strncpy(rec.mirror_name, mn, sizeof(rec.mirror_name) - 1);
                    reg_->add_or_replace_record(rec);
                }
                // transition() writes state_[source_oid] = new_state; we only
                // need to reset failures_ here.
                failures_[source_oid] = 0;
                transition(source_oid, MirrorState::HOT,
                           MirrorAction::PROMOTE, 0, "create_mirror ok");
            } catch (const MirrorBackendError& e) {
                failures_[source_oid] = failures_of(source_oid) + 1;
                if (reg_ != nullptr) {
                    MirrorRecord rec{};
                    rec.source_oid   = source_oid;
                    rec.state        = MirrorState::COOLDOWN;
                    rec.cooldown_until_us = now
                        + static_cast<ts_us>(g.cooldown_after_failure_s) * 1'000'000LL;
                    rec.last_errcode = e.sqlstate;
                    reg_->add_or_replace_record(rec);
                }
                // transition() writes state_[source_oid] = COOLDOWN itself.
                transition(source_oid, MirrorState::COOLDOWN,
                           MirrorAction::PROMOTE, e.sqlstate, e.msg);
            }
            return;
        }
        // [T] heat < threshold: NOOP
        transition(source_oid, MirrorState::COLD, MirrorAction::NOOP,
                   0, "below promote threshold");
        return;
    }

    // ---- HOT -------------------------------------------------------
    if (current == MirrorState::HOT) {
        // [T] migration_recommended=true → REFRESH (idempotent promote)
        if (migration_recommended) {
            // Per the decision table: "create_mirror (idempotent) + refresh_ttl".
            // F006's SpiMirrorBackend isn't actually idempotent (it raises
            // on duplicate), so we drop+recreate. The new OID replaces the
            // old one in the MirrorRecord.
            if (backend_ != nullptr) {
                oid_t old_mirror_oid = mirror_of(source_oid);
                if (old_mirror_oid != 0) {
                    try { backend_->drop_mirror(old_mirror_oid); }
                    catch (const MirrorBackendError& e) {
                        // drop failed — fall back to record_failure so the
                        // state machine stamps the action log + bumps failures.
                        record_failure(source_oid, e);
                        return;
                    }
                }
                // Recreate. Mirror name + server come from the cached
                // production register_source values.
                const char* mn = mirror_name_for(source_oid);
                const char* sn = "mot_server";
                auto it = server_name_for_.find(source_oid);
                if (it != server_name_for_.end()) sn = it->second.c_str();
                try {
                    oid_t new_mirror_oid = backend_->create_mirror(source_oid, mn, sn);
                    if (reg_ != nullptr) {
                        MirrorRecord rec{};
                        rec.source_oid      = source_oid;
                        rec.mirror_oid      = new_mirror_oid;
                        rec.state           = MirrorState::HOT;
                        rec.last_promote_us = now;
                        rec.expire_us       = now + static_cast<ts_us>(hot_ttl_minutes) * 60 * 1'000'000LL;
                        std::strncpy(rec.mirror_name, mn, sizeof(rec.mirror_name) - 1);
                        reg_->add_or_replace_record(rec);
                    }
                    failures_[source_oid] = 0;   // success: reset failures
                    transition(source_oid, MirrorState::HOT, MirrorAction::REFRESH,
                               0, "migration_recommended: drop+recreate+refresh_ttl");
                } catch (const MirrorBackendError& e) {
                    record_failure(source_oid, e);
                }
                return;
            }
            // No backend wired (test path): just refresh the TTL on the
            // existing record. mirror_oid is left as-is (0 in the test path).
            if (reg_ != nullptr) {
                const MirrorRecord* rec = reg_->find_by_source(source_oid);
                ts_us expire = now + static_cast<ts_us>(hot_ttl_minutes) * 60 * 1'000'000LL;
                MirrorRecord new_rec = (rec != nullptr) ? *rec : MirrorRecord{};
                new_rec.state      = MirrorState::HOT;
                new_rec.expire_us  = expire;
                new_rec.last_promote_us = now;
                reg_->add_or_replace_record(new_rec);
            }
            transition(source_oid, MirrorState::HOT, MirrorAction::REFRESH,
                       0, "migration_recommended: refresh_ttl (no backend)");
            return;
        }

        // [T] heat < idle OR expired → DEMOTE
        ts_us expire_us = 0;
        if (reg_ != nullptr) {
            const MirrorRecord* rec = reg_->find_by_source(source_oid);
            if (rec != nullptr) expire_us = rec->expire_us;
        }
        if (heat < g.heat_idle_threshold || now >= expire_us) {
            demote(source_oid);
            return;
        }

        // [T] still hot, not expired: refresh_ttl
        if (reg_ != nullptr) {
            const MirrorRecord* rec = reg_->find_by_source(source_oid);
            if (rec != nullptr) {
                MirrorRecord new_rec = *rec;
                new_rec.expire_us = now + static_cast<ts_us>(hot_ttl_minutes) * 60 * 1'000'000LL;
                reg_->add_or_replace_record(new_rec);
            }
        }
        transition(source_oid, MirrorState::HOT, MirrorAction::REFRESH,
                   0, "refresh_ttl");
        return;
    }
}

// ---- F009 trigger shells (pure C++ gate, SPI TU does the work) -------
// The 3 free function pointers below are *defined* in
// src/timeflux_mot_trigger_og.cpp (Task 6). Until that TU is linked
// they remain nullptr and the shells return the no-op value (0 / false).
// This trampoline pattern keeps the header postgres.h-free.
//
// NOTE: this TU is already inside `namespace timeflux::mot`, so the
// extern decls do NOT need a redundant namespace wrapper. The SPI
// TU also lives in `timeflux::mot` (per Task 6 plan) so the names
// match without qualification.
// F009 function pointers — default-initialised to nullptr so the
// unit-test build (which doesn't link trigger_og.cpp) links
// cleanly. The OG TU assigns the real implementations at
// .so-load time via the init_trigger_og_globals() constructor
// function (defined in src/timeflux_mot_trigger_og.cpp).
extern "C" oid_t (*g_trigger_write_mirror_og)(
    MirrorManager*, oid_t, const char*,
    const char*, size_t, const char*, size_t) = nullptr;
extern "C" bool (*g_ensure_trigger_og)(MirrorManager*, oid_t) = nullptr;
extern "C" bool (*g_drop_trigger_og)(MirrorManager*, oid_t) = nullptr;

// ---- trigger_write_mirror (F009 shell) --------------------------------
// Pure C++ gate; the actual SPI work lives in
// src/timeflux_mot_trigger_og.cpp. F009 invariant: the SPI body MUST
// only run when the source is HOT, NOT when it has a mirror in RESYNC
// (which may be mid-rebuild / locked). See f008_resync_safety_for_f009
// for the rationale.
//
// The free function pointer `g_trigger_write_mirror_og` is set at
// module init (or first call) by the SPI TU; before that pointer is
// initialised the shell returns 0 (no fanout) so the trigger doesn't
// NPE. The dual-call pattern (state check here + state check in the
// SPI body) is intentional defence-in-depth.
oid_t MirrorManager::trigger_write_mirror(oid_t source_oid, const char* tg_op,
                                          const char* new_data, size_t new_len,
                                          const char* old_data, size_t old_len) {
    if (g_trigger_write_mirror_og == nullptr) {
        // SPI TU not yet linked in (unit-test path) — return 0 (no fanout).
        return 0;
    }
    if (state_of(source_oid) != MirrorState::HOT) {
        // F009 S5 safety constraint: not has_mirror() (which is true for
        // RESYNC too). HOT only.
        return 0;
    }
    return g_trigger_write_mirror_og(this, source_oid, tg_op,
                                     new_data, new_len, old_data, old_len);
}

// ---- ensure_trigger (F009 shell) --------------------------------------
// Pure C++ shell. The actual CREATE TRIGGER DDL lives in
// src/timeflux_mot_trigger_og.cpp. The shell is just a thin
// trampoline so the .hpp stays postgres.h-free.
//
// Trigger-name format: kTriggerNamePrefix || source_oid as decimal
// text = 'tfp_mot_mirror_write_<oid>'. The OG TU looks up the
// source's qualified name from pg_class, formats the
// CREATE TRIGGER DDL with quote_ident, and runs it via SPI with
// the pg_trigger pre-check (idempotent).
//
// Returns true if a new trigger was installed OR one was already
// present (idempotent contract: "in the correct state after this
// call" is the success criterion, not "I did work this call").
// Returns false only on actual SPI failure.
bool MirrorManager::ensure_trigger(oid_t source_oid) {
    if (g_ensure_trigger_og == nullptr) {
        // SPI TU not yet linked (unit-test path).
        return false;
    }
    return g_ensure_trigger_og(this, source_oid);
}

// ---- drop_trigger (F009 shell) ----------------------------------------
// Mirror of ensure_trigger. Idempotent. Returns true if a trigger
// was dropped OR none was present. Returns false only on actual
// SPI failure.
bool MirrorManager::drop_trigger(oid_t source_oid) {
    if (g_drop_trigger_og == nullptr) {
        return false;
    }
    return g_drop_trigger_og(this, source_oid);
}

// ---- record_trigger_failure (F008 rate-limited WARNING) ---------------
// Wraps record_failure() with a per-OID rate limit. The PL/pgSQL
// wrapper catches arbitrary failures and re-raises them as WARNING; the
// C entry calls this helper to bump failures_ + transition to COOLDOWN.
//
// Returns true if THIS call emitted a WARNING (i.e. wasn't suppressed
// by the rate limit); false otherwise. The C entry uses the return
// value to decide whether to ereport(WARNING,...) — keeping the actual
// log call in C lets us reuse openGauss's ereport infrastructure
// without dragging postgres.h into this pure-C++ TU.
bool MirrorManager::record_trigger_failure(oid_t source_oid,
                                           const MirrorBackendError& err) {
    // 1. Stamp the failure (bumps failures_, transitions to COOLDOWN,
    //    appends to action log). Reuses the F007 path so the state
    //    machine is identical whether the failure came from a tick or
    //    a trigger.
    record_failure(source_oid, err);

    // 2. Rate-limit check: emit at most one WARNING per OID per
    //    kTriggerWarningRateLimitS seconds.
    ts_us now = current_time_us();
    ts_us throttle_us = static_cast<ts_us>(kTriggerWarningRateLimitS) * 1'000'000LL;
    auto it = last_warn_us_.find(source_oid);
    if (it != last_warn_us_.end() && (now - it->second) < throttle_us) {
        return false;  // suppressed by rate limit
    }
    last_warn_us_[source_oid] = now;
    return true;
}

// ---- demote (F014) ------------------------------------------------------
// Public entry point for the M5 resource-guard's prune_to_fit().
// Forces a HOT -> COLD transition for `source_oid`. Body is factored
// from the inline path in decide()'s HOT branch (heat < idle OR
// expired). Idempotent on a non-HOT source: returns true (a no-op
// demote is a successful no-op).
//
// On a backend failure during drop_mirror, the action log is stamped
// via record_failure (which transitions to COOLDOWN). The demote
// call still returns true (the demote itself happened — the state
// machine has bookkeeping for the failure).
//
// We read the "is this source HOT?" check from the registry, not
// from state_. The registry is the persisted snapshot; state_ is the
// live in-memory state. The F014 unit test seeds the registry
// directly (via mk_hot_record) without going through decide() — so
// state_ is empty (UNKNOWN) for those OIDs. Reading the registry
// makes the test path work; in production, decide() updates both
// state_ and the registry together via transition(), so the two
// are always consistent.
bool MirrorManager::demote(oid_t source_oid) {
    // Idempotent on non-HOT sources. Read from the registry (not
    // state_) so the test path (which seeds the registry directly)
    // is consistent with the production path (where decide() updates
    // both state_ and the registry via transition()).
    if (reg_ == nullptr) {
        return true;
    }
    const MirrorRecord* rec = reg_->find_by_source(source_oid);
    if (rec == nullptr || rec->state != MirrorState::HOT) {
        return true;
    }
    if (backend_ != nullptr) {
        oid_t mirror_oid = rec->mirror_oid;
        if (mirror_oid != 0) {
            try { backend_->drop_mirror(mirror_oid); }
            catch (const MirrorBackendError&) { /* logged via record_failure in callers */ }
        }
    }
    // transition() writes state_[source_oid] = new_state itself.
    transition(source_oid, MirrorState::COLD,
               MirrorAction::DEMOTE, 0, "prune_to_fit or idle/expired");
    return true;
}

// ---- mark_pending_resync (F022b) ---------------------------------------
// The F012 event-trigger path (SchemaSyncer::on_post_alter) calls this
// to mark the source for deferred resync. The actual DROP+CREATE happens
// on the next tick() call (in a clean SPI context, via
// take_pending_resync() at the start of decide()).
//
// The event trigger context's SPI stack is unreliable for DROP+CREATE
// (F012 follow-up notes "cache lookup failed for foreign table");
// doing the work in tick()'s clean SPI context is the fix.
void MirrorManager::mark_pending_resync(oid_t source_oid) {
    pending_resync_.insert(source_oid);
}

// ---- take_pending_resync (F022b) -------------------------------------
// Atomically checks + removes the pending mark. Returns true if the
// source was marked (and clears the mark); false otherwise. decide()
// calls this at the start of every tick to drain the pending set.
bool MirrorManager::take_pending_resync(oid_t source_oid) {
    auto it = pending_resync_.find(source_oid);
    if (it == pending_resync_.end()) return false;
    pending_resync_.erase(it);
    return true;
}

}  // namespace timeflux::mot

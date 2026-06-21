// src/timeflux_mot_resource_guard.cpp
// F014 — M5 resource-guard algorithm (pure C++).
//
//   Two public methods, both called by MirrorManager::decide() just
//   before the promote path:
//
//     would_exceed_after_promote(oid)
//       Returns true if promoting `oid` would push the HOT-mirror
//       count past guc_resource_max_mirrors, OR if the MOT soft
//       memory limit is reached. v0.1: only the count gate matters;
//       mot_soft_limit_reached() always returns false (F015 stub).
//
//     prune_to_fit(target_oid)
//       Walks the TableRegistry's HOT records, sorts them by
//       heat ascending (coldest first; heat comes from the
//       heat-lookup function pointer), and demotes up to
//       `cap` of them per call (kPruneBatchSize=1 per iteration).
//       The target_oid itself is SKIPPED — we don't prune
//       ourselves before we promote. Bounded per-call latency
//       means the caller may need to retry the promote if
//       would_exceed_after_promote still returns true after one
//       prune_to_fit call (the G2/G7 integration test exercises
//       exactly this: 5 sources at cap=2 → 2 HOT after one tick).
//       Returns true if at least one mirror was demoted (caller
//       should retry the promote); false if the registry was
//       exhausted (caller should give up — ActionLog: 'prune_to_fit
//       failed; no cold mirror to demote').
//
//   mot_soft_limit_reached() is a one-liner that calls the
//   g_mot_soft_limit_reached_og function pointer (or returns false
//   if the pointer is null — unit-test path; the production
//   init_resource_guard_og_globals() assigns the pointer at .so-load
//   time).
//
//   Pure C++ — no postgres.h. The MirrorManager::demote(oid) call
//   delegates the actual demote (state transition + backend drop +
//   action log) to the state machine, which already owns the
//   transition logic (factored out by F014 Task 6).
#include "timeflux_mot_resource_guard.hpp"
#include "timeflux_mot_table_registry.hpp"
#include "timeflux_mot_mirror_manager.hpp"
#include "timeflux_mot_mirror_backend.hpp"   // MirrorBackendError
#include "timeflux_mot_types.hpp"
#include "timeflux_mot_guc.hpp"              // guc_resource_max_mirrors

#include <algorithm>
#include <cstddef>
#include <vector>

namespace timeflux::mot {

// ---- g_mot_soft_limit_reached_og default ---------------------------------
// F015 stub function pointer. Declared `extern` in
// include/timeflux_mot_resource_guard.hpp; the production .so
// reassigns this pointer at .so-load time via
// init_resource_guard_og_globals() in
// src/timeflux_mot_resource_guard_og.cpp. The default-initialised
// nullptr here lets the unit-test build (which doesn't link
// resource_guard_og.cpp) link cleanly: the resource guard's
// mot_soft_limit_reached() method checks for nullptr and returns
// false. Same pattern as the F008/F009 function pointers
// (g_trigger_write_mirror_og / g_ensure_trigger_og / g_drop_trigger_og)
// in timeflux_mot_mirror_manager.cpp.
extern "C" bool (*g_mot_soft_limit_reached_og)() = nullptr;

// ---- mot_soft_limit_reached (F015 stub, called by the second gate) ---
// In v0.1 the real pg_stat_foreign_tables probe is deferred. The
// function pointer g_mot_soft_limit_reached_og is assigned at
// .so-load time by init_resource_guard_og_globals() in
// src/timeflux_mot_resource_guard_og.cpp; the v0.1 target also
// returns false (the stub is identical to "no pointer assigned"
// in observable behavior).
//
// Defined here, NOT in the _og.cpp, so the pure-C++ build's
// ResourceGuard class has a body. The .hpp declares the function
// pointer with default = nullptr (per F008/F009 pattern), so a
// missing assignment is safe.
bool ResourceGuard::mot_soft_limit_reached() const {
    if (g_mot_soft_limit_reached_og == nullptr) {
        return false;  // unit-test build; the real _og target also
                       // returns false in v0.1.
    }
    return g_mot_soft_limit_reached_og();
}

// ---- would_exceed_after_promote (the first gate) ----------------------
// Returns true iff:
//   - the registry has at least guc_resource_max_mirrors HOT records, OR
//   - mot_soft_limit_reached() returns true (v0.1: always false).
//
// The first check is independent of the source OID: the spec says
// the cap is global (32 mirrors total), not per-source. A second
// promote of any OID that would push the count past the cap is
// rejected; the caller is expected to call prune_to_fit next.
bool ResourceGuard::would_exceed_after_promote(oid_t /*source_oid*/) const {
    if (reg_ == nullptr) {
        // Default-ctor path (unit test) — no registry wired; the
        // caller hasn't registered any mirrors, so no promote can
        // exceed. Return false to allow the caller's path to
        // proceed (it'll fail at the backend anyway, but that's
        // not the guard's concern).
        return false;
    }
    // Second gate: MOT soft memory limit. v0.1 always false.
    if (mot_soft_limit_reached()) {
        return true;
    }
    // First gate: count HOT records in the registry.
    int hot_count = 0;
    for (oid_t src : reg_->all_sources()) {
        const MirrorRecord* rec = reg_->find_by_source(src);
        if (rec != nullptr && rec->state == MirrorState::HOT) {
            ++hot_count;
        }
    }
    return hot_count >= guc_resource_max_mirrors;
}

// ---- prune_to_fit (the forced-demote arbitration) ---------------------
// Walks HOT records, sorts them by heat ascending (coldest first),
// and demotes up to guc_resource_max_mirrors of them (kPruneBatchSize=1
// per iteration so the per-tick latency is bounded). The target_oid
// itself is SKIPPED — we don't prune ourselves before we promote.
//
//   Returns true if at least one mirror was demoted (caller should
//     retry the promote — the count gate may now pass).
//   Returns false in any of:
//     - reg_/mm_/heat_lookup_fn_ is null (default-ctor safety net)
//     - no HOT records exist (G5)
//     - the HOT count is already <= cap (G6: no work needed)
//     - every non-target HOT record was tried but all demotes failed
//       (no cold mirror to demote).
//
// v0.1 does NOT iterate "until there's room" — it iterates up to
// `cap` demotes per call. The caller is expected to retry the
// promote after prune_to_fit returns true; if would_exceed still
// returns true (i.e. the post-prune count is still >= cap), the
// caller gives up and stamps a NOOP action-log entry. This bounds
// the per-tick latency at `cap` SPI round-trips regardless of how
// far the registry is over the cap.
bool ResourceGuard::prune_to_fit(oid_t target_oid) {
    if (reg_ == nullptr || mm_ == nullptr) {
        return false;  // default-ctor safety net
    }
    if (heat_lookup_fn_ == nullptr) {
        return false;  // can't sort without heat info
    }

    // 1. Collect HOT OIDs (and count them in the same pass).
    std::vector<oid_t> hot_oids;
    int initial_hot_count = 0;
    for (oid_t src : reg_->all_sources()) {
        const MirrorRecord* rec = reg_->find_by_source(src);
        if (rec != nullptr && rec->state == MirrorState::HOT) {
            hot_oids.push_back(src);
            ++initial_hot_count;
        }
    }
    if (hot_oids.empty()) {
        return false;  // G5: nothing to demote
    }

    // 2. No work to do if we're already at or under the cap. The
    //    caller is expected to call would_exceed_after_promote first
    //    and only invoke prune_to_fit when that returns true. The
    //    check here is a defensive net for unit tests that call
    //    prune_to_fit directly with count <= cap (G6).
    if (initial_hot_count <= guc_resource_max_mirrors) {
        return false;  // G6: under cap, no need
    }

    // 3. Sort ascending by heat. Coldest first.
    //    Capturing the function pointer + cookie in a struct (vs.
    //    a lambda) keeps the comparator C++14-compatible — the
    //    build is gcc 10.3 with -std=c++14 in production (per
    //    MEMORY.md). A lambda capturing [this] also works in C++14
    //    (stateless lambdas convert to function pointers) but the
    //    cookie indirection is needed for stateful lookups, so
    //    the struct form is simpler.
    struct HeatCtx {
        HeatLookupFn fn;
        void* cookie;
    };
    HeatCtx ctx{heat_lookup_fn_, heat_lookup_cookie_};
    std::sort(hot_oids.begin(), hot_oids.end(),
              [&ctx](oid_t a, oid_t b) {
                  return ctx.fn(a, ctx.cookie) < ctx.fn(b, ctx.cookie);
              });

    // 4. Walk in coldest-first order; skip the target OID; demote
    //    up to `cap` mirrors (kPruneBatchSize=1 per iteration).
    //    mm_->demote() handles state transition, backend drop, and
    //    action-log stamp; exceptions are caught so a single demote
    //    failure doesn't abort the whole prune.
    int demoted_count = 0;
    for (oid_t candidate : hot_oids) {
        if (candidate == target_oid) {
            continue;  // don't prune ourselves
        }
        if (demoted_count >= guc_resource_max_mirrors) {
            break;  // cap reached; stop here regardless of state
        }
        try {
            mm_->demote(candidate);
            ++demoted_count;
        } catch (const MirrorBackendError&) {
            // Demote failed; skip this candidate and try the next.
            // The action log is stamped by MirrorManager::demote via
            // record_failure; we don't double-log.
            continue;
        }
        // kPruneBatchSize>1: future batched-prune optimization. v0.1
        // keeps kPruneBatchSize=1 so per-tick latency is bounded (one
        // drop_mirror per iteration = one SPI round-trip). The single
        // demote above is the v0.1 implementation; the batch case
        // would be a small additional inner loop here.
    }
    return demoted_count > 0;
}

}  // namespace timeflux::mot

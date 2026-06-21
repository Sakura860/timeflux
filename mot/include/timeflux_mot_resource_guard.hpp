// include/timeflux_mot_resource_guard.hpp
// M5 resource guard — the two-gate arbitration that prevents the
// state machine from growing an unbounded number of MOT mirrors.
//
//   would_exceed_after_promote(oid) — true if promoting `oid` would
//     push the HOT-mirror count past guc_resource_max_mirrors OR if
//     the MOT soft-memory limit is reached (v0.1: the second gate is
//     always false; the stub lives in timeflux_mot_resource_guard_og.cpp).
//
//   prune_to_fit(target_oid) — demote the coldest existing HOT
//     mirrors one at a time (kPruneBatchSize=1 per loop iteration) until
//     there's room for `target_oid`'s promote. Heat is read via the
//     function pointer passed in the constructor. Returns true if at
//     least one mirror was demoted (caller should retry the promote);
//     false if the registry was exhausted (caller should give up).
//
//   mot_soft_limit_reached() — v0.1 always returns false (the real
//     memory probe is deferred). Internally calls the
//     g_mot_soft_limit_reached_og function pointer (assigned in
//     timeflux_mot_resource_guard_og.cpp's init constructor); if
//     the pointer is null (unit-test build), returns false.
//
// Pure C++ — no postgres.h. The .hpp is included from both the .cpp
// (algorithm) and the _og.cpp (F015 stub). Unit tests instantiate
// ResourceGuard with a static heat-lookup function.
#pragma once

#include "timeflux_mot_types.hpp"   // oid_t, kPruneBatchSize

#include <cstdint>

namespace timeflux::mot {

// Forward declarations. Full types are only needed in resource_guard.cpp;
// this header must stay postgres.h-free.
class TableRegistry;
class MirrorManager;

// ---- Heat-lookup function pointer ---------------------------------------
// Production caller passes a function that reads from the predictor's
// HeatMap shmem (the entries[].heat field of timeflux_types.hpp:HeatMap).
// Unit-test caller passes a static that returns values from a
// std::map<oid_t, double>. The void* cookie lets the caller pass
// per-test state (e.g. a pointer to the map) without forcing the
// function pointer to capture context.
using HeatLookupFn = double (*)(oid_t, void*);

// ---- mot_soft_limit_reached_og function pointer -------------------------
// F015 stub: assigned at .so-load time by
// timeflux_mot_resource_guard_og.cpp::init_resource_guard_og_globals().
// v0.1 always returns false. v0.2 will read pg_stat_foreign_tables to
// derive an actual MOT memory pressure estimate. The ResourceGuard
// method mot_soft_limit_reached() calls this pointer (or returns
// false if null, which is the unit-test path).
extern "C" bool (*g_mot_soft_limit_reached_og)();

// ---- ResourceGuard class ------------------------------------------------
class ResourceGuard {
public:
    // Default ctor: pure C++ (unit-test path) — heat_lookup_fn is nullptr
    // and prune_to_fit's sort becomes a no-op (returns false if asked
    // to prune); would_exceed_after_promote works correctly without it
    // (the count check doesn't need heat).
    ResourceGuard() = default;

    // Production ctor: takes pointers to the registry, the
    // MirrorManager (for prune_to_fit -> demote), and the heat-lookup
    // function. None of these are owned; the lifetime is bound to
    // MotEngine. The MirrorManager pointer is used in prune_to_fit to
    // call demote(oid); passing nullptr makes prune_to_fit a no-op
    // (returns false on overflow → caller gives up).
    ResourceGuard(TableRegistry* reg, MirrorManager* mm,
                  HeatLookupFn heat_lookup_fn, void* heat_lookup_cookie)
        : reg_(reg), mm_(mm),
          heat_lookup_fn_(heat_lookup_fn), heat_lookup_cookie_(heat_lookup_cookie) {}

    ~ResourceGuard() = default;

    // Disable copy (would alias reg_/mm_; not safe).
    ResourceGuard(const ResourceGuard&)            = delete;
    ResourceGuard& operator=(const ResourceGuard&) = delete;

    // The two gates called by MirrorManager::decide() (F014).
    //   would_exceed_after_promote(oid): true if promoting `oid` would
    //     push HOT count past guc_resource_max_mirrors, OR if the MOT
    //     soft-memory limit is reached. v0.1: only the count gate
    //     matters; the soft-limit pointer is a stub returning false.
    //   prune_to_fit(target_oid): demote the coldest existing HOT
    //     mirrors one at a time until there's room for `target_oid`'s
    //     promote. Returns true if at least one mirror was demoted.
    bool would_exceed_after_promote(oid_t source_oid) const;
    bool prune_to_fit(oid_t target_oid);

    // F015 stub. Returns false in v0.1; v0.2 will return a real
    // soft-memory signal derived from pg_stat_foreign_tables.
    bool mot_soft_limit_reached() const;

private:
    TableRegistry* reg_              = nullptr;
    MirrorManager* mm_               = nullptr;
    HeatLookupFn   heat_lookup_fn_   = nullptr;
    void*          heat_lookup_cookie_ = nullptr;
};

}  // namespace timeflux::mot

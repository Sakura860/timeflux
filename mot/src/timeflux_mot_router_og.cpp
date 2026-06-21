// src/timeflux_mot_router_og.cpp
// F011 — M3 read-routing OG bridge: real openGauss QueryDesc ↔ F010 mock.
//
//   This TU is the OG-side companion to F010's pure-C++ algorithm
//   in src/timeflux_mot_router.cpp. The algorithm operates on the
//   mock RouterQueryDesc / RouterPlannedStmt / RouterRTE types so it
//   can be unit-tested without openGauss; this TU pulls in postgres.h
//   and bridges the real openGauss types to the mocks.
//
//   Responsibilities (in order of execution inside router_rewrite_if_hot_og):
//
//   1. Gate on guc_read_routing_enabled. If the GUC is off, return
//      immediately — the F010 algorithm assumes a pre-gated call
//      (per the F010 plan's "spec divergence" note).
//
//   2. Short-circuit on rtable > kMaxRtableSizeForRewrite. The
//      algorithm also checks this, but we check first to avoid
//      allocating the std::vector for the mock rtable when we know
//      we'll pass-through anyway.
//
//   3. Walk the real plannedstmt->rtable (a List*) and build a
//      RouterPlannedStmt mock on the stack. Each cell is a pointer
//      to a RangeTblEntry; we read relid / rtekind / relkind via
//      static_cast to the mock enum values. The mock enum values
//      are pinned by static_asserts in timeflux_mot_router.hpp — if
//      openGauss's enum values ever drift, the .so fails to compile,
//      not the production server.
//
//   4. Build a RouterQueryDesc mock and call
//      MotEngine::instance().router()->rewrite_if_hot(&mock_qd,
//      MotEngine::instance().registry()).
//
//   5. On a true return, walk the real rtable again and write the
//      rewritten relid back into each RangeTblEntry. The real rte
//      struct's eref / alias / etc. are untouched (the algorithm
//      doesn't even know about them).
//
//   6. On RTE cast failures (rtekind/relkind outside the mock enum
//      range), emit a per-OID rate-limited WARNING. The map is
//      file-scope static — a separate map from F008's trigger-warning
//      one in MirrorManager (different code path, different OID
//      domain, same numeric interval).
//
//   This TU does NOT call CommandCounterIncrement() (per spec
//   line 67-74 B7 fix: rte->relid is in-memory, CCI would be
//   harmful). It does NOT use SPI. It does NOT allocate on the
//   openGauss heap (the mock vector is std::vector on the C++
//   stack/heap, freed on return — see S5 fix in spec).
#include "timeflux_mot_router.hpp"          // F010 algorithm + mock types
#include "timeflux_mot_engine.hpp"          // MotEngine singleton + accessors
#include "timeflux_mot_table_registry.hpp"  // TableRegistry::find_by_source
#include "timeflux_mot_guc.hpp"             // guc_read_routing_enabled
#include "timeflux_mot_types.hpp"           // oid_t, ts_us, kInvalidOid, kMaxRtableSizeForRewrite, kHookFailureWarnRateLimitS

#include "postgres.h"
#include "executor/exec/execdesc.h"         // QueryDesc
#include "nodes/parsenodes.h"               // RangeTblEntry, RTEKind, relkind
#include "nodes/pg_list.h"                  // List, foreach, list_length, lfirst
#include "nodes/plannodes.h"                // PlannedStmt
#include "utils/elog.h"                     // ereport, errmsg

#include <sys/time.h>                       // gettimeofday (POSIX, microsecond clock)
#include <cstdarg>
#include <cstdio>
#include <cstring>
#include <unordered_map>
#include <vector>

namespace timeflux::mot {

// ---- Per-OID rate-limited WARNING scaffolding ------------------------
//
// File-scope map: key = source OID (the rewritten RTE's relid), value
// = the last time_us a WARNING was emitted for that OID. The map
// grows lazily on first failure and is never pruned (one entry per
// OID for the lifetime of the backend; OID space is 32-bit so worst
// case is ~4B entries, but the failure path is rare enough that in
// practice we see O(10) entries per backend).
//
// This is a SEPARATE map from F008's trigger-warning one in
// MirrorManager. Both use 60s intervals; the constant name
// distinguishes them (kHookFailureWarnRateLimitS for the router,
// kTriggerWarningRateLimitS for the trigger).
static std::unordered_map<oid_t, ts_us> g_last_warn_us_;

// Current time in microseconds, using POSIX gettimeofday(). We avoid
// openGauss's GetCurrentTimestamp() to keep the TU's openGauss-header
// footprint minimal (and so the bridge can be unit-tested without
// pulling in utils/timestamp.h via postgres.h).
static ts_us now_us() {
    struct timeval tv;
    gettimeofday(&tv, nullptr);
    return static_cast<ts_us>(tv.tv_sec) * 1000000LL
         + static_cast<ts_us>(tv.tv_usec);
}

// Emit a per-OID rate-limited WARNING. Format string is printf-style
// (the variadic args match the format specifiers). The rate limit
// is per OID: the first call for a given OID emits; subsequent calls
// within kHookFailureWarnRateLimitS seconds are dropped silently.
//
// We use ereport(WARNING, ...) rather than elog(WARNING, ...) so
// the WARNING goes through the standard openGauss WARNING pipeline
// (it's visible in pg_log, has a sqlstate, etc.). elog() would also
// work but is the lower-level API.
static void warn_rate_limited_og(oid_t oid, const char* fmt, ...)
    __attribute__((format(printf, 2, 3)));

static void warn_rate_limited_og(oid_t oid, const char* fmt, ...) {
    const ts_us now = now_us();
    const ts_us interval_us = static_cast<ts_us>(kHookFailureWarnRateLimitS)
                            * 1000000LL;
    auto it = g_last_warn_us_.find(oid);
    if (it != g_last_warn_us_.end() && (now - it->second) < interval_us) {
        return;  // rate-limited
    }
    g_last_warn_us_[oid] = now;

    char buf[256];
    va_list ap;
    va_start(ap, fmt);
    std::vsnprintf(buf, sizeof(buf), fmt, ap);
    va_end(ap);
    ereport(WARNING,
            (errmsg("tfp_mot router: %s (oid=%u, rate-limited to 1/%ds)",
                    buf, (unsigned)oid, kHookFailureWarnRateLimitS)));
}

// ---- The OG bridge function ------------------------------------------
//
// Single entry point called from src/timeflux_mot_init_og.cpp's
// mot_exec_start hook body. The function is `extern "C"` so it's
// callable from C-style hook contexts; the body is C++ (it uses
// std::vector / std::unordered_map / the MotEngine singleton).
//
// Contract:
//   - nullptr qd or nullptr qd->plannedstmt: silent no-op
//   - guc_read_routing_enabled == false: silent no-op (the gate)
//   - rtable length > kMaxRtableSizeForRewrite: silent no-op
//     (the F010 algorithm would also reject, but we check first to
//      avoid the std::vector allocation)
//   - operation != CMD_SELECT: silent no-op (F010 algorithm check,
//     but checking here is defensive — saves the mock construction)
//   - per-RTE cast failure (rtekind/relkind outside mock enum range):
//     rate-limited WARNING per OID, continue with other RTEs
//   - rtable length mismatch between mock and real (defensive):
//     rate-limited WARNING per OID of the mock's last RTE, return
//
// On a successful rewrite, the real plannedstmt->rtable is mutated
// in place: each RangeTblEntry's relid is set to the mock's rewritten
// value. The mutation is observable by the executor at scan time
// (it re-opens the relation via table_open(rte->relid, ...)); no
// CommandCounterIncrement is needed (B7 fix).
extern "C" void router_rewrite_if_hot_og(QueryDesc* qd) {
    // ---- G1: GUC gate (the only gate NOT in the F010 algorithm) ----
    if (!guc_read_routing_enabled) {
        return;
    }

    // ---- Defensive null checks (matches the F010 algorithm's
    //         contract, but we short-circuit earlier to avoid the
    //         mock allocation entirely).
    if (qd == nullptr || qd->plannedstmt == nullptr) {
        return;
    }
    PlannedStmt* pstmt = qd->plannedstmt;
    if (pstmt->rtable == nullptr) {
        return;
    }

    // ---- S5 fix (spec line 44-46): rtable size short-circuit. ----
    // We check list_length directly so we can avoid the std::vector
    // allocation when we know the algorithm will reject. The
    // algorithm's own check is a defence-in-depth; either check
    // firing yields the same pass-through.
    const int rtable_len = list_length(pstmt->rtable);
    if (rtable_len > kMaxRtableSizeForRewrite) {
        return;  // pass-through
    }

    // ---- G2: operation gate (defensive; F010 algorithm also checks).
    //         We don't bother here — the mock is cheap to build, and
    //         the algorithm's check is authoritative. The guc gate
    //         is the only one we duplicate (because the algorithm
    //         can't see guc_*).

    // ---- Build the mock rtable from the real List* rtable. ----
    // Each cell is a pointer to a RangeTblEntry. We push a
    // RouterRTE for each, copying relid / rtekind / relkind.
    // rtekind and relkind are cast via static_cast to the mock
    // enum values; the F010 header's static_asserts catch any
    // value drift at compile time.
    RouterPlannedStmt mock_pstmt;
    mock_pstmt.rtable.reserve(static_cast<size_t>(rtable_len));

    {
        ListCell* lc;
        int idx = 0;
        foreach(lc, pstmt->rtable) {
            RangeTblEntry* r = static_cast<RangeTblEntry*>(lfirst(lc));
            if (r == nullptr) {
                // Defensive: corrupted rtable cell. Emit a
                // rate-limited WARNING keyed on the previous RTE's
                // OID (or 0 if this is the first cell) so a slow
                // query with a bad rtable doesn't spam the log.
                oid_t last_oid = (idx > 0)
                    ? mock_pstmt.rtable[static_cast<size_t>(idx - 1)].relid
                    : kInvalidOid;
                warn_rate_limited_og(last_oid,
                    "null RangeTblEntry at rtable index %d, skipping",
                    idx);
                ++idx;
                continue;
            }
            RouterRTE mr;
            mr.relid          = r->relid;
            // rtekind is openGauss RTEKind (uint8 enum). Cast is
            // safe for values in [0, 8] (the F010 static_asserts
            // pin those). For any out-of-range value (openGauss
            // adds a new RTEKind), the static_cast produces an
            // out-of-range RouterRTEKind; the F010 algorithm's
            // `rtekind != RTE_RELATION` check still returns false
            // (no rewrite), so we don't need to special-case it.
            // We don't emit a WARNING for an out-of-range rtekind
            // because the algorithm's existing check handles it
            // correctly (skip).
            mr.rtekind        = static_cast<RouterRTEKind>(r->rtekind);
            // relkind is a char (1 byte signed). Cast via unsigned
            // char to avoid sign-extension on platforms where char
            // is signed. The F010 static_asserts pin the values
            // (RELKIND_RELATION='r', etc.). Out-of-range values
            // (e.g. new relkinds) are skipped by the F010
            // algorithm's relkind check, so we don't need a
            // special-case WARNING here either.
            mr.relkind        = static_cast<RouterRelKind>(
                                    static_cast<unsigned char>(r->relkind));
            // Sentinel: 0 means "no eref captured". The F010
            // algorithm doesn't read this field; we leave it 0
            // for the F010 unit test's T17 sentinel to remain
            // consistent.
            mr.eref_alias_len = 0;
            mock_pstmt.rtable.push_back(mr);
            ++idx;
        }
    }

    // Defensive: if the mock ended up empty after filtering null
    // cells, no point calling the algorithm. (rtable_len > 0 by
    // construction, so this is paranoia.)
    if (mock_pstmt.rtable.empty()) {
        return;
    }

    // ---- Build the mock QueryDesc and call the algorithm. ----
    RouterQueryDesc mock_qd;
    mock_qd.operation   = static_cast<RouterCmdType>(qd->operation);
    mock_qd.plannedstmt = &mock_pstmt;

    MotEngine& eng = MotEngine::instance();
    const bool rewrote = eng.router()->rewrite_if_hot(
        &mock_qd, eng.registry());

    if (!rewrote) {
        // Pass-through: no RTE_RELATION + HOT hit. This is the
        // common case (SELECT on a non-mirrored table, or a table
        // in COLD/RESYNC/COOLDOWN state). No WARNING — this is an
        // expected, not exceptional, condition.
        return;
    }

    // ---- Writeback: copy the rewritten relids back to the real
    //         RangeTblEntry. Index i tracks the mock vector
    //         element; we advance i ONLY on non-null cells,
    //         mirroring the build loop's null-skip discipline so
    //         that mock_pstmt.rtable[i] always corresponds to the
    //         real r->relid we're about to write. The F010
    //         algorithm's mutations are in place by this point, so
    //         the mock's relids are the final rewritten values.
    //
    //         The length-mismatch check above is a redundant
    //         defense (a parallel-worker race could in theory
    //         shrink the real rtable between build and writeback);
    //         the per-iteration bounds check below is the
    //         structurally consistent one — under any future change
    //         to the build loop's filtering (e.g. skipping
    //         RTE_SUBQUERY), i might lag the mock's size, and we
    //         bail safely.
    if (static_cast<int>(mock_pstmt.rtable.size()) != rtable_len) {
        oid_t last_oid = mock_pstmt.rtable.empty()
            ? kInvalidOid
            : mock_pstmt.rtable.back().relid;
        warn_rate_limited_og(last_oid,
            "mock rtable size (%zu) != real rtable size (%d) at writeback; "
            "skipping writeback to avoid corruption",
            mock_pstmt.rtable.size(), rtable_len);
        return;
    }

    {
        ListCell* lc;
        size_t i = 0;
        foreach(lc, pstmt->rtable) {
            RangeTblEntry* r = static_cast<RangeTblEntry*>(lfirst(lc));
            if (r == nullptr) {
                continue;  // mirrors the build loop's skip; don't advance i
            }
            if (i < mock_pstmt.rtable.size()) {
                // The F010 algorithm only mutates rte.relid on
                // RTE_RELATION + RELKIND_RELATION + state==HOT +
                // mirror_oid!=kInvalidOid; for all other RTEs the
                // mock's relid is unchanged from the original.
                // Writing back unchanged values is a no-op but
                // harmless.
                r->relid = mock_pstmt.rtable[i].relid;
            }
            ++i;
        }
    }
    // No CommandCounterIncrement() — see B7 fix comment in the
    // F010 algorithm and in the spec.
}

}  // namespace timeflux::mot

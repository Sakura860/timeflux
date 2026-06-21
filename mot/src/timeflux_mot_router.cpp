// src/timeflux_mot_router.cpp
// F010 — M3 read-routing RTE rewriter algorithm (pure C++).
//
//   The Router rewrites a PlannedStmt's rtable so SELECT queries
//   against a HOT source table transparently read from the MOT mirror.
//   F011's OG TU bridges the real openGauss QueryDesc to the mock
//   types in timeflux_mot_router.hpp; this TU never sees postgres.h.
//
//   Algorithm (docs/specs/M3-read-routing.md §改写算法):
//     1. Reject null inputs (defensive).
//     2. Reject queries with rtable.size() > kMaxRtableSizeForRewrite.
//     3. Reject non-SELECT operations (qd->operation != CMD_SELECT).
//     4. For each rte: skip non-RELATION rtekinds, skip non-ordinary
//        table relkinds, skip sources that aren't HOT, skip sources
//        with invalid mirror_oid. Otherwise: rte->relid = rec->mirror_oid.
//     5. Return true if at least one rte was rewritten, else false.
//
//   The algorithm does NOT read GUCs (the guc_read_routing_enabled
//   gate is at the F011 call site — see spec divergence in the
//   F010 plan header). The algorithm does NOT emit ereport /
//   WARNING (the call site logs). The algorithm does NOT call
//   CommandCounterIncrement() — per the spec line 67, this would
//   be harmful (see the B7 fix comment in the spec).
#include "timeflux_mot_router.hpp"
#include "timeflux_mot_table_registry.hpp"
#include "timeflux_mot_types.hpp"

#include <cstddef>

namespace timeflux::mot {

bool Router::rewrite_if_hot(const RouterQueryDesc* qd,
                            const TableRegistry* reg) {
    // ---- 1. Defensive null checks (F011's bridge guarantees these
    //         are non-null; we keep the checks for unit-test paths
    //         that pass nullptr deliberately to exercise the no-op).
    if (qd == nullptr) {
        return false;
    }
    if (reg == nullptr) {
        return false;
    }
    if (qd->plannedstmt == nullptr) {
        return false;
    }

    // The algorithm mutates pstmt->rtable[].relid in place. The
    // RouterQueryDesc mock exposes plannedstmt as a non-const pointer
    // precisely so this mutation is type-safe (per spec §改写算法
    // line 56-60). The F011 OG TU writes the mutated relid back into
    // the real openGauss RangeTblEntry after this returns.
    RouterPlannedStmt* pstmt = qd->plannedstmt;

    // ---- 2. S5 fix (spec line 44-46): large rtable short-circuit.
    //    A query with rtable.size() > 1024 is rare in OLTP workloads
    //    (the spec is sized for typical time-series hot tables with
    //    a handful of joins). Skipping the whole query avoids
    //    stalling the ExecutorStart hook on a 10k-rtable analytic.
    if (pstmt->rtable.size() > static_cast<size_t>(kMaxRtableSizeForRewrite)) {
        return false;  // pass-through; no rewrite
    }

    // ---- 3. Walk the rtable. The spec only rewrites SELECT queries
    //         (operation == CMD_SELECT). Per the JSON F010 description,
    //         the operation gate is part of the algorithm — the unit
    //         test verifies it. The guc_read_routing_enabled gate is
    //         at the F011 call site (see spec divergence in the plan
    //         header).
    if (qd->operation != RouterCmdType::CMD_SELECT) {
        return false;  // spec §改写算法 line 38: "仅 SELECT"
    }

    bool any_rewritten = false;

    for (RouterRTE& rte : pstmt->rtable) {  // NOTE: non-const ref — we mutate
        // Skip non-RELATION rtekinds (SUBQUERY, JOIN, FUNCTION, ...).
        // Per spec line 53, only RTE_RELATION is rewritten; SUBQUERY/
        // JOIN/etc. are planner expansions that the router does not
        // touch (v0.1 leaves subquery / CTE / view rewriting for
        // future work per spec §Boundary).
        if (rte.rtekind != RouterRTEKind::RTE_RELATION) {
            continue;
        }
        // Skip non-ordinary-table relkinds (views, matviews, foreign
        // tables, sequences, toast, indexes, partitioned tables). Per
        // spec line 54, only RELKIND_RELATION is rewritten.
        if (rte.relkind != RouterRelKind::RELKIND_RELATION) {
            continue;
        }

        // Look up the source in the registry. find_by_source is
        // O(1) (unordered_map) per F002's implementation.
        const MirrorRecord* rec = reg->find_by_source(rte.relid);
        if (rec == nullptr) {
            continue;  // unknown source — not registered
        }
        // Per spec line 58: only HOT mirrors are read-routed. COLD
        // (just registered), RESYNC (mid-rebuild), COOLDOWN (recent
        // failures), and UNKNOWN (never seen) sources are passed
        // through to the original heap table.
        if (rec->state != MirrorState::HOT) {
            continue;
        }
        // Per spec line 59: a HOT record with an InvalidOid mirror
        // is a transient state (mirror OID not yet assigned by the
        // state machine) — skip and let the original table serve.
        if (rec->mirror_oid == kInvalidOid) {
            continue;
        }

        // ---- 4. The actual rewrite. Mutate rte.relid in place.
        //         The F011 OG TU later writes this back into the
        //         real openGauss RangeTblEntry.
        //
        //   Per the spec B7 fix (line 67-74), we do NOT call
        //   CommandCounterIncrement() here. The rte->relid is a
        //   single in-memory pointer/value change; CCI is for
        //   catalog row updates. The executor reads rte->relid
        //   at scan time and re-opens the relation via
        //   table_open(rte->relid, ...) — the openGauss executor
        //   does not re-query the catalog for the relation row
        //   during scan. So the mutation is observable by the
        //   executor without CCI.
        rte.relid = rec->mirror_oid;
        any_rewritten = true;
    }

    return any_rewritten;
}

}  // namespace timeflux::mot

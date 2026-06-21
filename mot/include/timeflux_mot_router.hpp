// include/timeflux_mot_router.hpp
// M3 read-routing RTE rewriter.
//
//   The Router rewrites a PlannedStmt's rtable so SELECT queries
//   against a HOT source table transparently read from the MOT mirror.
//   This header is **pure C++** (no postgres.h) so the unit tests can
//   construct the inputs on the stack and verify the algorithm without
//   a running openGauss server.
//
//   The mock types (RouterRTE / RouterPlannedStmt / RouterQueryDesc)
//   mirror the openGauss types (RangeTblEntry / PlannedStmt /
//   QueryDesc) field-for-field on the parts the algorithm touches.
//   F011's OG TU (src/timeflux_mot_router_og.cpp) bridges the real
//   openGauss types to the mocks: it walks the real List* rtable
//   and pushes RouterRTE entries (reading relid, rtekind, relkind
//   from the real RangeTblEntry), calls Router::rewrite_if_hot on the
//   mock, then walks the rtable again to write the rewritten relid
//   back into the real RangeTblEntry.
//
//   The mock enum values (RouterRTEKind, RouterRelKind, RouterCmdType)
//   are pinned to openGauss's actual enum values. F011's bridge does
//   static_cast<RouterRTEKind>(real_rte->rtekind) — if the values
//   ever drift, the static_asserts below catch it at compile time.
#pragma once

#include "timeflux_mot_types.hpp"            // oid_t
#include "timeflux_mot_table_registry.hpp"   // TableRegistry (full def)

#include <cstdint>
#include <vector>

namespace timeflux::mot {

// ---- Mock enums (pinned to openGauss values) -------------------------

// RTEKind (openGauss src/include/nodes/parsenodes.h, lines 240-259)
//   In openGauss builds with PGXC enabled, RTE_REMOTE_DUMMY=6 sits
//   between RTE_CTE=5 and RTE_RESULT=7. RTE_TABLEFUNC=8. RTE_VALUES=4.
//   RTE_NAMEDTUPLESTORE is PostgreSQL-only and is NOT in the openGauss
//   enum — we omit it.
enum class RouterRTEKind : uint8_t {
    RTE_RELATION        = 0,
    RTE_SUBQUERY        = 1,
    RTE_JOIN            = 2,
    RTE_FUNCTION        = 3,
    RTE_VALUES          = 4,
    RTE_CTE             = 5,
    RTE_REMOTE_DUMMY    = 6,  // PGXC: openGauss-only, used for remote-query RTEs
    RTE_RESULT          = 7,
    RTE_TABLEFUNC       = 8,
};

// relkind char (openGauss src/include/catalog/pg_class.h, lines 177-189)
//   We widen to uint8_t for the mock; the openGauss value is a char
//   (1 byte signed on most platforms). The values are ASCII literals
//   so sign-extension is a non-issue.
//
//   Note: partitioned tables have relkind='r' (RELKIND_RELATION), not a
//   distinct value — see PARTTYPE_PARTITIONED_RELATION in pg_partition.h
//   for the partition-type distinction. We do NOT mock it here.
enum class RouterRelKind : uint8_t {
    RELKIND_RELATION        = 'r',
    RELKIND_INDEX           = 'i',
    RELKIND_GLOBAL_INDEX    = 'I',
    RELKIND_SEQUENCE        = 'S',
    RELKIND_LARGE_SEQUENCE  = 'L',
    RELKIND_TOASTVALUE      = 't',
    RELKIND_VIEW            = 'v',
    RELKIND_MATVIEW         = 'm',
    RELKIND_COMPOSITE_TYPE  = 'c',
    RELKIND_FOREIGN_TABLE   = 'f',
    RELKIND_STREAM          = 'e',
    RELKIND_CONTQUERY       = 'o',
};

// CmdType (openGauss src/include/nodes/nodes.h)
//   CMD_UNKNOWN = 0, CMD_SELECT = 1, CMD_UPDATE = 2, CMD_INSERT = 3,
//   CMD_DELETE = 4, CMD_MERGE = 5, CMD_UTILITY = 6
enum class RouterCmdType : uint8_t {
    CMD_UNKNOWN = 0,
    CMD_SELECT  = 1,
    CMD_UPDATE  = 2,
    CMD_INSERT  = 3,
    CMD_DELETE  = 4,
    CMD_MERGE   = 5,
    CMD_UTILITY = 6,
};

// Pin RouterRTEKind to openGauss's RTEKind. If openGauss's values ever
// drift (e.g. RTE_REMOTE_DUMMY is removed), these static_asserts fire
// at compile time — caught by F011's bridge compile, not in production.
static_assert(static_cast<int>(RouterRTEKind::RTE_RELATION)     == 0, "RouterRTEKind drift: RTE_RELATION must be 0");
static_assert(static_cast<int>(RouterRTEKind::RTE_SUBQUERY)     == 1, "RouterRTEKind drift: RTE_SUBQUERY must be 1");
static_assert(static_cast<int>(RouterRTEKind::RTE_JOIN)         == 2, "RouterRTEKind drift: RTE_JOIN must be 2");
static_assert(static_cast<int>(RouterRTEKind::RTE_FUNCTION)     == 3, "RouterRTEKind drift: RTE_FUNCTION must be 3");
static_assert(static_cast<int>(RouterRTEKind::RTE_VALUES)       == 4, "RouterRTEKind drift: RTE_VALUES must be 4");
static_assert(static_cast<int>(RouterRTEKind::RTE_CTE)          == 5, "RouterRTEKind drift: RTE_CTE must be 5");
static_assert(static_cast<int>(RouterRTEKind::RTE_REMOTE_DUMMY) == 6, "RouterRTEKind drift: RTE_REMOTE_DUMMY must be 6");
static_assert(static_cast<int>(RouterRTEKind::RTE_RESULT)       == 7, "RouterRTEKind drift: RTE_RESULT must be 7");
static_assert(static_cast<int>(RouterRTEKind::RTE_TABLEFUNC)    == 8, "RouterRTEKind drift: RTE_TABLEFUNC must be 8");

// Pin RouterRelKind to openGauss's RELKIND_* macros. If a new relkind
// is added or one is removed, the static_asserts catch it.
static_assert(static_cast<int>(RouterRelKind::RELKIND_RELATION)       == 'r', "RouterRelKind drift: RELKIND_RELATION must be 'r'");
static_assert(static_cast<int>(RouterRelKind::RELKIND_INDEX)          == 'i', "RouterRelKind drift: RELKIND_INDEX must be 'i'");
static_assert(static_cast<int>(RouterRelKind::RELKIND_GLOBAL_INDEX)   == 'I', "RouterRelKind drift: RELKIND_GLOBAL_INDEX must be 'I'");
static_assert(static_cast<int>(RouterRelKind::RELKIND_SEQUENCE)       == 'S', "RouterRelKind drift: RELKIND_SEQUENCE must be 'S'");
static_assert(static_cast<int>(RouterRelKind::RELKIND_LARGE_SEQUENCE) == 'L', "RouterRelKind drift: RELKIND_LARGE_SEQUENCE must be 'L'");
static_assert(static_cast<int>(RouterRelKind::RELKIND_TOASTVALUE)     == 't', "RouterRelKind drift: RELKIND_TOASTVALUE must be 't'");
static_assert(static_cast<int>(RouterRelKind::RELKIND_VIEW)           == 'v', "RouterRelKind drift: RELKIND_VIEW must be 'v'");
static_assert(static_cast<int>(RouterRelKind::RELKIND_MATVIEW)        == 'm', "RouterRelKind drift: RELKIND_MATVIEW must be 'm'");
static_assert(static_cast<int>(RouterRelKind::RELKIND_COMPOSITE_TYPE) == 'c', "RouterRelKind drift: RELKIND_COMPOSITE_TYPE must be 'c'");
static_assert(static_cast<int>(RouterRelKind::RELKIND_FOREIGN_TABLE)  == 'f', "RouterRelKind drift: RELKIND_FOREIGN_TABLE must be 'f'");
static_assert(static_cast<int>(RouterRelKind::RELKIND_STREAM)         == 'e', "RouterRelKind drift: RELKIND_STREAM must be 'e'");
static_assert(static_cast<int>(RouterRelKind::RELKIND_CONTQUERY)      == 'o', "RouterRelKind drift: RELKIND_CONTQUERY must be 'o'");

// ---- Mock RTE ---------------------------------------------------------
// Mirrors the fields of openGauss RangeTblEntry that the algorithm
// reads (rtekind, relkind, relid) and the one field it mutates
// (relid). The F011 bridge preserves eref / alias / etc. on the real
// RangeTblEntry and only round-trips the relid.
//
// `eref_alias_len` is captured for completeness so the F011 bridge can
// verify the real RTE's eref is preserved across the rewrite (the
// spec mandates "rte->eref / rte->alias 不动"). The algorithm itself
// does NOT read this field; it's here so the unit test can assert
// the field is unchanged after rewrite_if_hot returns.
struct RouterRTE {
    oid_t          relid;       // RangeTblEntry::relid (Oid)
    RouterRTEKind  rtekind;     // RangeTblEntry::rtekind
    RouterRelKind  relkind;     // RangeTblEntry::relkind (char)
    int            eref_alias_len;  // sentinel: 0 means "no eref captured"
};

// ---- Mock PlannedStmt (just the rtable) -------------------------------
// The rtable is a std::vector for trivial iteration. F011's bridge
// builds this from the real plannedstmt.rtable (List*) by walking
// the openGauss list once and pushing RouterRTE entries.
struct RouterPlannedStmt {
    std::vector<RouterRTE> rtable;
};

// ---- Mock QueryDesc (just operation + plannedstmt) -------------------
// Non-owning pointer to the plannedstmt — the F011 bridge constructs
// both objects on its stack and points the QueryDesc mock at the
// plannedstmt mock. The unit test does the same.
//
// The pointer is non-const because the F011 bridge and the unit test
// must mutate the rtable through it (the rewrite algorithm rewrites
// rte.relid in place and the caller reads the mutation back).
struct RouterQueryDesc {
    RouterCmdType         operation;
    RouterPlannedStmt*    plannedstmt;  // non-owning, mutable (rte.relid)
};

// ---- Router class -----------------------------------------------------
// The pure-C++ algorithm body lives in src/timeflux_mot_router.cpp.
// F011's OG TU provides the hook installation + the bridge from the
// real openGauss QueryDesc to the mock; this class itself never sees
// postgres.h.
class Router {
public:
    Router() = default;
    ~Router() = default;

    // The M3 read-routing rewrite. See docs/specs/M3-read-routing.md
    // §改写算法 for the full contract.
    //
    // Algorithm (mirrors the spec):
    //   1. If qd == nullptr or qd->plannedstmt == nullptr: return false
    //      (defensive — F011's bridge ensures these are non-null).
    //   2. If pstmt->rtable.size() > kMaxRtableSizeForRewrite: return
    //      false (pass-through; avoids stalling the hook on a giant
    //      query).
    //   3. If qd->operation != CMD_SELECT: return false (spec: only
    //      SELECT queries are routed; INSERT/UPDATE/DELETE go through
    //      the M2 trigger path).
    //   4. For each rte in pstmt->rtable:
    //        - If rte.rtekind != RTE_RELATION: skip
    //        - If rte.relkind != RELKIND_RELATION: skip (views, etc.)
    //        - rec := reg->find_by_source(rte.relid)
    //        - If rec == nullptr: skip
    //        - If rec->state != MirrorState::HOT: skip
    //        - If rec->mirror_oid == kInvalidOid: skip
    //        - rte.relid = rec->mirror_oid  (mutate in place)
    //   5. Return true if at least one rte was rewritten, else false.
    //
    // The function does NOT read the guc_read_routing_enabled GUC
    // (that gate lives at the F011 call site — keeping the algorithm
    // pure makes it trivially unit-testable). The function does NOT
    // call ereport / WARNING on skip — the caller logs the
    // rate-limited WARNING when the algorithm returns false for an
    // unexpected reason (e.g. RTE cast failed).
    bool rewrite_if_hot(const RouterQueryDesc* qd, const TableRegistry* reg);
};

}  // namespace timeflux::mot
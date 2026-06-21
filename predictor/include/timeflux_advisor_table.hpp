// include/timeflux_advisor_table.hpp
// 5min advisor that translates a ForecastFrame + a HeatMap
// (and a pg_class Snapshot<std::vector<HeapTuple>> for DROP
// detection) into a TableDecision[64] of {table_oid,
// hot_ttl_minutes, migration_recommended} triples. Pure
// C++17 in this header — no postgres.h, no GUC reads, no
// shmem allocation. The worker main loop (F013) owns the
// ForecastFrame read (snap_latest_forecast) + the HeatMap
// read (ShmemStore::heat_map()) + the pg_class snapshot
// read (ShmemStore::pg_class_snap) + the
// DecisionSlot<TableDecision>::write(...) call; the advisor
// is a pure function of (forecast, heat_map, pg_class_snap)
// plus the running per-table hot_ttl state and the
// write_peak counter.
//
// hot_ttl adjustment (spec-pinned, M5 §AdvisorTable):
//   frequently queried (heat >= .threshold):
//     hot_ttl_minutes *= 1.5
//   idle (heat < .idle_threshold):
//     hot_ttl_minutes *= 0.5
//   neutral (in between): no change
//
// migration_recommended (spec-pinned):
//   3 consecutive 5min ticks of peak_label == 1
//   (write_peak) → true. Any non-write_peak tick resets
//   the counter to 0. The flag is set on every emitted
//   entry once the threshold is met.
//
// DROP handling (spec extension, harness JSON F011 step):
//   any oid in the LRU (F006) that is not in the latest
//   pg_class snapshot is removed from the LRU via
//   HotTableLRU::remove(oid). This is a side effect on
//   the LRU; the production wiring passes the worker's
//   LRU to the ctor, the unit test passes a fresh LRU
//   so the DROP path is testable.
//
// Per-table state (spec extension):
//   current_ttl_ is a std::map<oid_t, uint32_t> that
//   tracks the running hot_ttl for each table the
//   advisor has seen. On first sight, the entry is
//   initialized to kDefaultHotTtlMinutes (60). The map
//   is cleared by reset() (spec extension) so unit tests
//   can drive the state machine across independent cases.
//
// OidLookup sidecar (spec extension, see plan):
//   Production wires this to a real pg_class OID
//   extractor (HeapTupleGetOid(tup) or manual
//   ((Form_pg_class) GETSTRUCT(tup))->oid). The default
//   no-op returns 0 for every HeapTuple, so the unit
//   test can construct an AdvisorTable with the bare
//   ctor and verify everything except the DROP OID
//   plumbing. A second test path uses a custom ctor
//   with a lambda that returns the vector index.
//
// Test seams:
//   - The ctor accepts (HotTableLRU* lru, OidLookup
//     oid_of) with defaults (nullptr, no-op). The unit
//     test exercises both the default path (no DROP
//     handling) and the custom path (real LRU + custom
//     OID lambda).
//   - `last_decision()` is a const-getter for the most
//     recent emitted TableDecision (spec extension;
//     returns a default-initialized decision before the
//     first decide() call).
//   - `reset()` clears the per-table state and the
//     write_peak counter (spec extension; for unit
//     test isolation between cases).
//   - `kFrequentQueryHeatThreshold`, `kIdleHeatThreshold`,
//     `kHotTtlGrowthFactor`, `kHotTtlShrinkFactor`,
//     `kDefaultHotTtlMinutes`, `kMigrationPeakRunLength`
//     are static constexpr constants pinned by the unit
//     test.
#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <vector>

#include "timeflux_hot_table_lru.hpp"
#include "timeflux_shmem.hpp"
#include "timeflux_types.hpp"

namespace timeflux::predictor {

class AdvisorTable {
public:
    // ---- Spec constants (M5 §AdvisorTable) -----------------------------
    // Heat classification thresholds (cumulative per-table heat
    // from the F007 collector, via ShmemStore::heat_map()).
    // Pinned by the plan; not exposed as GUCs.
    static constexpr double   kFrequentQueryHeatThreshold = 0.1;    // heat ≥ → FREQUENT
    static constexpr double   kIdleQueryHeatThreshold     = 0.001; // heat <  → IDLE

    // hot_ttl adjustment factors. Pinned by the spec wording
    // ("hot_ttl *= 1.5 / 0.5"); not exposed as GUCs.
    static constexpr double   kHotTtlGrowthFactor = 1.5;
    static constexpr double   kHotTtlShrinkFactor = 0.5;

    // Default hot_ttl for a first-sight table. Matches the
    // F002 GUC default (guc_advisor_table_default_ttl_minutes).
    static constexpr uint32_t kDefaultHotTtlMinutes = 60;

    // migration_recommended triggers when the consecutive
    // write_peak tick count reaches this value. Spec-pinned
    // ("连续 3 个 5min tick").
    static constexpr int      kMigrationPeakRunLength = 3;

    // ---- OID sidecar (spec extension) ---------------------------------
    // Production wires this to a real pg_class OID extractor
    // (e.g., HeapTupleGetOid(tup) or a manual extraction
    // from ((Form_pg_class) GETSTRUCT(tup))->oid). The
    // default no-op returns 0 for every HeapTuple.
    using OidLookup = std::function<oid_t(HeapTuple)>;

    // ---- Ctor ----------------------------------------------------------
    // `lru` is the HotTableLRU instance the advisor will
    // remove dropped tables from. Default nullptr disables
    // DROP handling (used by the unit test when DROP is
    // not the focus of the test). `oid_of` is the OID
    // lookup sidecar (default no-op). The F013 main loop
    // will construct one AdvisorTable at startup with a
    // real LRU pointer and a real pg_class OID extractor
    // lambda; decide() is called every 5min tick.
    explicit AdvisorTable(HotTableLRU* lru = nullptr,
                          OidLookup oid_of = OidLookup{});

    // ---- Public interface (M5 spec + DROP extension) -------------------
    // Read the latest forecast + the latest HeatMap + the
    // latest pg_class snapshot and emit a TableDecision
    // whose items[] array has one OneTable per entry in
    // h.entries[0..min(h.n, 64)-1]. The cls parameter is
    // used for DROP detection (any LRU oid not in cls.data
    // is removed from the LRU). The caller is responsible
    // for:
    //   - calling snap_latest_forecast() + ShmemStore::
    //     heat_map() + ShmemStore::pg_class_snap() (F013);
    //   - writing the returned decision to
    //     DecisionSlot<TableDecision>::write(...) (F013).
    TableDecision decide(const ForecastFrame& f,
                         const HeatMap& h,
                         const Snapshot<std::vector<HeapTuple>>& cls);

    // Spec extension: return the most recently emitted
    // decision (so unit tests can assert post-conditions
    // without re-running the algorithm). Returns a
    // default-initialized TableDecision before the first
    // decide() call.
    const TableDecision& last_decision() const;

    // Spec extension: clear the per-table hot_ttl state
    // and the write_peak counter. Lets the unit test run
    // independent cases without cross-contamination. The
    // production main loop never calls reset().
    void reset();

private:
    // ---- Internal heat category enum ----------------------------------
    enum class HeatCategory : uint8_t {
        FREQUENT = 0,  // heat >= kFrequentQueryHeatThreshold
        IDLE     = 1,  // heat <  kIdleHeatThreshold
        NEUTRAL  = 2,  // kIdleHeatThreshold <= heat < kFrequentQueryHeatThreshold
    };

    // Classify a heat value into FREQUENT / IDLE / NEUTRAL.
    // Pinned thresholds (kFrequentQueryHeatThreshold /
    // kIdleHeatThreshold).
    static HeatCategory classify_heat(double heat);

    HotTableLRU*        lru_;
    OidLookup           oid_of_;
    std::map<oid_t, uint32_t> current_ttl_;
    int                 consecutive_write_peak_ticks_;
    TableDecision       last_decision_{};
};

}  // namespace timeflux::predictor

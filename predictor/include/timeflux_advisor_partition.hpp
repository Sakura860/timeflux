// include/timeflux_advisor_partition.hpp
// 60s advisor that translates a ForecastFrame + a pg_class
// Snapshot<std::vector<HeapTuple>> into a PartitionDecision[256]
// of {part_oid, algo, level, to_columnar} triples. Pure C++17
// in this header — no postgres.h, no GUC reads, no shmem
// allocation. The worker main loop (F013) owns the
// ForecastFrame read (snap_latest_forecast) + the
// Snapshot<std::vector<HeapTuple>> read
// (ShmemStore::pg_class_snap) + the Snapshot::is_consistent()
// double-read check + the DecisionSlot<PartitionDecision>::write(...)
// call; the advisor is a pure function of (forecast, pg_class_snap).
//
// Classification (spec-pinned, M5 §AdvisorPartition):
//   cold  (peak < 100 rows/s)     → ZSTD, level 3, to_columnar=true
//   warm  (100 ≤ peak < 10000)    → LZ4, level 1, to_columnar=false
//   hot   (peak ≥ 10000 rows/s)   → NONE, level 0, to_columnar=false
//
// Activity signal (documented in this plan):
//   peak = max(global_write_pred[0..59])  -- the predicted
//   write-rate peak over the 60-step horizon. The whole
//   partition set gets the same category in a given tick.
//   (Production may later refine to a per-partition signal;
//   F010 implements the simple global-forecast-driven path.)
//
// Watchdog (spec-pinned, M5 §AdvisorPartition):
//   kWatchdogTimeoutMs = 100ms. The watchdog is the
//   *pg_class scan*'s deadline, not decide()'s. F013's
//   main-loop wiring wraps the pg_class_snap() call in a
//   try-with-deadline; on timeout it skips the tick + logs
//   WARNING. F010's decide() consumes the snapshot as-is.
//
// OID sidecar (spec extension — see plan):
//   The OnePartition::part_oid field must be filled by
//   reading the OID from the real pg_class HeapTuple. The
//   unit test cannot call the pg_class OID extractor (no
//   postgres.h in the test), so the class accepts a
//   std::function<oid_t(HeapTuple)> in the ctor with a
//   default no-op. Production wiring (F013) passes a real
//   extractor; the unit test passes a lambda that returns
//   the vector index.
//
// Test seams:
//   - The ctor accepts the OidLookup sidecar; default is
//     no-op (returns 0). The unit test exercises both the
//     default and custom paths.
//   - `last_decision()` is a const-getter for the most
//     recent emitted PartitionDecision (spec extension;
//     returns a default-initialized decision before the
//     first decide() call).
//   - `kWatchdogTimeoutMs` is a static constexpr int =
//     100; the unit test pins this to 100 to document the
//     spec's watchdog default.
#pragma once

#include <cstdint>
#include <functional>
#include <vector>

#include "timeflux_shmem.hpp"
#include "timeflux_types.hpp"

namespace timeflux::predictor {

class AdvisorPartition {
public:
    // ---- Spec constants (M5 §AdvisorPartition) -------------------------
    // Cold/warm/hot classification thresholds (rows/s on the
    // forecast peak). Pinned by the spec; not exposed as GUCs.
    static constexpr double kColdPeakRowsPerSec = 100.0;
    static constexpr double kHotPeakRowsPerSec  = 10000.0;

    // Cold/warm/hot → {algo, level, to_columnar} mapping. Pinned
    // by the spec. The hot → NONE level is 0 (the spec only
    // defines ZSTD/LZ4 levels).
    static constexpr uint8_t kZstdLevelForCold = 3;
    static constexpr uint8_t kLz4LevelForWarm  = 1;

    // Watchdog default (ms). The watchdog is enforced by the
    // F013 main-loop wiring around the pg_class_snap() call,
    // not by decide() itself. The constant lives on the class
    // so the unit test can pin it to 100 and so the F013
    // wiring has a single source of truth.
    static constexpr int kWatchdogTimeoutMs = 100;

    // ---- OID sidecar (spec extension) ---------------------------------
    // Production wires this to a real pg_class OID extractor
    // (e.g., HeapTupleGetOid(tup) or a manual extraction
    // from ((Form_pg_class) GETSTRUCT(tup))->oid). The
    // default no-op returns 0 for every HeapTuple, so the
    // unit test can construct an AdvisorPartition with the
    // bare ctor and verify everything except the OID field;
    // a second test path uses a custom ctor with a lambda
    // that returns the vector index to verify the OID
    // plumbing.
    using OidLookup = std::function<oid_t(HeapTuple)>;

    // ---- Ctor ----------------------------------------------------------
    // Default ctor: oid_of_ is a no-op (returns 0). Custom
    // ctor: oid_of_ is the supplied lookup. The F013 main
    // loop will construct one AdvisorPartition at startup
    // with a real pg_class OID extractor; decide() is called
    // every 60s tick.
    explicit AdvisorPartition(OidLookup oid_of = OidLookup{});

    // ---- Public interface (M5 spec) -----------------------------------
    // Read the latest forecast + the latest pg_class snapshot
    // and emit a PartitionDecision whose items[] array has
    // one OnePartition per HeapTuple in cls.data. The
    // caller is responsible for:
    //   - calling ShmemStore::pg_class_snap() and the
    //     version double-read consistency check (F013);
    //   - writing the returned decision to
    //     DecisionSlot<PartitionDecision>::write(...)
    //     (F013).
    PartitionDecision decide(const ForecastFrame& f,
                             const Snapshot<std::vector<HeapTuple>>& cls);

    // Spec extension: return the most recently emitted
    // decision (so unit tests can assert post-conditions
    // without re-running the algorithm). Returns a
    // default-initialized PartitionDecision before the
    // first decide() call.
    const PartitionDecision& last_decision() const;

private:
    // ---- Cold/warm/hot internal enum ----------------------------------
    enum class PartitionCategory : uint8_t {
        COLD = 0,
        WARM = 1,
        HOT  = 2,
    };

    // Classify a forecast peak (rows/s) into cold/warm/hot.
    // Pinned thresholds (kColdPeakRowsPerSec / kHotPeakRowsPerSec).
    // COLD if peak < 100; HOT if peak >= 10000; else WARM.
    static PartitionCategory classify(double peak_rows);

    OidLookup          oid_of_;
    PartitionDecision  last_decision_{};
};

}  // namespace timeflux::predictor

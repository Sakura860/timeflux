// src/timeflux_advisor_partition.cpp
// AdvisorPartition implementation. Pure C++17 — no
// postgres.h, no GUC reads, no shmem access. The worker
// main loop (F013) owns the ForecastFrame + pg_class
// snapshot reads and the
// DecisionSlot<PartitionDecision>::write(...) call; the
// advisor is a pure function of (forecast, pg_class_snap).
#include "timeflux_advisor_partition.hpp"

#include <algorithm>

namespace timeflux::predictor {

// ---- ctor -----------------------------------------------------------------

AdvisorPartition::AdvisorPartition(OidLookup oid_of)
    : oid_of_(oid_of ? oid_of : OidLookup{[](HeapTuple) { return oid_t{0}; }}),
      last_decision_{} {
    // If the caller passed a null std::function, install a no-op
    // so decide() never crashes on oid_of_(tuple). The
    // production wiring (F013) will always pass a real
    // pg_class OID extractor; the default no-op is the test's
    // path-of-least-resistance.
}

// ---- classify -------------------------------------------------------------
// Map a forecast peak (rows/s) to a cold/warm/hot category.
//   COLD  if peak <  kColdPeakRowsPerSec (100)
//   HOT   if peak >= kHotPeakRowsPerSec  (10000)
//   WARM  otherwise
// Pinned thresholds; not configurable.

AdvisorPartition::PartitionCategory
AdvisorPartition::classify(double peak_rows) {
    if (peak_rows < kColdPeakRowsPerSec) return PartitionCategory::COLD;
    if (peak_rows >= kHotPeakRowsPerSec) return PartitionCategory::HOT;
    return PartitionCategory::WARM;
}

// ---- decide ---------------------------------------------------------------

PartitionDecision AdvisorPartition::decide(
    const ForecastFrame& f, const Snapshot<std::vector<HeapTuple>>& cls) {

    // 1. Activity signal: predicted write peak over the
    //    60-step horizon. The first prediction (pred[0]) is
    //    the "current level" proxy; the max is the "predicted
    //    peak". The convention matches AdvisorBatch::compute_ratio
    //    (M5/F009). Degenerate forecasts (all-zero curve) give
    //    peak = 0 → cold.
    double peak = 0.0;
    for (int h = 0; h < 60; ++h) {
        if (f.global_write_pred[h] > peak) {
            peak = f.global_write_pred[h];
        }
    }

    // 2. Categorize. The category is computed once per tick
    //    and applied to all partitions in the snapshot.
    const PartitionCategory cat = classify(peak);

    // 3. Initialize the output. version=0 and valid_until_us=0
    //    are placeholders; F013's main-loop wiring fills them
    //    after the write-back to the DecisionSlot.
    PartitionDecision out{};
    out.n               = 0;
    out.fresh           = DecisionFreshness::FRESH;
    out.version         = 0;
    out.valid_until_us  = 0;

    // 4. Emit one OnePartition per HeapTuple. The vector
    //    could be empty (test_zero_partition_snapshot); that's
    //    a valid case — the slot is written with n=0 so the
    //    F013 main loop always has a fresh decision view.
    const std::size_t cap = static_cast<std::size_t>(
        sizeof(out.items) / sizeof(out.items[0]));  // 256
    const std::size_t total = cls.data.size();
    const std::size_t n_emit = total < cap ? total : cap;

    for (std::size_t i = 0; i < n_emit; ++i) {
        PartitionDecision::OnePartition one{};
        one.part_oid = oid_of_(cls.data[i]);
        switch (cat) {
            case PartitionCategory::COLD:
                one.algo         = CompressionAlgo::ZSTD;
                one.level        = kZstdLevelForCold;
                one.to_columnar  = true;
                break;
            case PartitionCategory::WARM:
                one.algo         = CompressionAlgo::LZ4;
                one.level        = kLz4LevelForWarm;
                one.to_columnar  = false;
                break;
            case PartitionCategory::HOT:
                one.algo         = CompressionAlgo::NONE;
                one.level        = 0;
                one.to_columnar  = false;
                break;
        }
        out.items[i] = one;
    }
    out.n = static_cast<uint16_t>(n_emit);

    last_decision_ = out;
    return out;
}

// ---- last_decision --------------------------------------------------------

const PartitionDecision& AdvisorPartition::last_decision() const {
    return last_decision_;
}

}  // namespace timeflux::predictor

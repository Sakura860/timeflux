// src/timeflux_advisor_table.cpp
// AdvisorTable implementation. Pure C++17 — no
// postgres.h, no GUC reads, no shmem access. The worker
// main loop (F013) owns the ForecastFrame + HeatMap +
// pg_class snapshot reads and the
// DecisionSlot<TableDecision>::write(...) call; the
// advisor is a pure function of (forecast, heat_map,
// pg_class_snap) plus the running per-table state.
#include "timeflux_advisor_table.hpp"

#include <set>

namespace timeflux::predictor {

// ---- ctor -----------------------------------------------------------------

AdvisorTable::AdvisorTable(HotTableLRU* lru, OidLookup oid_of)
    : lru_(lru),
      oid_of_(oid_of ? oid_of : OidLookup{[](HeapTuple) { return oid_t{0}; }}),
      current_ttl_{},
      consecutive_write_peak_ticks_(0),
      last_decision_{} {
    // If the caller passed a null std::function for oid_of, install
    // a no-op so decide() never crashes on oid_of_(tuple). The
    // production wiring (F013) will always pass a real pg_class OID
    // extractor; the default no-op is the test's path-of-least-
    // resistance.
}

// ---- classify_heat --------------------------------------------------------
// Map a heat value to a category.
//   FREQUENT  if heat >=  kFrequentQueryHeatThreshold (0.1)
//   IDLE      if heat <   kIdleQueryHeatThreshold     (0.001)
//   NEUTRAL   otherwise (intermediate range)
// Pinned thresholds; not configurable.

AdvisorTable::HeatCategory
AdvisorTable::classify_heat(double heat) {
    if (heat >= kFrequentQueryHeatThreshold) return HeatCategory::FREQUENT;
    if (heat < kIdleQueryHeatThreshold)     return HeatCategory::IDLE;
    return HeatCategory::NEUTRAL;
}

// ---- decide ---------------------------------------------------------------

TableDecision AdvisorTable::decide(
    const ForecastFrame& f, const HeatMap& h,
    const Snapshot<std::vector<HeapTuple>>& cls) {

    // 1. Write-peak counter. peak_label = 1 (WRITE_PEAK) per
    //    types.hpp comment. Any other value (0=IDLE, 2=QUERY_PEAK)
    //    resets the consecutive counter. The migration_recommended
    //    flag applies to all emitted tables once the counter reaches
    //    kMigrationPeakRunLength.
    const bool is_write_peak = (f.peak_label == 1);
    if (is_write_peak) {
        ++consecutive_write_peak_ticks_;
    } else {
        consecutive_write_peak_ticks_ = 0;
    }
    const bool migration_recommended =
        (consecutive_write_peak_ticks_ >= kMigrationPeakRunLength);

    // 2. Initialize the output. version=0 and valid_until_us=0 are
    //    placeholders; F013's main-loop wiring fills them after the
    //    write-back to the DecisionSlot.
    TableDecision out{};
    out.n              = 0;
    out.fresh          = DecisionFreshness::FRESH;
    out.version        = 0;
    out.valid_until_us = 0;

    // 3. Emit one OneTable per heat map entry (up to 64). The
    //    capacity clamp protects against heat maps that exceed
    //    TableDecision::items[64]'s F001 ABI pin.
    const std::size_t cap = static_cast<std::size_t>(
        sizeof(out.items) / sizeof(out.items[0]));  // 64
    const std::size_t total = static_cast<std::size_t>(h.n);
    const std::size_t n_emit = total < cap ? total : cap;

    for (std::size_t i = 0; i < n_emit; ++i) {
        const HeatMap::Entry& e = h.entries[i];
        const oid_t   table_oid = e.table_oid;
        const double  heat      = e.heat;
        const HeatCategory cat  = classify_heat(heat);

        // Get current ttl (initialize to default on first sight).
        // std::map::operator[] inserts a default-constructed entry
        // (0) if the key is absent; we treat 0 as "first sight" and
        // seed it to kDefaultHotTtlMinutes before applying the factor.
        // Invariant: with the current factors (1.5, 0.5) and the
        // round-to-nearest (`+ 0.5`) below, TTL never reaches 0
        // (1 * 0.5 + 0.5 = 1, stays at 1) — so the `if (ttl == 0)`
        // check reliably identifies "first sight" rather than a
        // legitimate zero state. If a future change makes TTL
        // reach 0, switch to current_ttl_.find(oid) to disambiguate.
        uint32_t ttl = current_ttl_[table_oid];
        if (ttl == 0) ttl = kDefaultHotTtlMinutes;

        // Apply the factor with round-to-nearest.
        if (cat == HeatCategory::FREQUENT) {
            ttl = static_cast<uint32_t>(ttl * kHotTtlGrowthFactor + 0.5);
        } else if (cat == HeatCategory::IDLE) {
            ttl = static_cast<uint32_t>(ttl * kHotTtlShrinkFactor + 0.5);
        }
        // NEUTRAL: no change.
        current_ttl_[table_oid] = ttl;

        TableDecision::OneTable one{};
        one.table_oid            = table_oid;
        one.hot_ttl_minutes      = ttl;
        one.migration_recommended = migration_recommended;
        out.items[i] = one;
    }
    out.n = static_cast<uint16_t>(n_emit);

    // 4. DROP removal. Skipped when no LRU is wired (default ctor).
    //    The pg_class snapshot is the source of truth for "which
    //    tables still exist"; any LRU oid not in that set was
    //    DROPped and must be removed.
    if (lru_ != nullptr) {
        std::set<oid_t> pg_class_oids;
        for (const HeapTuple& tup : cls.data) {
            pg_class_oids.insert(oid_of_(tup));
        }
        const auto lru_snap = lru_->snapshot();
        for (oid_t oid : lru_snap) {
            if (oid == 0) continue;  // unused slot
            if (pg_class_oids.find(oid) == pg_class_oids.end()) {
                lru_->remove(oid);
                current_ttl_.erase(oid);  // free the per-table state
            }
        }
    }

    last_decision_ = out;
    return out;
}

// ---- last_decision --------------------------------------------------------

const TableDecision& AdvisorTable::last_decision() const {
    return last_decision_;
}

// ---- reset ----------------------------------------------------------------
// Spec extension. Clears the per-table hot_ttl state and the
// write_peak counter. The production main loop never calls
// reset(); it's a test seam so unit tests can run independent
// cases without cross-contamination.

void AdvisorTable::reset() {
    current_ttl_.clear();
    consecutive_write_peak_ticks_ = 0;
    last_decision_ = TableDecision{};
}

}  // namespace timeflux::predictor

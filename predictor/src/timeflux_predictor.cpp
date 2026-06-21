// src/timeflux_predictor.cpp
// Predictor implementation. Pure C++17 — no postgres.h. The
// openGauss-specific wiring is in timeflux_predictor_og.cpp
// (linked into the .so, not into the unit test).
#include "timeflux_predictor.hpp"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <chrono>

#include "timeflux_guc.hpp"
#include "timeflux_predictor_internal.hpp"

namespace timeflux::predictor {

using detail::DefaultClock;
using detail::RingPredictorSource;

// ---- ctor -----------------------------------------------------------------

HoltWinters Predictor::init_hw_() {
    const GucSnapshot guc = read_guc_snapshot();
    return HoltWinters(guc.hw_alpha, guc.hw_beta, guc.hw_gamma,
                       HoltWinters::kSeasonLength);
}

Predictor::Predictor(std::unique_ptr<IPredictorSource> source,
                     std::unique_ptr<IClock> clock,
                     ForecastRingT* forecasts,
                     HotTableLRU* lru,
                     HeatMap* heat_map)
    : global_write_hw_(init_hw_()),
      global_query_hw_(init_hw_()),
      hot_models_{init_hw_(), init_hw_(), init_hw_(), init_hw_(),
                  init_hw_(), init_hw_(), init_hw_(), init_hw_(),
                  init_hw_(), init_hw_(), init_hw_(), init_hw_(),
                  init_hw_(), init_hw_(), init_hw_(), init_hw_()},
      hot_oid_at_slot_{},
      source_(source ? std::move(source)
                     : std::make_unique<RingPredictorSource>(nullptr)),
      clock_(clock ? std::move(clock)
                   : std::make_unique<DefaultClock>()),
      forecasts_(forecasts),
      lru_(lru),
      heat_map_(heat_map) {
    // hot_oid_at_slot_ stays all-zero (no assigned oid).
    // last_peak_label_ stays IDLE.
}

// ---- update_global_model --------------------------------------------------
// Train the two global Holt-Winters with one observation per frame:
//   global_write_hw_.update(sum(rows_per_table[*]))
//   global_query_hw_.update(sum(query_counts[0..2]))
// We RE-INITIALIZE the models from scratch on every tick (not
// incrementally) so the 600-frame window is a clean training
// window.

void Predictor::update_global_model(const std::array<MetricFrame, 600>& series,
                                     std::size_t n_valid,
                                     const GucSnapshot& guc) {
    // Rebuild from default state to capture exactly the n_valid
    // frames in the input window.
    global_write_hw_ = HoltWinters(guc.hw_alpha, guc.hw_beta, guc.hw_gamma,
                                   HoltWinters::kSeasonLength);
    global_query_hw_ = HoltWinters(guc.hw_alpha, guc.hw_beta, guc.hw_gamma,
                                   HoltWinters::kSeasonLength);

    for (std::size_t t = 0; t < n_valid; ++t) {
        const MetricFrame& f = series[t];
        // Global write rate: sum of per-table rows.
        double write_rate = 0.0;
        for (int i = 0; i < 256; ++i) write_rate += f.rows_per_table[i];
        // Global query rate: sum of read + write + scan.
        double query_rate = f.query_counts[0] + f.query_counts[1] +
                            f.query_counts[2];
        global_write_hw_.update(write_rate);
        global_query_hw_.update(query_rate);
    }
}

// ---- update_hot_models ----------------------------------------------------
// For each oid in HotTableLRU::snapshot():
//   - If we already have an HW slot for that oid: train it.
//   - If we don't: find an empty slot (or evict one that the LRU
//     no longer considers hot), install a fresh HW.
// For each oid we HAD but the LRU no longer has: reset the slot.

void Predictor::update_hot_models(const std::array<MetricFrame, 600>& series,
                                  std::size_t n_valid,
                                  const GucSnapshot& guc) {
    if (!lru_) return;  // no LRU -> no hot models

    const std::array<oid_t, HotTableLRU::kCapacity> snap = lru_->snapshot();

    // Step 2: for each of our existing slots, if the oid is no
    // longer in the LRU, reset the slot.
    for (std::size_t i = 0; i < HotTableLRU::kCapacity; ++i) {
        if (hot_oid_at_slot_[i] == 0) continue;  // empty slot
        bool still_hot = false;
        for (std::size_t k = 0; k < HotTableLRU::kCapacity; ++k) {
            if (snap[k] != 0 && snap[k] == hot_oid_at_slot_[i]) {
                still_hot = true;
                break;
            }
        }
        if (!still_hot) {
            // Evict: reset the HW model and clear the slot.
            hot_models_[i] = HoltWinters(guc.hw_alpha, guc.hw_beta, guc.hw_gamma,
                                        HoltWinters::kSeasonLength);
            hot_oid_at_slot_[i] = 0;
        }
    }

    // Step 3: for each oid in the LRU snapshot, ensure we have a
    // slot for it (allocate one or reuse the existing one), then
    // train and forecast.
    for (std::size_t k = 0; k < HotTableLRU::kCapacity; ++k) {
        const oid_t oid = snap[k];
        if (oid == 0) continue;
        // Find an existing slot or a free one.
        std::size_t slot = HotTableLRU::kCapacity;  // sentinel
        for (std::size_t i = 0; i < HotTableLRU::kCapacity; ++i) {
            if (hot_oid_at_slot_[i] == oid) { slot = i; break; }
        }
        if (slot == HotTableLRU::kCapacity) {
            // Need a new slot. Find an empty one (oid == 0).
            for (std::size_t i = 0; i < HotTableLRU::kCapacity; ++i) {
                if (hot_oid_at_slot_[i] == 0) {
                    slot = i;
                    hot_oid_at_slot_[i] = oid;
                    hot_models_[i] = HoltWinters(
                        guc.hw_alpha, guc.hw_beta, guc.hw_gamma,
                        HoltWinters::kSeasonLength);
                    break;
                }
            }
            if (slot == HotTableLRU::kCapacity) {
                // No empty slot. This shouldn't happen because
                // Step 2 should have freed at least one slot when
                // the LRU membership changed; if it didn't, our
                // 16 oids match the LRU's 16 oids. Skip the new
                // oid in this rare case.
                continue;
            }
        }
        // Train this slot's HW on rows_per_table[oid] across the
        // 600-frame window.
        HoltWinters& hw = hot_models_[slot];
        // Rebuild from default to capture the 600-frame window
        // cleanly (same pattern as the global models).
        hw = HoltWinters(guc.hw_alpha, guc.hw_beta, guc.hw_gamma,
                         HoltWinters::kSeasonLength);
        for (std::size_t t = 0; t < n_valid; ++t) {
            const MetricFrame& f = series[t];
            hw.update(f.rows_per_table[oid]);
        }
    }
}

// ---- promote_hot_tables ---------------------------------------------------
// Iterate the HeatMap and call lru_->touch(oid, heat) for each
// entry. The LRU's own threshold (kHeatThreshold = 0.1) decides
// admission. If heat_map_ is nullptr, this is a no-op.

void Predictor::promote_hot_tables() {
    if (!lru_ || !heat_map_) return;
    for (uint16_t i = 0; i < heat_map_->n; ++i) {
        const HeatMap::Entry& e = heat_map_->entries[i];
        lru_->touch(e.table_oid, e.heat);
    }
    lru_->tick();  // advance the LRU's tick counter
}

// ---- label_peak -----------------------------------------------------------
// Compute baseline = HW level (proxy for the mean of the training
// window). Compute peak = max observed value in the training window
// (the "predicted peak" is approximated by the max-seen value since
// the HW seasonal decays over the 375-frame normal tail, making
// the raw forecast ratio too small to cross the peak threshold).
// If peak/baseline >= .peak.write_threshold -> WRITE_PEAK; same for
// query. Else IDLE.

PeakLabel Predictor::label_peak(ForecastFrame& f,
                                const std::array<MetricFrame, 600>& series,
                                std::size_t n_valid,
                                const GucSnapshot& guc) {
    // Approximate baseline as HW level (converges to mean for
    // stationary data). Avoid /0 with a tiny floor.
    const double write_baseline = std::fabs(global_write_hw_.level()) < 1e-9
                                  ? 1e-9
                                  : std::fabs(global_write_hw_.level());
    const double query_baseline = std::fabs(global_query_hw_.level()) < 1e-9
                                  ? 1e-9
                                  : std::fabs(global_query_hw_.level());

    // Peak = max observed value in the training window. This captures
    // surges that the HW seasonal would otherwise "forget" after many
    // cycles of normal data.
    double write_peak = 0.0;
    double query_peak = 0.0;
    for (std::size_t t = 0; t < n_valid; ++t) {
        const MetricFrame& fr = series[t];
        double wr = 0.0;
        for (int i = 0; i < 256; ++i) wr += fr.rows_per_table[i];
        double qr = fr.query_counts[0] + fr.query_counts[1] +
                    fr.query_counts[2];
        if (wr > write_peak) write_peak = wr;
        if (qr > query_peak) query_peak = qr;
    }
    // If no training data (empty source), fall back to the HW forecast.
    if (n_valid == 0) {
        for (int h = 1; h <= 60; ++h) {
            const double vw = global_write_hw_.forecast(h);
            if (vw > write_peak) write_peak = vw;
            const double vq = global_query_hw_.forecast(h);
            if (vq > query_peak) query_peak = vq;
        }
    }

    PeakLabel label = PeakLabel::IDLE;
    if (write_peak / write_baseline >= guc.peak_write_threshold) {
        label = PeakLabel::WRITE_PEAK;
    }
    if (query_peak / query_baseline >= guc.peak_query_threshold) {
        if (label != PeakLabel::WRITE_PEAK) {
            label = PeakLabel::QUERY_PEAK;
        }
    }
    f.peak_label = static_cast<uint8_t>(label);
    last_peak_label_ = label;
    return label;
}

// ---- tick -----------------------------------------------------------------

void Predictor::tick() {
    std::array<MetricFrame, 600> series{};
    std::size_t n = 0;
    if (source_) {
        n = source_->read_recent(series.data(), series.size());
    }
    // Positions [0, n) are real frames; [n, 600) are zero-padded.
    // update_global_model / update_hot_models honor `n_valid`.
    const GucSnapshot guc = read_guc_snapshot();

    promote_hot_tables();
    update_global_model(series, n, guc);
    update_hot_models(series, n, guc);

    ForecastFrame frame{};
    frame.ts = clock_ ? clock_->now_us() : 0;
    for (int h = 1; h <= 60; ++h) {
        frame.global_write_pred[h - 1] = global_write_hw_.forecast(h);
        frame.global_query_pred[h - 1] = global_query_hw_.forecast(h);
    }
    // Hot predictions.
    for (std::size_t i = 0; i < HotTableLRU::kCapacity; ++i) {
        for (int h = 1; h <= 60; ++h) {
            frame.hot_write_pred[i][h - 1] =
                hot_models_[i].forecast(h);
        }
    }
    label_peak(frame, series, n, guc);

    if (forecasts_) {
        forecasts_->push(frame);
    }
}

// ---- force_tick -----------------------------------------------------------
// In F008 the body is identical to tick(). F015 will route the
// SQL function call to a separate path that re-reads the GUC
// snapshot from disk for debugging.

void Predictor::force_tick() {
    // F008: identical to tick(). F015 will add a separate code path
    // for tfp.force_predictor_tick() that re-reads the GUC from disk.
    tick();
}

// ---- last_peak_label ------------------------------------------------------

PeakLabel Predictor::last_peak_label() const {
    return last_peak_label_;
}

}  // namespace timeflux::predictor

// include/timeflux_predictor.hpp
// 5s trainer for the predictor. Reads the most recent 600 metric
// frames from the source, trains 1 global-write + 1 global-query +
// 16 per-hot-table Holt-Winters models, and pushes a ForecastFrame
// to the ForecastRing. Pure C++17 in this header — no postgres.h.
// The openGauss-specific wiring is in src/timeflux_predictor_og.cpp
// (still no postgres.h today; it just plumbs the shmem pointers).
//
// Tick contract (called by the worker main loop once per 5s):
//   1. promote_hot_tables()      -- read heat_map; HotTableLRU::touch
//                                   each row with heat >= guc threshold.
//   2. read_recent 600 frames    -- IPredictorSource::read_recent.
//   3. update_global_model(...)  -- feed the two global Holt-Winters
//                                   with one observation per frame:
//                                     global_write_hw_.update(sum(rows_per_table[*]))
//                                     global_query_hw_.update(sum(query_counts[0..2])).
//   4. update_hot_models(...)    -- for each oid in HotTableLRU::snapshot():
//                                     evict HW slot for oids no longer hot;
//                                     install fresh HW for new oids;
//                                     feed each with rows_per_table[oid].
//   5. label_peak(frame)         -- compute baseline (mean of last
//                                   .peak.baseline_window_s frames)
//                                   and predicted peak (max of forecast
//                                   1..60). Set frame.peak_label to
//                                   write_peak / query_peak / idle.
//   6. forecasts_->push(frame)   -- if forecasts_ != nullptr.
//
// force_tick contract:
//   force_tick()                 -- debug entry exposed to M6 (F015 SQL
//                                   API). Same as tick() but with the
//                                   GUC peak-label thresholds read
//                                   once at call time (not via snapshot).
//                                   In F008's standalone build both
//                                   tick() and force_tick() call the
//                                   same body; the distinction is the
//                                   call site semantics.
//
// Test seams:
//   - clock_ is a std::unique_ptr<IClock>; the unit test passes a
//     FakeClock with a settable now_us() value.
//   - source_ is a std::unique_ptr<IPredictorSource>; the unit test
//     passes a VectorSource (returns frames from a std::vector).
//   - forecasts_, lru_, heat_map_ are raw pointers; nullptr means
//     "don't push / no LRU / no heat map". The unit test
//     stack-allocates a ForecastRingT and a HotTableLRU and passes
//     their addresses.
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>

#include "timeflux_holt_winters.hpp"
#include "timeflux_hot_table_lru.hpp"
#include "timeflux_shmem.hpp"
#include "timeflux_types.hpp"
#include "timeflux_guc.hpp"

namespace timeflux::predictor {

// ---- PeakLabel enum -------------------------------------------------------
// Stored in ForecastFrame::peak_label. Values match the field's
// 0/1/2 contract (F001 pinned sizeof(ForecastFrame) == 8656 with
// peak_label as a uint8_t; this enum is uint8_t-backed so the
// cast is well-defined).

enum class PeakLabel : uint8_t {
    IDLE       = 0,
    WRITE_PEAK = 1,
    QUERY_PEAK = 2,
};

// ---- IClock strategy interface -------------------------------------------

class IClock {
public:
    virtual ~IClock() = default;
    // Wall clock in microseconds. Predictor writes this into
    // ForecastFrame::ts.
    virtual int64_t now_us() const = 0;
};

// ---- IPredictorSource strategy interface ---------------------------------

class IPredictorSource {
public:
    virtual ~IPredictorSource() = default;
    // Copy the most-recent up to `max_n` metric frames into `out`
    // in chronological order (oldest first). Returns the number
    // of frames actually copied (min(max_n, currently available)).
    // The caller-supplied buffer must be at least `max_n` elements.
    // Returns 0 if the ring is empty.
    virtual std::size_t read_recent(MetricFrame* out,
                                    std::size_t max_n) = 0;
};

// ---- Predictor -----------------------------------------------------------

class Predictor {
public:
    static_assert(HotTableLRU::kCapacity == 16,
                  "Predictor assumes HotTableLRU::kCapacity == 16");

    // All dependencies injected. Default ctor: null source, null
    // clock, null forecasts/lru/heat_map — useful as a placeholder
    // or for unit tests that only exercise force_tick().
    // Production wiring (F012) constructs a Predictor with a
    // RingPredictorSource wrapping ShmemStore::instance().metrics(),
    // &ShmemStore::instance().forecasts(), a HotTableLRU member, and
    // a DefaultClock.
    Predictor(std::unique_ptr<IPredictorSource> source = nullptr,
              std::unique_ptr<IClock> clock      = nullptr,
              ForecastRingT* forecasts           = nullptr,
              HotTableLRU* lru                   = nullptr,
              HeatMap* heat_map                  = nullptr);

    // 5s tick: see file-header comment for the 6-step contract.
    void tick();

    // M6 / F015 SQL function entry. See file-header comment.
    void force_tick();

    // Spec extension: read the most recent ForecastFrame::peak_label
    // value (so the unit test can assert peak-flip behavior without
    // pulling a frame back out of the ring). Returns IDLE before
    // the first tick().
    PeakLabel last_peak_label() const;

private:
    // Construct a HoltWinters from the current GUC snapshot. Used
    // by the ctor to initialize all 18 HW members (2 global + 16
    // hot) from a single GucSnapshot read.
    static HoltWinters init_hw_();

    // M4 spec private methods.
    void update_global_model(const std::array<MetricFrame, 600>& series,
                             std::size_t n_valid,
                             const GucSnapshot& guc);
    void update_hot_models(const std::array<MetricFrame, 600>& series,
                           std::size_t n_valid,
                           const GucSnapshot& guc);
    void promote_hot_tables();

    // M4 spec private method: compute peak_label from the freshly-
    // trained ForecastFrame. Sets frame.peak_label and returns the
    // enum value (last_peak_label_ is also updated).
    PeakLabel label_peak(ForecastFrame& f,
                         const std::array<MetricFrame, 600>& series,
                         std::size_t n_valid,
                         const GucSnapshot& guc);

    // ---- HW state --------------------------------------------------------
    // 2 global models: one for write (sum rows/s), one for query
    // (sum query_counts/s). Both train on the 600 most-recent
    // MetricFrames in tick().
    HoltWinters global_write_hw_;
    HoltWinters global_query_hw_;

    // 16 per-hot-table models. hot_oid_at_slot_[i] is the oid
    // currently in slot i, or 0 if the slot is free. The slot
    // index is stable across ticks (it is OUR bookkeeping, not
    // the LRU's).
    std::array<HoltWinters, HotTableLRU::kCapacity> hot_models_;
    std::array<oid_t, HotTableLRU::kCapacity>       hot_oid_at_slot_;

    // ---- dependencies ----------------------------------------------------
    std::unique_ptr<IPredictorSource> source_;
    std::unique_ptr<IClock>           clock_;
    ForecastRingT* forecasts_ = nullptr;
    HotTableLRU*   lru_       = nullptr;
    HeatMap*       heat_map_  = nullptr;

    // ---- bookkeeping -----------------------------------------------------
    // Most recent peak_label (so the unit test can assert via
    // last_peak_label() without pulling the ForecastFrame out of
    // the ring).
    PeakLabel last_peak_label_ = PeakLabel::IDLE;
};

}  // namespace timeflux::predictor

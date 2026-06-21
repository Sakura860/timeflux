// include/timeflux_advisor_batch.hpp
// 1s advisor that translates a ForecastFrame into a BatchDecision.
// Pure C++17 in this header — no postgres.h, no GUC reads, no
// shmem allocation. The worker main loop (F012) owns the
// ForecastFrame read (snap_latest_forecast) and the
// DecisionSlot<BatchDecision>::write(...) call; the advisor is
// a pure function of the forecast frame.
//
// Action factors (spec-pinned, M5 §AdvisorBatch):
//   WRITE_PEAK  →  batch_size *= 1.5,  commit_delay_ms += 50
//   QUERY_PEAK  →  batch_size *= 0.7,  commit_delay_ms -= 20
//
// Hysteresis (spec-pinned):
//   To enter UP:   write_ratio >= 1.5
//   To enter DOWN: query_ratio >= 1.2
//   To exit UP:    write_ratio < 1.2   (stay up otherwise)
//   To exit DOWN:  query_ratio < 1.2   (stay down otherwise)
//
// "Ratio" definition (load_ratio = max(pred[0..59]) / pred[0]):
//   The 60-step forecast curve starts at the current level
//   (pred[0]) and trends to a peak (max of h=1..60). A flat
//   forecast gives ratio ≈ 1.0; a 10× surge gives ratio = 10.0.
//   This decouples the advisor's hysteresis from the predictor's
//   own peak_label logic (F008's threshold), so the band is
//   independently testable.
//
// Test seams:
//   - The ctor takes (initial_batch_size, initial_commit_delay_ms)
//     with defaults 1000 / 0. The unit test exercises both the
//     default and custom paths.
//   - `last_decision()` is a const-getter for the most recent
//     emitted BatchDecision (spec extension; returns a
//     default-initialized decision before the first decide() call).
#pragma once

#include <cstdint>

#include "timeflux_types.hpp"

namespace timeflux::predictor {

class AdvisorBatch {
public:
    // ---- Spec constants (M5 §AdvisorBatch) -----------------------------
    // Action factors and hysteresis thresholds are spec-pinned and
    // are NOT exposed as GUCs (the F002 GUC set has only
    // .advisor_batch.interval_ms; no action / threshold GUCs).
    static constexpr double kWriteBatchFactor   = 1.5;
    static constexpr int    kWriteDelayDeltaMs  = 50;
    static constexpr double kQueryBatchFactor   = 0.7;
    static constexpr int    kQueryDelayDeltaMs  = 20;
    static constexpr double kUpTrigger          = 1.5;  // write_ratio >= → enter UP
    static constexpr double kDownTrigger        = 1.2;  // query_ratio >= → enter DOWN

    // ---- Ctor ----------------------------------------------------------
    // Initialize the running batch_size and commit_delay_ms. The
    // worker main loop (F012) constructs one AdvisorBatch at
    // startup and calls decide() every 1s tick.
    AdvisorBatch(uint32_t initial_batch_size      = 1000,
                 uint32_t initial_commit_delay_ms = 0);

    // ---- Public interface (M5 spec) -----------------------------------
    // Read the latest forecast and emit a BatchDecision. The
    // caller is responsible for writing the returned decision
    // to the shmem DecisionSlot<BatchDecision> (F012 does this).
    BatchDecision decide(const ForecastFrame& f);

    // Spec extension: return the most recently emitted decision
    // (so unit tests can assert post-conditions without re-
    // running the algorithm). Returns a default-initialized
    // BatchDecision before the first decide() call.
    const BatchDecision& last_decision() const;

private:
    // ---- Internal state machine ----------------------------------------
    enum class Action : uint8_t { NEUTRAL = 0, UP = 1, DOWN = 2 };

    // Compute load_ratio = max(pred[0..59]) / pred[0]. The first
    // prediction is the "current level" proxy; the max is the
    // "predicted peak" over the 60-step horizon. Returns 1.0 if
    // pred[0] is < 1e-9 (degenerate forecast; no signal).
    static double compute_ratio(const double pred[60]);

    uint32_t      current_batch_size_;
    uint32_t      current_commit_delay_ms_;
    Action        last_action_;
    BatchDecision last_decision_{};
};

}  // namespace timeflux::predictor

// src/timeflux_advisor_batch.cpp
// AdvisorBatch implementation. Pure C++17 — no postgres.h, no
// GUC reads, no shmem access. The worker main loop (F012)
// owns the ForecastFrame read and the DecisionSlot<BatchDecision>
// write; the advisor is a pure function of the forecast.
#include "timeflux_advisor_batch.hpp"

#include <cmath>

namespace timeflux::predictor {

// ---- ctor -----------------------------------------------------------------

AdvisorBatch::AdvisorBatch(uint32_t initial_batch_size,
                            uint32_t initial_commit_delay_ms)
    : current_batch_size_(initial_batch_size),
      current_commit_delay_ms_(initial_commit_delay_ms),
      last_action_(Action::NEUTRAL),
      last_decision_{} {
    // last_decision_ stays default (zeros); last_action_ = NEUTRAL.
}

// ---- compute_ratio --------------------------------------------------------
// "Load ratio" = max(pred[0..59]) / pred[0]. The first prediction
// (h=1 step ahead) is the "current level" proxy; the max of h=1..60
// is the "predicted peak" over the 60-step horizon. A flat forecast
// gives ratio ≈ 1.0; a 10× surge gives ratio = 10.0. Degenerate
// forecast (pred[0] < 1e-9) returns 1.0 to avoid div-by-zero and
// to keep the advisor inactive on cold-start / no-signal frames.

double AdvisorBatch::compute_ratio(const double pred[60]) {
    const double baseline = pred[0];
    if (baseline < 1e-9) return 1.0;
    double peak = 0.0;
    for (int h = 0; h < 60; ++h) {
        if (pred[h] > peak) peak = pred[h];
    }
    return peak / baseline;
}

// ---- decide ---------------------------------------------------------------

BatchDecision AdvisorBatch::decide(const ForecastFrame& f) {
    const double write_ratio = compute_ratio(f.global_write_pred);
    const double query_ratio = compute_ratio(f.global_query_pred);

    // 3-state hysteresis machine. The dead-band is [1.2, 1.5] on
    // the write side (entry 1.5, exit 1.2) and [1.2, ∞] on the
    // query side (entry 1.2, exit 1.2 — i.e., once DOWN, only
    // return to NEUTRAL when the query ratio drops below 1.2).
    Action next_action = last_action_;
    if (last_action_ == Action::NEUTRAL) {
        if (write_ratio >= kUpTrigger) {
            next_action = Action::UP;
        } else if (query_ratio >= kDownTrigger) {
            next_action = Action::DOWN;
        }
        // else: stay NEUTRAL
    } else if (last_action_ == Action::UP) {
        if (write_ratio < kDownTrigger) {
            next_action = Action::NEUTRAL;  // write surge subsided
        }
        // else: stay UP
    } else if (last_action_ == Action::DOWN) {
        if (query_ratio < kDownTrigger) {
            next_action = Action::NEUTRAL;  // query surge subsided
        }
        // else: stay DOWN
    }

    // Apply the action. The NEUTRAL branch is a no-op (keep current
    // values). UP and DOWN mutate the running state.
    //
    // Hysteresis re-apply rules:
    //   - UP: only re-apply when entering from NEUTRAL or when the
    //     write_ratio is still >= kUpTrigger. In the dead-band
    //     [kDownTrigger, kUpTrigger) we hold without mutating
    //     (prevents oscillation when the forecast curve settles
    //     just above the exit threshold).
    //   - DOWN: always re-apply when the state is DOWN (entry and
    //     exit thresholds are the same, so there's no dead-band).
    if (next_action == Action::UP) {
        if (last_action_ == Action::NEUTRAL || write_ratio >= kUpTrigger) {
            current_batch_size_ = static_cast<uint32_t>(
                current_batch_size_ * kWriteBatchFactor + 0.5);
            current_commit_delay_ms_ += static_cast<uint32_t>(kWriteDelayDeltaMs);
        }
        // else: dead-band hold, no mutation
    } else if (next_action == Action::DOWN) {
        current_batch_size_ = static_cast<uint32_t>(
            current_batch_size_ * kQueryBatchFactor + 0.5);
        // Clamp commit_delay_ms at 0 (it must not go negative).
        if (current_commit_delay_ms_ > static_cast<uint32_t>(kQueryDelayDeltaMs)) {
            current_commit_delay_ms_ -= static_cast<uint32_t>(kQueryDelayDeltaMs);
        } else {
            current_commit_delay_ms_ = 0;
        }
    }
    // NEUTRAL: no mutation.

    last_action_ = next_action;

    BatchDecision out{};
    out.batch_size      = current_batch_size_;
    out.commit_delay_ms = current_commit_delay_ms_;
    out.fresh           = DecisionFreshness::FRESH;
    out.valid_until_us  = 0;  // F012 main loop populates this
    out.version         = 0;  // DecisionSlot::write sets this

    last_decision_ = out;
    return out;
}

// ---- last_decision --------------------------------------------------------

const BatchDecision& AdvisorBatch::last_decision() const {
    return last_decision_;
}

}  // namespace timeflux::predictor

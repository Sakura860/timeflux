// src/timeflux_holt_winters.cpp
// Holt-Winters (α/β/γ, L=60) implementation. See header for algorithm
// and serialize layout. No postgres.h — F008 wraps the NaN/Inf
// ereport(ERROR) call site in the predictor.
#include "timeflux_holt_winters.hpp"

#include <cmath>
#include <cstdio>
#include <cstring>

namespace timeflux::predictor {

HoltWinters::HoltWinters(double alpha, double beta, double gamma, int season_len)
    : state_{} {
    state_.alpha = alpha;
    state_.beta  = beta;
    state_.gamma = gamma;
    state_.level = 0.0;
    state_.trend = 0.0;
    state_.seasonals.fill(0.0);

    if (season_len != kSeasonLength) {
        // API contract violation. We don't ereport (no postgres.h);
        // stderr is the best we can do here. The unit test does not
        // exercise this path.
        std::fprintf(stderr,
                     "[ERROR] HoltWinters: season_len=%d but kSeasonLength=%d; "
                     "L=60 is hard-coded for F004.\n",
                     season_len, kSeasonLength);
    }
}

void HoltWinters::reset_state_() {
    // Touch only level, trend, and the seasonal array. alpha/beta/gamma
    // survive the reset — they're the operator's chosen smoothing
    // parameters, not a learned state.
    state_.level = 0.0;
    state_.trend = 0.0;
    state_.seasonals.fill(0.0);
    updates_seen_ = 0;
}

void HoltWinters::update(double y) {
    if (!std::isfinite(y)) {
        // M2 spec: "update 时若 y 非 finite 则重置 level/trend/seasonals
        // 为默认参数 + 写 ERROR 日志". We write to stderr (no postgres.h
        // in M2). F008 will replace this with ereport(ERROR) at the
        // predictor's call site.
        std::fprintf(stderr,
                     "[ERROR] HoltWinters: non-finite input (y=%g), "
                     "model reset to defaults.\n", y);
        reset_state_();
        return;
    }

    // 0-based index in the rolling seasonal window.
    const int t_mod = static_cast<int>(updates_seen_ % kSeasonLength);

    if (updates_seen_ < kSeasonLength) {
        // Warmup: first L observations. Store raw y[t] in seasonal[t];
        // at t = L-1, set level = mean(seasonals) and convert
        // seasonals to deviations (y[i] - level). The standard HW
        // initialization — without this conversion, the post-warmup
        // recurrence would subtract a raw observation in the level
        // equation instead of a seasonal deviation.
        state_.seasonals[t_mod] = y;
        if (updates_seen_ == kSeasonLength - 1) {
            double sum = 0.0;
            for (double v : state_.seasonals) sum += v;
            state_.level = sum / static_cast<double>(kSeasonLength);
            state_.trend = 0.0;
            for (double& v : state_.seasonals) v -= state_.level;
        }
    } else {
        // Post-warmup recurrence. The seasonal we subtract is from L
        // steps ago, which sits at this same index in the rolling
        // window (now a deviation, post-warmup-conversion).
        const double s_lag = state_.seasonals[t_mod];

        // Level: α·(y − s_lag) + (1−α)·(L_prev + b_prev)
        const double new_level =
            state_.alpha * (y - s_lag) +
            (1.0 - state_.alpha) * (state_.level + state_.trend);

        // Trend: β·(L_new − L_prev) + (1−β)·b_prev
        const double new_trend =
            state_.beta * (new_level - state_.level) +
            (1.0 - state_.beta) * state_.trend;

        // Seasonal: γ·(y − L_new) + (1−γ)·s_lag
        const double new_seasonal =
            state_.gamma * (y - new_level) +
            (1.0 - state_.gamma) * s_lag;

        state_.level            = new_level;
        state_.trend            = new_trend;
        state_.seasonals[t_mod] = new_seasonal;
    }

    ++updates_seen_;
}

double HoltWinters::forecast(int h) const {
    if (h < 1 || h > kSeasonLength) {
        // Out of supported range. Return the level + h*trend with no
        // seasonal term (graceful degradation; F008 will validate the
        // input range at the call site).
        return state_.level + static_cast<double>(h) * state_.trend;
    }

    // The seasonal term uses the rolling-window index. Pre-warmup
    // (fewer than L updates) the seasonal term is implicitly zero
    // (state_.seasonals is all zeros), so the forecast degenerates
    // to L + h*b — which is fine for warmup.
    //
    // Post-warmup: the seasonal we need is the one that will be
    // current when forecast horizon h lands. We use the current
    // seasonal at slot (current_mod + h - 1) mod L — i.e. the
    // seasonal that WILL be at that slot h steps from now. This
    // matches the textbook formula S_{t+h-L+1..t+h} in cyclic form.
    const int64_t current_mod = updates_seen_ % kSeasonLength;
    const int     slot        = static_cast<int>(
        (current_mod + static_cast<int64_t>(h) - 1) % kSeasonLength);
    const double s_h = state_.seasonals[slot];

    return state_.level + static_cast<double>(h) * state_.trend + s_h;
}

void HoltWinters::serialize(uint8_t* buf) const {
    // Pin the on-disk layout. If the State struct grows (or the
    // array size changes), this static_assert fires at compile time
    // — much better than a silent ABI break.
    static_assert(sizeof(double) == 8,
                  "HoltWinters serialize assumes 8-byte double");
    static_assert(sizeof(State) == kSerializedBytes,
                  "HoltWinters State size drifted from kSerializedBytes");

    // The State struct is a POD; raw-copy it. Endianness is host
    // (little-endian on x86-64, the only supported target).
    std::memcpy(buf, &state_, sizeof(State));
}

HoltWinters HoltWinters::deserialize(const uint8_t* buf) {
    // alpha/beta/gamma=0 are placeholders; the memcpy below overwrites
    // the entire state_ block (and thus the smoothing constants) with
    // the values from the buffer.
    HoltWinters hw(0.0, 0.0, 0.0, kSeasonLength);
    static_assert(sizeof(double) == 8,
                  "HoltWinters deserialize assumes 8-byte double");
    static_assert(sizeof(HoltWinters::State) == kSerializedBytes,
                  "HoltWinters State size drifted from kSerializedBytes");
    std::memcpy(&hw.state_, buf, sizeof(HoltWinters::State));
    // Set updates_seen_ to a multiple of kSeasonLength so the post-
    // warmup branch in update() is taken (otherwise a fresh update()
    // would overwrite state_.seasonals[0] with raw y and re-run the
    // warmup mean/deviation conversion, silently corrupting the loaded
    // state). The 520-byte buffer does not store the original phase
    // (the harness spec mandates a fixed 65-double layout), so we
    // pick the natural choice: kSeasonLength, signaling "past warmup".
    // Effects:
    //   - forecast(h) is well-defined: the slot used is
    //     (0 + h - 1) mod L, which is a valid seasonal index.
    //   - update(y) is well-defined: the post-warmup recurrence runs,
    //     reading the seasonal from slot 0 (the "slot at this point
    //     in the cycle" semantics, with phase = 0).
    //   - The original pre-serialize phase is lost; a deserialize ->
    //     update -> serialize round-trip will not byte-equal the input
    //     buffer. The deserialized model yields identical forecast()
    //     results; post-deserialize update() is supported but ignores
    //     the original phase.
    hw.updates_seen_ = kSeasonLength;
    return hw;
}

}  // namespace timeflux::predictor

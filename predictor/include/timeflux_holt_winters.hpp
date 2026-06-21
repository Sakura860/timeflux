// include/timeflux_holt_winters.hpp
// Holt-Winters triple exponential smoothing. Pure C++ — no openGauss
// dependency, no globals, no thread-local state. Independently testable
// with bare g++.
//
// Algorithm (additive seasonality, linear trend):
//   L_t = α(y_t − S_{t−L}) + (1−α)(L_{t−1} + b_{t−1})
//   b_t = β(L_t − L_{t−1})         + (1−β)b_{t−1}
//   S_t = γ(y_t − L_t)             + (1−γ)S_{t−L}
//   ŷ_{t+h} = L_t + h·b_t + S_{t−L+((h−1) mod L)+1}
//
// Season length is fixed at L = kSeasonLength = 60. The ctor takes
// season_len for API symmetry and validates it equals 60; we don't
// pay for a runtime-configurable L (the buffer layout is fixed and
// shmem ABI would force an ABI bump on every L change).
//
// NaN/Inf guard: update(y) with !std::isfinite(y) resets level, trend,
// and seasonals to 0.0 and writes a single line to stderr. The
// predictor (F008) wraps the same call site with ereport(ERROR).
//
// Serialize layout (520 bytes = 65 doubles, little-endian host):
//   offset 0   : alpha    (double)
//   offset 8   : beta     (double)
//   offset 16  : gamma    (double)
//   offset 24  : level    (double)
//   offset 32  : trend    (double)
//   offset 40  : seasonals[0..59] (60 doubles, 480 bytes)
//   total 520 bytes
//
// The season_len is NOT stored in the buffer — it's a compile-time
// invariant. A deserialize of a 520-byte buffer from a model with
// L != 60 would be an ABI violation; we don't guard against it.
#pragma once

#include <array>
#include <cstdint>

namespace timeflux::predictor {

class HoltWinters {
public:
    // Season length is fixed for the lifetime of the model. F004 hard-
    // codes L = 60; future ABI bumps can revisit.
    static constexpr int kSeasonLength = 60;

    // Serialized buffer size: 3 (alpha, beta, gamma) + 1 (level) + 1
    // (trend) + 60 (seasonals) = 65 doubles = 520 bytes.
    static constexpr std::size_t kSerializedBytes = 65 * sizeof(double);

    // Construct with the three smoothing constants. season_len must
    // equal kSeasonLength; on mismatch we log a warning to stderr and
    // proceed (the model still works, just with whatever season_len was
    // claimed — the buffer layout is fixed at L=60 regardless).
    // State (level, trend, seasonals) is zero-initialized; the model
    // trains itself on the first kSeasonLength update() calls.
    HoltWinters(double alpha, double beta, double gamma, int season_len);

    // Feed one observation. Recurrence updates level, trend, and the
    // rolling seasonal index. If !std::isfinite(y), the model is
    // RESET to defaults (level=0, trend=0, seasonals=zeros) and a
    // single-line error is written to stderr.
    void update(double y);

    // Forecast h steps ahead. h ∈ [1, 60]. Returns the level +
    // h*trend + seasonal-from-rotation. Pre-training (fewer than
    // kSeasonLength updates), the seasonal term is 0.0 so the
    // forecast is just L + h*b — which is fine for warmup.
    // Out-of-range h returns level + h·trend (no seasonal term).
    double forecast(int h) const;

    // Serialize state into a 520-byte buffer. memcpy-based; no host
    // byte-order translation (host must be little-endian — true for
    // x86-64, the only supported target).
    void serialize(uint8_t* buf) const;

    // Reconstruct from a 520-byte buffer. The reconstructed model has
    // the same state as the source at the time of serialize(); the
    // next forecast(h) returns the same value (within 1 ULP of
    // double precision = < 1e-9 absolute error for any h).
    static HoltWinters deserialize(const uint8_t* buf);

    // Read-only accessors for the unit test (and for F008's white-box
    // tests). Not part of the M2 public interface.
    double level()  const { return state_.level;  }
    double trend()  const { return state_.trend;  }
    const std::array<double, kSeasonLength>& seasonals() const {
        return state_.seasonals;
    }

private:
    // Single POD state block. Keeps the buffer layout obvious.
    struct State {
        double alpha;
        double beta;
        double gamma;
        double level;
        double trend;
        std::array<double, kSeasonLength> seasonals;
    };
    State state_{};

    // Tracks total update() calls modulo kSeasonLength. Used as the
    // seasonal index. After 2*kSeasonLength updates, the model is
    // fully trained (all seasonals have been written at least twice).
    int64_t updates_seen_ = 0;

    // Reset level, trend, seasonals to 0; do NOT touch alpha/beta/gamma.
    void reset_state_();
};

}  // namespace timeflux::predictor

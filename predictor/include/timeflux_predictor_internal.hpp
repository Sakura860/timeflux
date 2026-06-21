// include/timeflux_predictor_internal.hpp
// Internal types shared between timeflux_predictor.cpp and
// timeflux_predictor_og.cpp. NOT for public consumption — the
// unit test passes its own FakeClock and VectorSource.
#pragma once

#include "timeflux_predictor.hpp"
#include "timeflux_shmem.hpp"

#include <chrono>
#include <cstdint>

namespace timeflux::predictor::detail {

class DefaultClock : public IClock {
public:
    int64_t now_us() const override {
        using namespace std::chrono;
        return static_cast<int64_t>(
            duration_cast<microseconds>(steady_clock::now().time_since_epoch())
                .count());
    }
};

class RingPredictorSource : public IPredictorSource {
public:
    explicit RingPredictorSource(MetricRingT* ring) : ring_(ring) {}
    std::size_t read_recent(MetricFrame* out, std::size_t max_n) override {
        if (!ring_) return 0;
        std::size_t n = 0;
        ring_->read_recent(out, max_n, &n);
        return n;
    }
private:
    MetricRingT* ring_;
};

}  // namespace timeflux::predictor::detail

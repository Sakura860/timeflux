// src/timeflux_predictor_og.cpp
// Production wiring for the openGauss predictor. Builds a Predictor
// with the shmem-backed source, the shmem forecasts ring, a member
// HotTableLRU, the shmem heat_map, and the DefaultClock. Pure C++17
// (no postgres.h) — same two-file split as F007's collector.
#include "timeflux_predictor.hpp"

#include "timeflux_guc.hpp"
#include "timeflux_shmem.hpp"
#include "timeflux_predictor_internal.hpp"

#include <chrono>
#include <memory>

namespace timeflux::predictor {

using detail::DefaultClock;
using detail::RingPredictorSource;

namespace {

// Heap-allocated LRU so the Predictor can hold a stable pointer
// to it across ticks. Capacity 16 matches the F002 GUC default
// and the M2 spec's hard-coded 16.
class HotLRUHolder {
public:
    HotTableLRU lru;
    HotLRUHolder() : lru(HotTableLRU::kCapacity) {}
};

}  // namespace

// Factory: returns a fully-wired Predictor backed by shmem.
std::unique_ptr<Predictor> MakeOpenGaussPredictor() {
    ShmemStore& s = ShmemStore::instance();
    // F012 bugfix: the HotLRUHolder was a local unique_ptr, which was
    // destroyed when this function returned, leaving the Predictor's
    // lru_ptr dangling (use-after-free on the next tick). Use a
    // function-scope static so the holder outlives the returned
    // Predictor (which is itself held by a unique_ptr in main_entry).
    // The static is initialized once on first call (C++11 thread-safe)
    // and lives for the bgworker's lifetime. This is single-bgworker
    // safe; a multi-bgworker design would need a different approach.
    static auto lru_holder = std::make_unique<HotLRUHolder>();
    HotTableLRU* lru_ptr = &lru_holder->lru;

    auto src = std::unique_ptr<IPredictorSource>(
        new RingPredictorSource(&s.metrics()));
    auto clock = std::unique_ptr<IClock>(new DefaultClock);

    return std::unique_ptr<Predictor>(new Predictor(
        std::move(src),
        std::move(clock),
        &s.forecasts(),
        lru_ptr,
        &s.heat_map()));
}

}  // namespace timeflux::predictor

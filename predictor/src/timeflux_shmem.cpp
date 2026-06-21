// src/timeflux_shmem.cpp
// Concrete shmem allocation for timeflux_predictor.
// The header (timeflux_shmem.hpp) holds the lock-free templates; this file
// just places them into the openGauss shmem arena.
#include "timeflux_shmem.hpp"

#include "postgres.h"
#include "knl/knl_variable.h"
#include "storage/shmem.h"
#include "storage/pg_shmem.h"
#include "utils/atomic.h"

#include <cstring>
#include <new>

namespace timeflux::predictor {

namespace {

// Anonymous namespace: the only ground truth for layout. If you change a
// size here, you must also change M1 spec's "shmem 三段分配" section.
constexpr Size kMetricsBytes  = sizeof(MetricRingT);
constexpr Size kForecastsBytes = sizeof(LockFreeRing<ForecastFrame, 720>);
constexpr Size kSlotBatchBytes = sizeof(DecisionSlot<BatchDecision>);
constexpr Size kSlotPartitionBytes = sizeof(DecisionSlot<PartitionDecision>);
constexpr Size kSlotTableBytes = sizeof(DecisionSlot<TableDecision>);
constexpr Size kHealthBytes = sizeof(HealthFlags);
constexpr Size kHeatMapBytes = sizeof(HeatMap);

struct ShmemLayout {
    MetricRingT                       metrics;
    LockFreeRing<ForecastFrame, 720>  forecasts;
    DecisionSlot<BatchDecision>       slot_batch;
    DecisionSlot<PartitionDecision>   slot_partition;
    DecisionSlot<TableDecision>       slot_table;
    HealthFlags                       health;
    HeatMap                           heat_map;
};

constexpr Size kShmemLayoutBytes = sizeof(ShmemLayout);

ShmemLayout*       g_layout = nullptr;
std::atomic<version_t>  g_pg_class_version{0};

}  // namespace

ShmemStore& ShmemStore::instance() {
    static ShmemStore s;
    return s;
}

void ShmemStore::request_shmem() {
    // Reserve the size so postmaster knows how much to allocate.
    RequestAddinShmemSpace(kShmemLayoutBytes);
}

void ShmemStore::init_or_attach() {
    bool found = false;
    void* addr = ShmemInitStruct("timeflux_predictor_shmem",
                                 kShmemLayoutBytes, &found);
    if (addr == nullptr) {
        // ShmemInitStruct already ereport(ERROR)s on failure; this line is
        // unreachable but kept for static analyzers.
        ereport(ERROR, (errmsg("timeflux_predictor: ShmemInitStruct returned null")));
    }
    g_layout = static_cast<ShmemLayout*>(addr);
    if (!found) {
        // First-time init: placement-new zero-initializes every member.
        // (Plain structs with std::array are already zero-init in C++.)
        std::memset(addr, 0, kShmemLayoutBytes);
        g_pg_class_version.store(0, std::memory_order_relaxed);
    }
    // Idempotent: a second call (re-attach after crash) just rebinds the
    // pointer without touching existing data.
}

MetricRingT& ShmemStore::metrics()            { return g_layout->metrics; }
ForecastRingT& ShmemStore::forecasts() { return g_layout->forecasts; }
DecisionSlot<BatchDecision>&     ShmemStore::slot_batch()     { return g_layout->slot_batch; }
DecisionSlot<PartitionDecision>& ShmemStore::slot_partition() { return g_layout->slot_partition; }
DecisionSlot<TableDecision>&     ShmemStore::slot_table()     { return g_layout->slot_table; }
HealthFlags& ShmemStore::health()             { return g_layout->health; }
HeatMap&     ShmemStore::heat_map()           { return g_layout->heat_map; }

Snapshot<std::vector<HeapTuple>> ShmemStore::pg_class_snap() {
    // Bump the version monotonically and return an empty list. The actual
    // syscache scan is wired in by F003 (worker startup) once the worker
    // is alive; F001 only needs to prove the version-monotonicity invariant
    // called out in M1 spec's "Test points" section.
    const version_t v =
        g_pg_class_version.fetch_add(1, std::memory_order_release) + 1;
    return Snapshot<std::vector<HeapTuple>>(std::vector<HeapTuple>{}, v);
}

}  // namespace timeflux::predictor

// src/timeflux_tick_og.cpp
// Production wiring for the v0.2 TickEngine. Constructs a Collector
// with the shmem-backed openGauss source (F007's MakeOpenGaussCollector
// Source) + the shmem metrics ring + heat map, and a Predictor via
// F008's MakeOpenGaussPredictor() (which is itself shmem-wired).
// Pure C++17 — no postgres.h. Same two-file split as F007's
// collector_og.cpp and F008's predictor_og.cpp.
//
// This file is intentionally NOT linked into the unit test
// (test/unit/Makefile's test_tick rule does not pick it up). The
// unit test exercises TickEngine with injected fake dependencies;
// production exercises it via MakeProductionTickEngine() below,
// called from src/timeflux_sql.cpp's tfp_tick() entry point.
#include "timeflux_tick.hpp"
#include "timeflux_collector.hpp"
#include "timeflux_predictor.hpp"
#include "timeflux_shmem.hpp"

#include <memory>
#include <utility>

namespace timeflux::predictor {

// Forward declarations of the openGauss-flavored factories. These are
// defined in src/timeflux_collector_og.cpp (F007) and
// src/timeflux_predictor_og.cpp (F008) but are not exposed in any
// header — v0.1's timeflux_workers.cpp used the same forward-decl
// pattern. Keeping them out of headers prevents the unit test from
// transitively depending on the openGauss-specific .cpp files.
std::unique_ptr<ICollectorSource> MakeOpenGaussCollectorSource();
std::unique_ptr<Predictor>        MakeOpenGaussPredictor();

// Production factory. Builds a fully shmem-wired TickEngine.
//
// Called from src/timeflux_sql.cpp's tfp_tick() entry. Per the M6 spec
// ("每次 tfp.tick() 调都新建 TickEngine 实例"), each SQL call gets a
// fresh engine — but the underlying shmem state (metrics ring, forecasts
// ring, slot_batch, heat map, HealthFlags) is shared across calls.
//
// The Predictor's internal HotTableLRU is held by a function-scope
// static inside MakeOpenGaussPredictor() (per F012's v0.1 bugfix —
// see src/timeflux_predictor_og.cpp's comment). That single LRU
// outlives any one TickEngine instance and is the right place for
// the "hot table" memory to live (it carries over between SQL calls).
std::unique_ptr<TickEngine> MakeProductionTickEngine() {
    ShmemStore& s = ShmemStore::instance();
    auto col_source = MakeOpenGaussCollectorSource();
    auto collector  = std::make_unique<Collector>(
        std::move(col_source), &s.metrics(), &s.heat_map());
    auto predictor  = MakeOpenGaussPredictor();

    return std::make_unique<TickEngine>(
        std::move(collector),
        std::move(predictor),
        &s.forecasts(),
        &s.slot_batch(),
        &s.health(),
        /*initial_batch_size=*/   1000,
        /*initial_commit_delay_ms=*/0,
        /*advisor_partition=*/     AdvisorPartition{},
        /*advisor_table=*/         AdvisorTable{},
        /*slot_partition=*/        &s.slot_partition(),
        /*slot_table=*/            &s.slot_table(),
        /*heat_map=*/              &s.heat_map(),
        /*pg_class_snap_fn=*/      []() {
            return ShmemStore::instance().pg_class_snap();
        });
}

}  // namespace timeflux::predictor

// src/timeflux_mot_engine.cpp
// MotEngine method bodies. This TU is the one place where all five
// forward-declared subcomponent headers are included, so the
// std::unique_ptr destructors and the constructors that call
// std::make_unique have complete types. ~MotEngine() = default lives
// here for the same reason.
#include "timeflux_mot_engine.hpp"

#include "timeflux_mot_table_registry.hpp"
#include "timeflux_mot_mirror_manager.hpp"
#include "timeflux_mot_router.hpp"
#include "timeflux_mot_schema_syncer.hpp"
#include "timeflux_mot_resource_guard.hpp"
#include "timeflux_mot_mirror_backend.hpp"
#include "timeflux_consumer.hpp"

#ifdef TFP_HAVE_POSTGRES
// Production build: include the predictor's shmem header and forward
// attach_shmem() to its init_or_attach(). The header is
// self-contained (no postgres.h required for the declaration).
#include "timeflux_shmem.hpp"   // from tfp_predictor
#endif

namespace timeflux::mot {

// ---- F014: heat-lookup trampoline (production only) -------------------
// The production heat source is the predictor's HeatMap shmem
// (ShmemStore::heat_map() in timeflux_shmem.hpp). The unit-test
// build (TFP_HAVE_POSTGRES undefined) skips this; the engine's
// guard stays in default-ctor mode (no heat source), and the
// integration test's R2/R3 are driven entirely by the count gate
// (the prune-to-fit path falls through to the "can't sort" return
// false, so the test should use max_mirrors values where the count
// gate alone keeps the test passing).
//
// Trampoline: a C function pointer + file-scope pointer to the
// predictor's HeatMap shmem. The pointer is set once in
// attach_shmem() (the predictor shmem is read-only attached).
#ifdef TFP_HAVE_POSTGRES
namespace {

// Cached pointer to the predictor's HeatMap. The shmem pointer is
// stable for the lifetime of the postmaster (allocated in
// tfp_predictor's _PG_init); setting it once at attach_shmem()
// time is sufficient.
const timeflux::predictor::HeatMap* g_predictor_heat_map = nullptr;

// Heat-lookup function: scans the HeatMap's entries[].table_oid
// for a match and returns entries[].heat. O(n) per call; n is
// bounded by the predictor's spec (max 256 entries; see
// timeflux_types.hpp's HeatMap::entries[256]).
double predictor_heat_lookup(oid_t o, void* /*cookie*/) {
    if (g_predictor_heat_map == nullptr) return 0.0;
    for (uint16_t i = 0; i < g_predictor_heat_map->n; ++i) {
        if (g_predictor_heat_map->entries[i].table_oid == o) {
            return g_predictor_heat_map->entries[i].heat;
        }
    }
    return 0.0;
}

}  // namespace
#endif

MotEngine::MotEngine()
    : reg_(std::make_unique<TableRegistry>()),
      mm_(std::make_unique<MirrorManager>(reg_.get(), nullptr /* backend */)),
      router_(std::make_unique<Router>()),
      syncer_(std::make_unique<SchemaSyncer>())
#ifdef TFP_HAVE_POSTGRES
    // F014: wire the engine's ResourceGuard to the registry, the
    // MirrorManager, and the predictor's HeatMap (via the
    // predictor_heat_lookup trampoline + its g_predictor_heat_map
    // cache). The guard is the FIRST consumer of the HeatMap in
    // the production code path; it reads the heat per-OID inside
    // prune_to_fit's sort. The unit-test build (TFP_HAVE_POSTGRES
    // undefined) leaves the guard default-constructed (no heat
    // source); the unit tests wire their own guard with a
    // std::map<oid_t, double> cookie, as documented in
    // test/unit/test_resource_guard.cpp.
      , guard_(std::make_unique<ResourceGuard>(
            reg_.get(), mm_.get(),
            &predictor_heat_lookup, nullptr /* cookie */))
#else
      , guard_(std::make_unique<ResourceGuard>())
#endif
{
    // F007: MirrorManager takes reg_ immediately; the backend is wired
    // later via sync_mirror_manager_backend() once _PG_init has called
    // set_backend(). The nullptr backend is tolerated by decide() (it
    // takes the "no backend" path and just records state changes in the
    // registry). The first SQL tick will late-bind the real backend.
}

MotEngine::~MotEngine() = default;

MotEngine& MotEngine::instance() {
    // Meyer's singleton. C++11+ guarantees thread-safe initialization.
    static MotEngine inst;
    return inst;
}

void MotEngine::attach_shmem() {
#ifdef TFP_HAVE_POSTGRES
    // Read-only attach to tfp_predictor's pre-allocated shmem region.
    // ShmemStore::init_or_attach() is idempotent: the first call after
    // postmaster startup binds the pointer; subsequent calls (from
    // ExecutorStart_hook in mot_exec_start) just re-bind the same
    // pointer to the same region.
    //
    // v0.2 contract: this extension NEVER calls request_shmem() and
    // NEVER writes to any shmem field. We are pure consumers; the
    // region is owned by tfp_predictor. See M0 spec "设计决定" v0.2.
    timeflux::predictor::ShmemStore::instance().init_or_attach();
    // F014: cache the HeatMap pointer so the ResourceGuard's
    // heat-lookup trampoline can read it without a per-call
    // indirection through ShmemStore::instance().heat_map().
    g_predictor_heat_map =
        &timeflux::predictor::ShmemStore::instance().heat_map();
#else
    // Unit-test build: TFP_HAVE_POSTGRES is not defined, so the
    // predictor shmem is not available. attach_shmem() becomes a
    // deliberate no-op. ensure_attached() still latches on the first
    // call so subsequent calls are free.
    (void)0;
#endif
}

void MotEngine::ensure_attached() {
    if (!attached_) {
        attach_shmem();
        attached_ = true;
    }
}

bool MotEngine::attached() const {
    return attached_;
}

int MotEngine::run_tick() {
    // F007: iterate over all registered sources and call
    // MirrorManager::decide() for each. F007 uses synthetic inputs
    // (heat=0.5, hot_ttl_minutes=60, migration_recommended=false) —
    // real heat comes from the predictor shmem in a later feature
    // (F014 / M5 resource-guard integration).
    if (reg_ == nullptr || mm_ == nullptr) {
        return 0;
    }
    sync_mirror_manager_backend();   // late-bind: backend is wired in _PG_init

    timeflux::predictor::TableAdvice table_advice =
        timeflux::predictor::read_table_advice();
    int fired = 0;
    for (oid_t source_oid : reg_->all_sources()) {
        uint32_t hot_ttl_minutes = 60;
        bool migration_recommended = false;
        if (table_advice.fresh) {
            const timeflux::predictor::TableDecision& td = table_advice.decision;
            for (uint16_t i = 0; i < td.n; ++i) {
                if (td.items[i].table_oid == source_oid) {
                    hot_ttl_minutes = td.items[i].hot_ttl_minutes;
                    migration_recommended = td.items[i].migration_recommended;
                    break;
                }
            }
        }
        mm_->decide(source_oid, /*heat=*/0.5, hot_ttl_minutes, migration_recommended);
        ++fired;
    }
    return fired;
}

void MotEngine::sync_mirror_manager_backend() {
    if (mm_ != nullptr) {
        // The MirrorManager's backend_ is a private field; we update
        // it via the public set_backend setter that was added in Task 2.
        mm_->set_backend(backend_owned_.get());
    }
}

void MotEngine::set_backend(std::unique_ptr<IMirrorBackend> b) {
    // Move-into. Replaces any previously-registered backend (M0/M1/F002
    // leave backend_owned_ = nullptr; F006 sets it once at _PG_init time).
    backend_owned_ = std::move(b);
}

IMirrorBackend* MotEngine::backend() {
    return backend_owned_.get();
}

TableRegistry* MotEngine::registry()       { return reg_.get();   }
MirrorManager* MotEngine::mirror_manager() { return mm_.get();    }
Router*        MotEngine::router()         { return router_.get(); }
SchemaSyncer*  MotEngine::syncer()         { return syncer_.get(); }
ResourceGuard* MotEngine::guard()          { return guard_.get();  }

}  // namespace timeflux::mot

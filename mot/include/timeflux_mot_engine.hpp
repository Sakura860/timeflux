// include/timeflux_mot_engine.hpp
// Singleton facade for the tfp_mot module.
//
//   MotEngine owns five subcomponents (TableRegistry / MirrorManager /
//   Router / SchemaSyncer / ResourceGuard) and exposes raw-pointer
//   accessors that future features (M2/M3/M4/M5) call from hook
//   bodies. The .cpp wires the actual constructors so that the
//   forward-declared subcomponent types only need to be complete in
//   the implementation TU (Pimpl-style; ~MotEngine() = default lives
//   in the .cpp, not the header).
//
//   attach_shmem() is a static stub in F002. F003 will replace the
//   body with a forward to ShmemStore::init_or_attach() (tfp_predictor's
//   pre-allocated region named kShmemRegionName). ensure_attached()
//   wraps attach_shmem() with a per-backend latch so DML paths can call
//   it cheaply once per backend.
//
//   run_tick() is the SQL-driven entry point (tfp_mot.tick() in
//   sql/tfp_mot--1.0.sql, F004). In F002 it just returns 0.
//
//   Pure C++17; no postgres.h.
#pragma once

#include "timeflux_mot_types.hpp"   // oid_t / ts_us

#include <memory>

namespace timeflux::mot {

// Forward declarations — the implementations live in their own headers,
// which the .cpp includes. Keeping these forward-declared lets callers
// include just timeflux_mot_engine.hpp without pulling in every
// subcomponent.
class TableRegistry;
class MirrorManager;
class Router;
class SchemaSyncer;
class ResourceGuard;
class IMirrorBackend;
class SpiConnection;  // F009 — per-backend SPI cache (defined in timeflux_mot_trigger_og.cpp)

class MotEngine {
public:
    // Singleton handle. Meyer's singleton; thread-safe at static init.
    static MotEngine& instance();

    // Idempotent shmem attach. F003 forwards to ShmemStore::init_or_attach;
    // F002 is a stub.
    static void attach_shmem();

    // Per-backend lazy attach. Safe to call from every executor hook.
    void ensure_attached();

    // F012: read-only query — true after the first ensure_attached()
    // has latched. Used by the schema_syncer refresh helper to skip
    // SPI when the engine isn't initialised (e.g. unit tests that
    // construct SchemaSyncer on the stack without loading the .so).
    bool attached() const;

    // SQL tick entry point. F002 returns 0; M1+ runs the decision loop.
    int run_tick();

    // Backend accessors. set_backend() takes ownership (move-into) so the
    // caller's unique_ptr releases; called once from _PG_init. backend()
    // returns the raw pointer for call sites that don't need ownership
    // (the .cpp call sites in F007 / F009 / F011 / F012 / F013 / F014).
    void                set_backend(std::unique_ptr<IMirrorBackend> b);
    IMirrorBackend*     backend();

    // F009 — per-backend SPI connection handle (lazy-connect;
    // thread_local singleton rooted in MotEngine::instance()). The
    // connection is opened on first use via SPI_connect_ext(
    // SPI_OPT_NONATOMIC) and reused for every subsequent
    // trigger_write_mirror call. Returns nullptr if SPI is
    // unavailable (e.g. dry-run startup). Defined in
    // src/timeflux_mot_trigger_og.cpp.
    SpiConnection*  trigger_spi();

    // Re-point the MirrorManager's IMirrorBackend* at the currently
    // registered backend. Called from the SQL surface path on first
    // access (F007) so the engine's MirrorManager picks up the
    // backend that _PG_init set via set_backend().
    void sync_mirror_manager_backend();

    // Subcomponent accessors. Each returns the unique_ptr's underlying
    // raw pointer via .get(). Ownership stays with the engine; the same
    // pointer is returned on every call. The destructor (in the .cpp)
    // reclaims everything.
    TableRegistry*  registry();
    MirrorManager*  mirror_manager();
    Router*         router();
    SchemaSyncer*   syncer();
    ResourceGuard*  guard();

    MotEngine(const MotEngine&)            = delete;
    MotEngine& operator=(const MotEngine&) = delete;

private:
    MotEngine();
    // Declared, defined `= default` in the .cpp so the forward-
    // declared subcomponent types are only required to be complete
    // where the destructor is instantiated (i.e. in the .cpp).
    ~MotEngine();

    std::unique_ptr<TableRegistry>  reg_;
    std::unique_ptr<MirrorManager>  mm_;
    std::unique_ptr<Router>         router_;
    std::unique_ptr<SchemaSyncer>   syncer_;
    std::unique_ptr<ResourceGuard>  guard_;

    // Owned backend. Set once in _PG_init (F006, gated on !guc_dry_run)
    // via set_backend(); replaced to nullptr on dry-run startup. SpiMirrorBackend
    // in production (F006); FakeMirrorBackend only ever appears in unit tests
    // (constructed by the test, never registered in the engine). See the
    // F005 follow-up memory for the ownership-transfer rationale.
    std::unique_ptr<IMirrorBackend> backend_owned_;
    ts_us           last_tick_us_ = 0;         // private; deliberately NOT in shmem
    bool            attached_     = false;
};

}  // namespace timeflux::mot

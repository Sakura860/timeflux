// include/timeflux_tick.hpp
// TickEngine: per-call coordinator for the 4-tier (1s/5s/60s/300s) predictor
// work. F003 ships the skeleton; F012 wires tick_1s/5s (this file); F013
// wires tick_60s/300s; F014 adds try/catch + 100ms watchdog + GUC snapshot +
// staleness check.
//
// Lifecycle (per the M1 spec):
//   1. postmaster._PG_init  ->  register_gucs() + ShmemStore::request_shmem()
//   2. postmaster.shmem_startup_hook  ->  TickEngine::attach_shmem()
//                                       (= ShmemStore::init_or_attach)
//   3. any backend SELECTs tfp.*  ->  SQL function calls attach_shmem()
//                                  (idempotent) and constructs a TickEngine
//                                  via MakeProductionTickEngine(), then
//                                  calls run_tick(). The factory lives in
//                                  src/timeflux_tick_og.cpp (separate file
//                                  so the unit test does not need to link
//                                  the openGauss-specific _og symbols).
//
// No BackgroundWorker. No SIGTERM/SIGINT/SIGHUP handlers. The user owns
// scheduling (e.g. pg_cron calling SELECT tfp.tick(...)); if the cron
// dies, F016's staleness detector flips freshness to STALE.
#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <vector>

#include "timeflux_advisor_batch.hpp"
#include "timeflux_advisor_partition.hpp"
#include "timeflux_advisor_table.hpp"
#include "timeflux_guc.hpp"
#include "timeflux_shmem.hpp"
#include "timeflux_types.hpp"

namespace timeflux::predictor {

// Forward-declare Collector and Predictor so this header does not need
// to include timeflux_collector.hpp / timeflux_predictor.hpp. The
// std::unique_ptr<T> members only need T to be a complete type at the
// out-of-line ctor / dtor definition site (in timeflux_tick.cpp), not
// here. Keeping these headers out lets test_tick's build rule stay
// lean (no transitive include of timeflux_collector_og.cpp's wiring).
class Collector;
class Predictor;

// Snap the most-recent ForecastFrame from a forecasts ring with the
// M1 v1/data/v2 torn-read check. Returns false on empty ring or torn
// read; the production tick body treats false as "use a zero
// ForecastFrame" (with which AdvisorBatch::compute_ratio returns 1.0
// → no action; safe before the 5s tier warms up).
//
// Inline in the header so test_tick (which only links
// timeflux_tick.cpp) can call it without adding new translation units
// to the test build. The body is a 2-line delegation to
// ForecastRingT::latest() (defined in timeflux_shmem.hpp), which is
// itself header-only.
inline bool snap_latest_forecast(const ForecastRingT& ring,
                                  ForecastFrame* out) {
    version_t v = 0;
    return ring.latest(out, &v);
}

// F014: staleness predicate. A DecisionSlot is stale when its
// valid_until_us is in the past relative to now_us. The
// default-initialized slot (valid_until_us == 0) is also stale
// (since now_us is always > 0 once the cluster is up).
//
// F014's check_staleness_and_update_health() reads each of the
// 3 shmem slots, calls this predicate, and if stale, sets
// d.fresh = DecisionFreshness::STALE and writes back. The
// `fresh` field is read by F015's tfp.slot_inspect /
// tfp.status to surface the staleness to SQL consumers.
[[nodiscard]] inline bool is_slot_stale(ts_us now_us,
                                        ts_us valid_until_us) {
    return valid_until_us < now_us;
}

// F014: GUC change detection. The spec pins two period-class
// GUCs (hw_season_length, hot_table_lru_capacity) — changes to
// either require a process restart to take effect because they
// affect HoltWinters season length and LRU backing-store size,
// respectively. Other GUCs (peak thresholds, compression levels,
// etc.) are hot-reloadable and are NOT included.
//
// Returns the names of any period-class GUCs that differ between
// `prev` and `curr`. The order is implementation-defined. Returns
// an empty vector if no period-class GUCs changed.
//
// F014's run_tick() calls this once per call (after the first
// seed) with the previous call's snapshot and the current one.
// If the result is non-empty, it logs a WARNING listing the
// changed GUCs and advising the operator to restart the process.
[[nodiscard]] inline std::vector<const char*>
detect_period_guc_changes(const GucSnapshot& prev,
                          const GucSnapshot& curr) {
    std::vector<const char*> changes;
    if (prev.hw_season_length != curr.hw_season_length) {
        changes.push_back("timeflux_predictor.hw.season_length");
    }
    if (prev.hot_table_lru_capacity != curr.hot_table_lru_capacity) {
        changes.push_back("timeflux_predictor.hot_table.lru_capacity");
    }
    return changes;
}

class TickEngine {
public:
    // Idempotent shmem attach. Call from each SQL function's C entry
    // (and from the postmaster's shmem_startup_hook) before constructing
    // a TickEngine. Safe to call multiple times — delegates to
    // ShmemStore::init_or_attach which is a no-op if already attached.
    //
    // Defined inline here so the F003 unit test can compile the
    // TickEngine without linking timeflux_shmem.cpp (which pulls in
    // openGauss headers via postgres.h). When the test never calls
    // attach_shmem(), the body is never emitted, and the linker
    // does not need to resolve ShmemStore::init_or_attach().
    static void attach_shmem() {
        ShmemStore::instance().init_or_attach();
    }

    // Constructor. Every parameter defaults so the existing F003 dispatch
    // tests (which write `TickEngine e;`) keep compiling and pass — when
    // every dependency is nullptr, each tier body short-circuits and the
    // dispatch path still returns the expected "fired" count.
    //
    // Production wiring lives in src/timeflux_tick_og.cpp's
    // MakeProductionTickEngine() factory, which constructs the Collector
    // and Predictor from MakeOpenGaussCollectorSource() / MakeOpenGauss
    // Predictor() (the F007/F008 _og.cpp factories) and threads the
    // shmem pointers from ShmemStore::instance().
    TickEngine(std::unique_ptr<Collector> collector       = nullptr,
               std::unique_ptr<Predictor> predictor       = nullptr,
               ForecastRingT* forecasts                   = nullptr,
               DecisionSlot<BatchDecision>* slot_batch    = nullptr,
               HealthFlags* health                        = nullptr,
               uint32_t initial_batch_size                = 1000,
               uint32_t initial_commit_delay_ms           = 0,
               AdvisorPartition advisor_partition         = AdvisorPartition{},
               AdvisorTable advisor_table                 = AdvisorTable{},
               DecisionSlot<PartitionDecision>* slot_partition = nullptr,
               DecisionSlot<TableDecision>* slot_table         = nullptr,
               HeatMap* heat_map                          = nullptr,
               std::function<Snapshot<std::vector<HeapTuple>>()> pg_class_snap_fn = {});

    // Out-of-line dtor so std::unique_ptr<Collector> / <Predictor> can
    // emit their destructors in timeflux_tick.cpp where the types are
    // complete. Without this, an inline default dtor at the use-site
    // (test_tick.cpp) would need the headers for both types — which
    // we deliberately keep out of timeflux_tick.hpp.
    ~TickEngine();

    // Dispatch one tick. `intervals` is a set of {1, 5, 60, 300} values;
    // duplicates are ignored. Returns the number of tiers that actually
    // fired (0 if `intervals` is empty or contains no recognized value).
    //
    // `now_us` is microseconds since some epoch; pass
    // GetCurrentTimestamp() from the SQL function call site. The tier
    // methods receive the same value so they can stamp
    // `last_tick_us[i]` (F012 stamps [0] / [1] / [2]; F013 will stamp
    // [3] / [4]).
    int run_tick(int64_t now_us, const std::vector<int>& intervals);

private:
    // Tier bodies. F012 wires tick_1s / tick_5s (Collector + AdvisorBatch
    // / Predictor); F013 will wire tick_60s / tick_300s; F014 will wrap
    // the call site in try/catch + a 100ms soft watchdog + GUC snapshot
    // refresh + slot staleness check.
    void tick_1s(int64_t now_us);
    void tick_5s(int64_t now_us);
    void tick_60s(int64_t now_us);
    void tick_300s(int64_t now_us);

    // Owned by the engine. Either may be nullptr in unit tests; tier
    // bodies short-circuit when so.
    std::unique_ptr<Collector> collector_;
    std::unique_ptr<Predictor> predictor_;

    // Borrowed (not owned). nullptr-safe in unit tests.
    ForecastRingT*                  forecasts_       = nullptr;
    DecisionSlot<BatchDecision>*    slot_batch_      = nullptr;
    DecisionSlot<PartitionDecision>* slot_partition_ = nullptr;
    DecisionSlot<TableDecision>*    slot_table_      = nullptr;
    HealthFlags*                    health_          = nullptr;
    HeatMap*                        heat_map_        = nullptr;

    // Injectable pg_class snapshot producer. The default (empty
    // std::function) is a no-op that returns an empty snapshot version
    // 0; the production factory wires this to
    // `[]{ return ShmemStore::instance().pg_class_snap(); }`. Unit
    // tests pass a lambda that returns a hand-built snapshot from
    // their own fake HeapTuple vector (so the unit test stays free
    // of postgres.h).
    std::function<Snapshot<std::vector<HeapTuple>>()> pg_class_snap_fn_;

    // F014: read the current GucSnapshot, compare against
    // prev_guc_snapshot_ (if seeded), and log WARNING for each
    // period-class GUC that changed. The first call seeds
    // prev_guc_snapshot_ (no comparison). Always updates
    // prev_guc_snapshot_ to the current snapshot at the end.
    void detect_and_log_guc_changes();

    // F014: read each of the 3 decision slots; for any whose
    // valid_until_us is in the past, set d.fresh = STALE and
    // write back; for any whose valid_until_us is in the
    // future, set d.fresh = FRESH and write back (recovery
    // from a previous STALE flag). Also writes
    // health_->expired[i] = is_stale for fast read by
    // tfp.status(). Called at the end of run_tick (after the
    // tier loop) so any successful tier write has been observed.
    void check_staleness_and_update_health(int64_t now_us);

    // F014: GUC change detection. The first run_tick call seeds
    // this with the current GucSnapshot (sets prev_guc_snapshot_seeded_
    // = true); subsequent calls compare the current snapshot against
    // the seeded one via detect_period_guc_changes() and log WARNING
    // for any period-class GUC delta. The state is per-TickEngine
    // instance, so production usage (which creates a new TickEngine
    // per SQL call) sees a fresh seed each call — change detection
    // only fires within a long-lived instance (e.g., the F014 unit
    // test below).
    //
    // Implementation note: a (bool, GucSnapshot) pair is used instead
    // of std::optional<GucSnapshot> so the production .so build (which
    // inherits -std=c++14 from openGauss's Makefile.global) compiles
    // without forcing a C++17 stdlib upgrade. Functionally equivalent
    // to std::optional.
    bool        prev_guc_snapshot_seeded_ = false;
    GucSnapshot prev_guc_snapshot_{};      // value-init: the seeded_ flag gates
                                           // the read, so this stays
                                           // indeterminate if read; explicit
                                           // {} defends against future refactors
                                           // that might read it unguarded.

    // Owned by value. AdvisorBatch is a tiny pure-logic struct with
    // a 2-arg ctor (initial_batch_size, initial_commit_delay_ms);
    // ours mirror the ctor parameters above.
    AdvisorBatch advisor_batch_;

    // Owned by value. AdvisorPartition / AdvisorTable are tiny pure-
    // logic structs; the production factory constructs them with a
    // real pg_class OID extractor and a real HotTableLRU*, but for
    // F013 the default-constructed versions (no-op OID sidecar +
    // empty LRU pointer) are correct — F015 will swap in the real
    // OID extractor / LRU pointer when slot_inspect starts reading
    // the actual OID fields. The default ctor mirrors the F012
    // pattern of "make the F003 dispatch tests still pass with the
    // bare `TickEngine e;` line".
    AdvisorPartition advisor_partition_;
    AdvisorTable     advisor_table_;
};

}  // namespace timeflux::predictor

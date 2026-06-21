// src/timeflux_tick.cpp
// TickEngine implementation. F003 ships dispatch + no-op tier bodies;
// F012 wires tick_1s + tick_5s; F013 fills tick_60s + tick_300s;
// F014 wraps the call site in try/catch + 100ms watchdog + GUC
// snapshot + staleness check.
//
// TickEngine::attach_shmem() is defined inline in timeflux_tick.hpp so
// the F003 unit test can link this file without also linking
// timeflux_shmem.cpp (which transitively requires openGauss's
// postgres.h). See the header for the rationale.
#include "timeflux_tick.hpp"

#include "timeflux_collector.hpp"
#include "timeflux_predictor.hpp"

#include <set>
#include <chrono>
#include <cstdio>

namespace timeflux::predictor {

namespace {
// 3×-period staleness window used by F014's staleness check. We stamp
// `BatchDecision::valid_until_us = now + 3 * kUsPerSec` so a consumer
// reading the slot more than 3 seconds after the last 1s tick sees the
// freshness logic flip to STALE. (F014 wires the read-side check; F012
// just stamps the field correctly.)
constexpr int64_t kUsPerSec = 1000LL * 1000LL;
}  // namespace

// ---- ctor / dtor ----------------------------------------------------------

TickEngine::TickEngine(std::unique_ptr<Collector> collector,
                        std::unique_ptr<Predictor> predictor,
                        ForecastRingT* forecasts,
                        DecisionSlot<BatchDecision>* slot_batch,
                        HealthFlags* health,
                        uint32_t initial_batch_size,
                        uint32_t initial_commit_delay_ms,
                        AdvisorPartition advisor_partition,
                        AdvisorTable advisor_table,
                        DecisionSlot<PartitionDecision>* slot_partition,
                        DecisionSlot<TableDecision>* slot_table,
                        HeatMap* heat_map,
                        std::function<Snapshot<std::vector<HeapTuple>>()> pg_class_snap_fn)
    : collector_(std::move(collector)),
      predictor_(std::move(predictor)),
      forecasts_(forecasts),
      slot_batch_(slot_batch),
      slot_partition_(slot_partition),
      slot_table_(slot_table),
      health_(health),
      heat_map_(heat_map),
      pg_class_snap_fn_(std::move(pg_class_snap_fn)),
      advisor_batch_(initial_batch_size, initial_commit_delay_ms),
      advisor_partition_(std::move(advisor_partition)),
      advisor_table_(std::move(advisor_table)) {}

TickEngine::~TickEngine() = default;

// F014: GUC period-class change detection. Called at the top
// of run_tick. The first call seeds prev_guc_snapshot_ (no
// comparison, no WARNING). Subsequent calls compare and log a
// WARNING for each changed period-class GUC. The warning
// message tells the operator to restart the process to pick up
// the new value (a session reconnect is sufficient because the
// TickEngine is per-call).
//
// Implementation note: we use std::fprintf(stderr, ...) rather
// than ereport(WARNING, ...) so this TU compiles in the F014
// unit-test build (which links this .cpp but does not pull in
// postgres.h — see the test/unit/Makefile T_SRC list). The
// production .so is built against postgres.h via the openGauss
// build system, but since we want a single .cpp source for both
// targets we use a portable stderr warning. A future F015 may
// promote this to ereport once the unit-test build is split
// (e.g., a separate timeflux_tick_og.cpp with the ereport
// version, mirroring the existing timeflux_*_og.cpp pattern).
void TickEngine::detect_and_log_guc_changes() {
    const GucSnapshot curr = read_guc_snapshot();
    if (prev_guc_snapshot_seeded_) {
        const std::vector<const char*> changes =
            detect_period_guc_changes(prev_guc_snapshot_, curr);
        for (const char* name : changes) {
            std::fprintf(stderr,
                         "WARNING: timeflux_predictor: period-class GUC "
                         "'%s' changed at runtime; reconnect the session "
                         "or restart the server to apply\n",
                         name);
        }
    }
    prev_guc_snapshot_         = curr;
    prev_guc_snapshot_seeded_  = true;
}

// F014: per-slot staleness check. Template helper that reads
// one DecisionSlot, computes is_stale from the snapshot, writes
// the slot back with the updated `fresh` field, and returns
// whether the slot is currently stale. The caller (the
// non-template wrapper below) records the result into
// health_->expired[i].
//
// The pointer parameter accepts nullptr: an unwired slot (unit
// tests that pass nullptr for slot_partition_ / slot_table_) is
// treated identically to a never-written slot — stale.
namespace {

template <typename T>
bool MarkSlotStaleIfExpired(DecisionSlot<T>* slot,
                            int64_t now_us) {
    if (slot == nullptr) {
        // Unwired slot. Treat as stale so health.expired[i] is
        // true; matches the never-written-slot semantics below.
        return true;
    }
    T d{};
    if (!slot->read(&d)) {
        // Never-written slot. Treat as stale (consumers should
        // fall back to GUC defaults). The slot's `fresh` field
        // stays at the default-initialized value (FRESH), but
        // we report true so the caller sets health.expired[i]
        // = true. The next successful tier write will set
        // fresh = FRESH explicitly.
        return true;
    }
    const bool is_stale = is_slot_stale(now_us, d.valid_until_us);
    const DecisionFreshness new_fresh = is_stale
        ? DecisionFreshness::STALE
        : DecisionFreshness::FRESH;
    if (d.fresh != new_fresh) {
        d.fresh = new_fresh;
        // The staleness check is the ONLY place that mutates a
        // slot's `fresh` field outside the tier body. The write
        // bumps the slot's version (M1 release-version-after-
        // data pattern); a torn read on the consumer side will
        // simply retry.
        slot->write(d);
    }
    return is_stale;
}

}  // namespace

void TickEngine::check_staleness_and_update_health(int64_t now_us) {
    if (!health_) return;  // unit tests with bare default ctor skip the write
    const bool stale_batch     = MarkSlotStaleIfExpired(slot_batch_,     now_us);
    const bool stale_partition = MarkSlotStaleIfExpired(slot_partition_, now_us);
    const bool stale_table     = MarkSlotStaleIfExpired(slot_table_,     now_us);
    health_->expired[0] = stale_batch;
    health_->expired[1] = stale_partition;
    health_->expired[2] = stale_table;
}

// ---- run_tick: dispatch (unchanged from F003) ----------------------------

int TickEngine::run_tick(int64_t now_us, const std::vector<int>& intervals) {
    // F014: GUC period-class change detection. Must run before
    // the tier loop so a WARNING fires even if every tier body
    // short-circuits (empty intervals, all-default deps). The
    // first call seeds prev_guc_snapshot_; subsequent calls
    // detect and log.
    detect_and_log_guc_changes();

    // Dedupe intervals — the SQL function may pass {1, 1, 1, 1} if a
    // cron job is naively configured. A tier should fire at most once
    // per run_tick call.
    //
    // std::set is used (not std::unordered_set) so the unit-test
    // binary does not pull in libstdc++ symbols newer than what the
    // openGauss mppdb_temp_install bundle ships; std::set has
    // identical dedup semantics for this tiny {1,5,60,300} set.
    std::set<int> seen;
    int fired = 0;
    for (int v : intervals) {
        if (!seen.insert(v).second) continue;  // already seen
        // F014: try/catch + 100ms soft watchdog. The tier body
        // is wrapped so a thrown exception (e.g., from
        // advisor_batch_.decide() in a future OOM condition, or
        // from a std::bad_function_call in pg_class_snap_fn_() if
        // the production factory's lambda is ever null) is caught
        // + logged + the slot keeps the last successful frame.
        // The 100ms watchdog is a soft measurement: the body
        // runs to completion, and a WARNING is logged after the
        // fact if it took > 100ms. A hard watchdog (signal-based)
        // is out of scope.
        //
        // Implementation note: the spec called for
        // ereport(WARNING, ...), but timeflux_tick.cpp is in the
        // test build's T_SRC list without postgres.h, so ereport
        // is unavailable. The Task 3 pattern uses
        // std::fprintf(stderr, "WARNING: ...\n", ...). A future
        // _og.cpp split could reintroduce ereport.
        const auto tier_start = std::chrono::steady_clock::now();
        try {
            switch (v) {
                case 1:
                    tick_1s(now_us);
                    ++fired;
                    break;
                case 5:
                    tick_5s(now_us);
                    ++fired;
                    break;
                case 60:
                    tick_60s(now_us);
                    ++fired;
                    break;
                case 300:
                    tick_300s(now_us);
                    ++fired;
                    break;
                default:
                    // Unknown interval value — silently ignore. F015 will
                    // emit a WARNING once that path lands; for F012 the
                    // SQL function is the only caller and it filters inputs.
                    break;
            }
        } catch (const std::exception& e) {
            std::fprintf(stderr,
                "WARNING: timeflux_predictor: %ds tier caught "
                "exception: %s (keeping last frame)\n",
                v, e.what());
        } catch (...) {
            std::fprintf(stderr,
                "WARNING: timeflux_predictor: %ds tier caught "
                "unknown exception (keeping last frame)\n",
                v);
        }
        const auto tier_end = std::chrono::steady_clock::now();
        const int64_t elapsed_us =
            std::chrono::duration_cast<std::chrono::microseconds>(
                tier_end - tier_start).count();
        if (elapsed_us > 100000) {
            std::fprintf(stderr,
                "WARNING: timeflux_predictor: %ds tier took "
                "%lld us (>100ms watchdog)\n",
                v, (long long)elapsed_us);
        }
    }

    // F014: per-slot staleness check. Runs after the tier loop so
    // any successful tier write has been observed. Reads each
    // slot, updates its `fresh` field, and writes
    // health_->expired[i] for tfp.status()'s fast read.
    check_staleness_and_update_health(now_us);

    return fired;
}

// ---- tier bodies: tick_1s / tick_5s wired in F012; tick_60s /
//      tick_300s wired in F013. The 4 bodies follow the same 5-6
//      step pattern: read inputs (forecast / pg_class_snap / heat
//      map), call advisor.decide, stamp valid_until_us, write slot,
//      stamp health. F014 will wrap the call site in try/catch +
//      100ms watchdog + GUC snapshot refresh.

void TickEngine::tick_1s(int64_t now_us) {
    // (1) Sample pgstat + /proc + per-table rows, update the heat map,
    //     push a MetricFrame to the metrics ring. Guarded for unit
    //     tests that pass collector_=nullptr.
    if (collector_) collector_->tick();

    // (2) Read the latest forecast. Guarded for unit tests with
    //     forecasts_=nullptr. If the ring is empty OR the read is torn,
    //     `forecast` stays zero-initialized; AdvisorBatch::compute_ratio
    //     then returns 1.0 (pred[0] < 1e-9) → NEUTRAL action → the
    //     advisor leaves batch_size / commit_delay_ms unchanged. Safe
    //     before the 5s tier has warmed the forecasts ring.
    ForecastFrame forecast{};
    if (forecasts_) {
        (void)snap_latest_forecast(*forecasts_, &forecast);
    }

    // (3) Translate the forecast into a BatchDecision via the F009
    //     advisor's hysteresis machine.
    BatchDecision d = advisor_batch_.decide(forecast);

    // (4) Stamp valid_until_us for F014's 3×-period staleness check.
    //     A slot written at now_us is considered FRESH until
    //     now_us + 3 * 1s. F014's read-side staleness logic compares
    //     valid_until_us against the current time and flips fresh to
    //     STALE if the window has elapsed.
    d.valid_until_us = now_us + 3 * kUsPerSec;

    // (5) Publish. The DecisionSlot uses M1's release-version-after-data
    //     pattern; consumers (F015's tfp.slot_inspect) do the v1/data/v2
    //     double-read.
    if (slot_batch_) slot_batch_->write(d);

    // (6) Stamp HealthFlags for the staleness detector and tfp.status().
    //     [0] is the collector_1s tick; [1] is the batch_1s tick. The
    //     1s tier fires both subsystems, so both timestamps advance
    //     together.
    if (health_) {
        health_->last_tick_us[0] = now_us;  // collector_1s
        health_->last_tick_us[1] = now_us;  // batch_1s
    }
}
void TickEngine::tick_5s(int64_t now_us) {
    // (1) Retrain the global write + query Holt-Winters models and
    //     the 16 per-hot-table models, label peak, push a
    //     ForecastFrame to the forecasts ring. The ring write is
    //     internal to Predictor::tick() (it calls forecasts_->push()
    //     which uses the M1 ring's version+data pattern); the tier
    //     body does not need an explicit slot.write() — that's the
    //     1s-tier idiom (where AdvisorBatch returns a value).
    if (predictor_) predictor_->tick();

    // (2) Stamp HealthFlags[2] = predictor_5s. [0] / [1] / [3] / [4]
    //     are untouched by this tier.
    if (health_) {
        health_->last_tick_us[2] = now_us;
    }
}
void TickEngine::tick_60s(int64_t now_us) {
    // (1) Read the latest forecast. Guarded for unit tests with
    //     forecasts_=nullptr. If the ring is empty OR the read is
    //     torn, `forecast` stays zero-initialized; AdvisorPartition
    //     computes peak=0 → COLD category → ZSTD level 3 +
    //     to_columnar=true. Safe before the 5s tier has warmed the
    //     forecasts ring.
    ForecastFrame forecast{};
    if (forecasts_) {
        (void)snap_latest_forecast(*forecasts_, &forecast);
    }

    // (2) Take a pg_class snapshot. The default-constructed
    //     pg_class_snap_fn_ is an empty std::function; calling it
    //     throws std::bad_function_call, which the F014 try/catch
    //     will handle. Guarded for unit tests with the bare
    //     default-constructed TickEngine (test_tick_60s_stamps_
    //     health_last_tick_us_3) that fires the 60s tier without
    //     wiring a real pg_class snapshot lambda.
    //
    //     F013 deliberately skips the Snapshot::is_consistent()
    //     check and the 100ms pg_class-scan watchdog — both are
    //     F014's responsibility (the watchdog is a try-with-
    //     deadline around the pg_class_snap_fn_() call; the
    //     consistency check is read-side in the consumer path).
    if (pg_class_snap_fn_) {
        const Snapshot<std::vector<HeapTuple>> pg_snap = pg_class_snap_fn_();

        // (3) Translate forecast + pg_class snapshot into a
        //     PartitionDecision via the F010 advisor. The advisor
        //     computes a single cold/warm/hot category for the whole
        //     partition set and emits one OnePartition per HeapTuple
        //     in the snapshot.
        PartitionDecision d = advisor_partition_.decide(forecast, pg_snap);

        // (4) Stamp valid_until_us for F014's 3×-period staleness
        //     check. A slot written at now_us is considered FRESH
        //     until now_us + 3 * 60s (180s). F014's read-side
        //     staleness logic compares valid_until_us against the
        //     current time and flips fresh to STALE if the window
        //     has elapsed.
        d.valid_until_us = now_us + 3 * 60 * kUsPerSec;

        // (5) Publish. DecisionSlot uses M1's release-version-after-
        //     data pattern; consumers (F015's tfp.slot_inspect) do
        //     the v1/data/v2 double-read.
        if (slot_partition_) slot_partition_->write(d);
    }

    // (6) Stamp HealthFlags[3] = partition_60s. [0] / [1] / [2]
    //     are owned by the 1s/5s tiers; [4] is the 300s tier.
    //     Stamped unconditionally (even when the body short-
    //     circuits because pg_class_snap_fn_ is empty) so the
    //     first test that exercises the bare default ctor still
    //     sees [3] advance.
    if (health_) {
        health_->last_tick_us[3] = now_us;
    }
}
void TickEngine::tick_300s(int64_t now_us) {
    // (1) Read the latest forecast. Guarded for unit tests with
    //     forecasts_=nullptr. If the ring is empty OR the read is
    //     torn, `forecast` stays zero-initialized; peak_label=0
    //     (IDLE) — the migration_recommended counter never
    //     advances. Safe before the 5s tier has warmed the
    //     forecasts ring.
    ForecastFrame forecast{};
    if (forecasts_) {
        (void)snap_latest_forecast(*forecasts_, &forecast);
    }

    // (2) Take a pg_class snapshot. Default-initialized first so
    //     the body never holds an uninitialized Snapshot. Same
    //     guarded call as tick_60s — the std::function may be
    //     empty in tests that don't fire the 300s tier; an empty
    //     function call throws std::bad_function_call, which the
    //     F014 try/catch will handle. Guarded here so the body
    //     never crashes.
    Snapshot<std::vector<HeapTuple>> pg_snap{{}, 0};
    if (pg_class_snap_fn_) {
        pg_snap = pg_class_snap_fn_();
    }

    // (3) Read the heat map. Guarded for unit tests with
    //     heat_map_=nullptr; in that case the advisor receives a
    //     zero-initialized heat map (n=0) and emits an empty
    //     TableDecision (n=0). Production always passes a real
    //     heat map.
    HeatMap local_heat{};
    const HeatMap& h = heat_map_ ? *heat_map_ : local_heat;

    // (4) Translate forecast + heat map + pg_class snapshot into
    //     a TableDecision via the F011 advisor. The advisor
    //     iterates the heat map (up to 64 entries) and emits one
    //     OneTable per entry. The DROP removal side effect is
    //     wired by the production factory (which passes a real
    //     HotTableLRU* to AdvisorTable); the unit test passes
    //     nullptr and the DROP path is skipped.
    TableDecision d = advisor_table_.decide(forecast, h, pg_snap);

    // (5) Stamp valid_until_us for F014's 3×-period staleness
    //     check. A slot written at now_us is considered FRESH
    //     until now_us + 3 * 300s (900s).
    d.valid_until_us = now_us + 3 * 300 * kUsPerSec;

    // (6) Publish. DecisionSlot uses M1's release-version-after-
    //     data pattern; consumers (F015's tfp.slot_inspect) do
    //     the v1/data/v2 double-read.
    if (slot_table_) slot_table_->write(d);

    // (7) Stamp HealthFlags[4] = table_300s. [0] / [1] / [2]
    //     are owned by the 1s/5s tiers; [3] is the 60s tier.
    if (health_) {
        health_->last_tick_us[4] = now_us;
    }
}

}  // namespace timeflux::predictor

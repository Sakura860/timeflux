// include/timeflux_collector.hpp
// 1s sampler for the predictor. Reads from pgstat, /proc, and
// pg_stat_user_tables (via ICollectorSource), assembles a MetricFrame,
// pushes it to the shmem MetricRing, and updates the cumulative
// HeatMap. Pure C++17 in this header — no postgres.h. The
// openGauss-specific data source is in src/timeflux_collector_og.cpp
// (still no postgres.h today; it just reads /proc files).
//
// Tick contract:
//   tick()  -- called by the worker main loop once per 1s. Steps:
//              1. Initialize f = prev_ (or zeros on first tick).
//              2. f.ts = source_->now_us(); f.flags = 0.
//              3. sample_pgstat(f)         -- fill query_counts[0..2]
//                 OR set PGSTAT_STALE and leave query_counts at prev_.
//              4. sample_procfs(f)         -- fill cpu_pct / io_pct /
//                 mem_pressure OR set PROCFS_STALE and leave those
//                 three at prev_.
//              5. sample_hot_hit_ratio(f)  -- fill hot_hit_ratio.
//              6. sample_per_table_rows(f) -- fill rows_per_table[256]
//                 OR zero it and set PGSTAT_STALE.
//              7. update_heat_map(f)        -- add f.rows_per_table[*]
//                 into heat_map entries; bump heat_map.version.
//              8. metrics_->push(f) if metrics_ != nullptr.
//              9. prev_ = f; prev_valid_ = true; last_flags_ = f.flags.
//
// inject_sample contract:
//   inject_sample(oid, rate)  -- M6 / F015 SQL function entry. Adds
//                                (oid, rate) directly to the heat_map
//                                (find existing entry, increment
//                                heat; or insert new entry). Bypasses
//                                the per-tick sampling. If heat_map
//                                is full (256 entries), the inject
//                                is dropped with a WARNING.
//
// Test seams:
//   - source_ is a std::unique_ptr<ICollectorSource>; the unit test
//     passes a FakeCollectorSource.
//   - metrics_ and heat_map_ are raw pointers; nullptr means "don't
//     push / don't update". The unit test stack-allocates a ring and
//     a heat map and passes their addresses.
#pragma once

#include <cstdint>
#include <memory>

#include "timeflux_types.hpp"
#include "timeflux_shmem.hpp"

namespace timeflux::predictor {

// ---- MetricFrameFlag bitmask ----------------------------------------------
// Written into MetricFrame::flags by Collector::sample_*(f). OR-ed
// together when multiple sources fail in the same tick. Consumers
// (F008 Predictor, F012 wiring) check these to decide whether to
// trust the frame.

enum class MetricFrameFlag : uint64_t {
    NONE         = 0,
    PGSTAT_STALE = 1ull << 0,  // sample_pgstat failed; query_counts kept at prev_
    PROCFS_STALE = 1ull << 1,  // sample_procfs failed; cpu/io/mem kept at prev_
};

inline MetricFrameFlag operator|(MetricFrameFlag a, MetricFrameFlag b) {
    return static_cast<MetricFrameFlag>(
        static_cast<uint64_t>(a) | static_cast<uint64_t>(b));
}

inline MetricFrameFlag& operator|=(MetricFrameFlag& a, MetricFrameFlag b) {
    a = a | b;
    return a;
}

inline uint64_t flag_bits(MetricFrameFlag f) {
    return static_cast<uint64_t>(f);
}

// ---- ICollectorSource strategy interface ---------------------------------

class ICollectorSource {
public:
    virtual ~ICollectorSource() = default;

    // Fill f.query_counts[0..2] (read/write/scan) from pgstat.
    // Return true on success; false → caller sets PGSTAT_STALE and
    // leaves f.query_counts at the value initialized from prev_.
    virtual bool sample_pgstat(MetricFrame& f) = 0;

    // Fill f.cpu_pct / f.io_pct / f.mem_pressure from /proc.
    // Return true on success; false → caller sets PROCFS_STALE and
    // preserves prev_'s cpu/io/mem.
    virtual bool sample_procfs(MetricFrame& f) = 0;

    // Fill f.rows_per_table[0..255] from pg_stat_user_tables.
    // Return true on success; false → caller zeros f.rows_per_table
    // and sets PGSTAT_STALE.
    virtual bool sample_per_table_rows(MetricFrame& f) = 0;

    // Sliding-window hot_hit_ratio maintained by the source. The
    // Collector stores it into f.hot_hit_ratio verbatim.
    virtual double hot_hit_ratio() const = 0;

    // Wall clock (microseconds) used for f.ts.
    virtual int64_t now_us() const = 0;
};

// ---- Collector -----------------------------------------------------------

class Collector {
public:
    // All dependencies injected. Default ctor: NoopCollectorSource,
    // metrics_=nullptr, heat_map_=nullptr — useful for unit tests
    // that just exercise inject_sample.
    Collector(std::unique_ptr<ICollectorSource> source = nullptr,
              MetricRingT* metrics = nullptr,
              HeatMap* heat_map = nullptr);

    // 1s tick: see file-header comment for the 9-step contract.
    void tick();

    // M6 / F015 SQL function entry. See file-header comment.
    void inject_sample(oid_t table_oid, double rows_per_sec);

    // Spec extension: read the most recent MetricFrame::flags value
    // (so the unit test can assert stale-flag behavior without
    // pulling a frame back out of the ring). Returns 0 before the
    // first tick().
    uint64_t last_flags() const;

private:
    // M3 spec public interface (private members). Each delegates to
    // source_ on the way in, sets the appropriate *STALE bit on
    // failure, and preserves the prev_ fields per the M3 contract.
    void sample_pgstat(MetricFrame& f);
    void sample_procfs(MetricFrame& f);
    void sample_hot_hit_ratio(MetricFrame& f);
    void sample_per_table_rows(MetricFrame& f);
    void update_heat_map(const MetricFrame& f);

    std::unique_ptr<ICollectorSource> source_;
    MetricRingT* metrics_ = nullptr;
    HeatMap*     heat_map_ = nullptr;
    MetricFrame  prev_{};
    bool         prev_valid_ = false;
    uint64_t     last_flags_ = 0;
};

}  // namespace timeflux::predictor

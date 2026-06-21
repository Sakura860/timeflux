// src/timeflux_collector.cpp
// Collector implementation. Pure C++17 — no postgres.h. The
// openGauss-specific data source is in timeflux_collector_og.cpp
// (linked into the .so, not into the unit test).
#include "timeflux_collector.hpp"

#include <cstdio>

namespace timeflux::predictor {

namespace {

// Default source for the default-ctor Collector: every sample_* returns
// true and writes zeros. Used by unit tests that just exercise
// inject_sample or the ring-push path without caring about real data.
class NoopCollectorSource : public ICollectorSource {
public:
    bool sample_pgstat(MetricFrame& f) override {
        f.query_counts[0] = 0.0;
        f.query_counts[1] = 0.0;
        f.query_counts[2] = 0.0;
        return true;
    }
    bool sample_procfs(MetricFrame& f) override {
        f.cpu_pct = 0.0;
        f.io_pct = 0.0;
        f.mem_pressure = 0.0;
        return true;
    }
    bool sample_per_table_rows(MetricFrame& f) override {
        for (int i = 0; i < 256; ++i) f.rows_per_table[i] = 0.0;
        return true;
    }
    double hot_hit_ratio() const override { return 0.0; }
    int64_t now_us() const override { return 0; }
};

}  // namespace

Collector::Collector(std::unique_ptr<ICollectorSource> source,
                     MetricRingT* metrics,
                     HeatMap* heat_map)
    : source_(source ? std::move(source)
                     : std::unique_ptr<ICollectorSource>(new NoopCollectorSource)),
      metrics_(metrics),
      heat_map_(heat_map) {
    // prev_ stays default-constructed (zeros). prev_valid_ stays false
    // until the first tick().
}

void Collector::sample_pgstat(MetricFrame& f) {
    MetricFrame tmp{};
    if (source_->sample_pgstat(tmp)) {
        f.query_counts[0] = tmp.query_counts[0];
        f.query_counts[1] = tmp.query_counts[1];
        f.query_counts[2] = tmp.query_counts[2];
    } else {
        // Spec: "对应指标跳过 + flags 置 PGSTAT_STALE". f was initialized
        // from prev_ at the start of tick(), so query_counts already
        // hold prev_'s values (or 0 on the first tick). Just set the
        // flag.
        f.flags |= flag_bits(MetricFrameFlag::PGSTAT_STALE);
    }
}

void Collector::sample_procfs(MetricFrame& f) {
    MetricFrame tmp{};
    if (source_->sample_procfs(tmp)) {
        f.cpu_pct      = tmp.cpu_pct;
        f.io_pct       = tmp.io_pct;
        f.mem_pressure = tmp.mem_pressure;
    } else {
        // Spec: "f.flags 置 PROCFS_STALE，CPU/IO 字段保留上一帧值".
        // f.cpu_pct / io_pct / mem_pressure already hold prev_'s
        // values (or 0 on the first tick). Just set the flag.
        f.flags |= flag_bits(MetricFrameFlag::PROCFS_STALE);
    }
}

void Collector::sample_hot_hit_ratio(MetricFrame& f) {
    f.hot_hit_ratio = source_->hot_hit_ratio();
}

void Collector::sample_per_table_rows(MetricFrame& f) {
    MetricFrame tmp{};
    if (source_->sample_per_table_rows(tmp)) {
        for (int i = 0; i < 256; ++i) f.rows_per_table[i] = tmp.rows_per_table[i];
    } else {
        // Spec doesn't explicitly call out a per_table_rows failure
        // path; we treat it as the same family as pgstat. Zero the
        // array (overriding the prev_-based default) and set
        // PGSTAT_STALE so consumers know the data is missing.
        for (int i = 0; i < 256; ++i) f.rows_per_table[i] = 0.0;
        f.flags |= flag_bits(MetricFrameFlag::PGSTAT_STALE);
    }
}

void Collector::update_heat_map(const MetricFrame& f) {
    if (!heat_map_) return;
    HeatMap& hm = *heat_map_;
    // Track whether at least one entry was actually modified. The
    // version is only bumped on a real change — a tick with all
    // zero rows leaves hm.version unchanged. F008's Predictor uses
    // this to detect "no work" ticks.
    bool changed = false;
    for (int i = 0; i < 256; ++i) {
        const double v = f.rows_per_table[i];
        if (v <= 0.0) continue;  // skip zero / negative rows
        // Find or insert entry for this rows_per_table slot. The
        // slot index doubles as the table_oid value (the production
        // source maps pg_class.oid to the array index; this is a
        // simplification for F007 and F008 can refine if needed).
        int slot = -1;
        for (int j = 0; j < hm.n; ++j) {
            if (hm.entries[j].table_oid == static_cast<oid_t>(i)) {
                slot = j;
                break;
            }
        }
        if (slot == -1) {
            if (hm.n >= 256) continue;  // HeatMap full — drop silently
            slot = hm.n++;
            hm.entries[slot].table_oid = static_cast<oid_t>(i);
            hm.entries[slot].heat      = 0.0;
        }
        hm.entries[slot].heat += v;
        changed = true;
    }
    if (changed) hm.version++;
}

void Collector::tick() {
    // 9-step flow (see header file comment).
    MetricFrame f = prev_valid_ ? prev_ : MetricFrame{};
    f.ts    = source_->now_us();
    f.flags = 0;  // clear stale flags from the previous tick

    // (3-6) delegate to the 4 sample_* methods. Each one handles its
    // own success/fail branch and the appropriate *STALE flag.
    sample_pgstat(f);
    sample_procfs(f);
    sample_hot_hit_ratio(f);
    sample_per_table_rows(f);

    // (7) update_heat_map
    update_heat_map(f);

    // (8) push to ring (if configured)
    last_flags_ = f.flags;
    if (metrics_) {
        metrics_->push(f);
    }

    // (9) save for next tick's "preserve prev" semantic
    prev_ = f;
    prev_valid_ = true;
}

void Collector::inject_sample(oid_t table_oid, double rows_per_sec) {
    if (!heat_map_) return;
    if (rows_per_sec <= 0.0) return;  // defensive: ignore non-positive rates
    HeatMap& hm = *heat_map_;
    int slot = -1;
    for (int i = 0; i < hm.n; ++i) {
        if (hm.entries[i].table_oid == table_oid) {
            slot = i;
            break;
        }
    }
    if (slot == -1) {
        if (hm.n >= 256) {
            // HeatMap full — drop the inject. Production code would
            // also log a WARNING; the unit test verifies the no-op
            // behavior (heat_map unchanged, version unchanged).
            std::fprintf(stderr,
                         "[WARN] Collector: inject_sample(oid=%u, rate=%g) "
                         "dropped (HeatMap full at 256 entries).\n",
                         table_oid, rows_per_sec);
            return;
        }
        slot = hm.n++;
        hm.entries[slot].table_oid = table_oid;
        hm.entries[slot].heat      = 0.0;
    }
    hm.entries[slot].heat += rows_per_sec;
    hm.version++;
}

uint64_t Collector::last_flags() const {
    return last_flags_;
}

}  // namespace timeflux::predictor

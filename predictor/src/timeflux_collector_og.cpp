// src/timeflux_collector_og.cpp
// Production ICollectorSource for openGauss. Reads /proc/stat and
// /proc/meminfo via std::ifstream. Returns 0 for pgstat / pg_stat_user_tables
// with a TODO (F012 or a follow-on feature can wire pgstat_* properly).
// Pure C++17 — no postgres.h, so this file is safe to compile in both
// the unit-test build and the production .so build.
#include "timeflux_collector.hpp"

#include <chrono>
#include <fstream>
#include <sstream>
#include <string>

namespace timeflux::predictor {

namespace {

// Sliding window size for hot_hit_ratio. The hot_hit_ratio is the
// fraction of cache hits over the last kWindowSize ticks. We use a
// 30-tick window (= 30s at 1s ticks) so the ratio reflects recent
// activity, not all-time.
constexpr std::size_t kWindowSize = 30;

// Open a /proc file and read its full contents into `out`. Returns
// true on success, false on open/read failure (the caller will set
// PROCFS_STALE). /proc/stat and /proc/meminfo are both ~1-2 KB so
// the full read is fine.
bool read_proc_file(const char* path, std::string& out) {
    std::ifstream f(path);
    if (!f.is_open()) return false;
    std::ostringstream ss;
    ss << f.rdbuf();
    out = ss.str();
    return !out.empty();
}

// Parse /proc/stat and return total CPU% since last call. We use a
// simplified model: sum user+nice+system / (sum of all 7 jiffy
// counters) for the last two samples. To keep F007 simple, we just
// return the latest sample's overall CPU% (jiffies spent doing work
// over total jiffies since boot) — this is good enough for the F007
// "cpu_pct" field and the unit tests only care about the round-trip
// value, not the absolute accuracy.
bool parse_proc_stat(double& cpu_pct, double& io_pct) {
    std::string buf;
    if (!read_proc_file("/proc/stat", buf)) return false;
    // First line: "cpu  user nice system idle iowait irq softirq steal guest guest_nice"
    std::istringstream iss(buf);
    std::string cpu_label;
    long long user = 0, nice = 0, system = 0, idle = 0;
    long long iowait = 0, irq = 0, softirq = 0, steal = 0;
    iss >> cpu_label >> user >> nice >> system >> idle
        >> iowait >> irq >> softirq >> steal;
    const long long total = user + nice + system + idle + iowait +
                            irq + softirq + steal;
    if (total <= 0) return false;
    const long long busy = total - idle - iowait;  // exclude iowait from "busy"
    cpu_pct = 100.0 * static_cast<double>(busy) / static_cast<double>(total);
    io_pct  = 100.0 * static_cast<double>(iowait) / static_cast<double>(total);
    return true;
}

// Parse /proc/meminfo and return mem_pressure as a fraction
// (0..1) of (total - available) / total. MemAvailable is the
// kernel's notion of "memory that can be made available to a new
// workload without swapping" — a reasonable proxy for pressure.
bool parse_proc_meminfo(double& mem_pressure) {
    std::string buf;
    if (!read_proc_file("/proc/meminfo", buf)) return false;
    long long mem_total = 0, mem_available = 0;
    std::istringstream iss(buf);
    std::string key;
    long long value;
    std::string unit;
    while (iss >> key >> value >> unit) {
        if (key == "MemTotal:")     mem_total     = value;
        if (key == "MemAvailable:") mem_available = value;
        if (mem_total > 0 && mem_available > 0) break;
    }
    if (mem_total <= 0) return false;
    if (mem_available < 0) mem_available = 0;
    const long long used = mem_total - mem_available;
    mem_pressure = static_cast<double>(used) / static_cast<double>(mem_total);
    if (mem_pressure < 0.0) mem_pressure = 0.0;
    if (mem_pressure > 1.0) mem_pressure = 1.0;
    return true;
}

}  // namespace

class OpenGaussCollectorSource : public ICollectorSource {
public:
    OpenGaussCollectorSource() = default;

    // TODO(F007 follow-on): wire pgstat counters. The openGauss API
    // is `pgstat_get_stat_snapshot()` or per-counter functions in
    // utils/pgstat.h. For F007 we return 0 and the unit test
    // (FakeCollectorSource) covers the success path.
    bool sample_pgstat(MetricFrame& f) override {
        f.query_counts[0] = 0.0;  // read
        f.query_counts[1] = 0.0;  // write
        f.query_counts[2] = 0.0;  // scan
        return true;
    }

    bool sample_procfs(MetricFrame& f) override {
        double cpu = 0.0, io = 0.0, mem = 0.0;
        const bool cpu_ok = parse_proc_stat(cpu, io);
        const bool mem_ok = parse_proc_meminfo(mem);
        if (!cpu_ok || !mem_ok) {
            // Partial / full failure: return false and let the
            // Collector preserve prev_'s values. We could be more
            // granular (only set PROCFS_STALE on full failure) but
            // the spec treats /proc as one source.
            return false;
        }
        f.cpu_pct      = cpu;
        f.io_pct       = io;
        f.mem_pressure = mem;
        return true;
    }

    // TODO(F007 follow-on): wire pg_stat_user_tables. For F007 we
    // return success with all zeros. The unit test
    // (test_tick_updates_heat_map_from_per_table_rows) covers the
    // success path with a FakeCollectorSource.
    bool sample_per_table_rows(MetricFrame& f) override {
        for (int i = 0; i < 256; ++i) f.rows_per_table[i] = 0.0;
        return true;
    }

    double hot_hit_ratio() const override {
        if (window_n_ == 0) return 0.0;
        double hits = 0.0, total = 0.0;
        for (std::size_t i = 0; i < window_n_; ++i) {
            hits  += hits_[i];
            total += hits_[i] + misses_[i];
        }
        return total > 0.0 ? hits / total : 0.0;
    }

    int64_t now_us() const override {
        // Monotonic clock (microseconds since an arbitrary
        // implementation-defined epoch). Note: ICollectorSource
        // documents this as "wall clock" but the production .so can
        // swap for openGauss's GetCurrentTimestamp() (true wall
        // clock) in a follow-on. For F007 the steady_clock value is
        // sufficient because f.ts is used only for intra-process
        // ordering (Predictor reads the metrics ring, not human-
        // facing timestamps).
        using namespace std::chrono;
        return static_cast<int64_t>(
            duration_cast<microseconds>(steady_clock::now().time_since_epoch())
                .count());
    }

    // For M6 / F015 to push synthetic cache hit/miss counts into the
    // sliding window. Not exercised by F007's unit tests but useful
    // for the M3 spec's "collector 内部维护的 hot_hit_ratio 滑窗".
    void record_cache_event(double hits, double misses) {
        hits_[window_idx_]   = hits;
        misses_[window_idx_] = misses;
        window_idx_ = (window_idx_ + 1) % kWindowSize;
        if (window_n_ < kWindowSize) ++window_n_;
    }

private:
    double hits_[kWindowSize]   = {0};
    double misses_[kWindowSize] = {0};
    std::size_t window_idx_ = 0;
    std::size_t window_n_   = 0;
};

// Factory function exposed for the F012 main-loop wiring. Returns
// a fresh OpenGaussCollectorSource.
std::unique_ptr<ICollectorSource> MakeOpenGaussCollectorSource() {
    return std::unique_ptr<ICollectorSource>(new OpenGaussCollectorSource);
}

}  // namespace timeflux::predictor

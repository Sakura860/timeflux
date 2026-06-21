// include/timeflux_guc.hpp
// GUC contract for timeflux_predictor.
//
//   GucSnapshot / read_guc_snapshot() — a value-typed copy of the 19 GUCs.
//   The worker main loop pulls one snapshot per tick (F003) instead of
//   calling GetConfigOption 19 times per tick on the hot path.
//
//   check_unit_interval / check_positive_double / check_positive_int —
//   pure predicates that return true if the proposed value is acceptable.
//   They are the testable core of the GUC check_hook logic; the openGauss-
//   shaped trampolines in src/timeflux_guc.cpp call these and emit WARNING
//   on rejection.
//
// This header deliberately does NOT include postgres.h. All storage uses
// C++17 `inline` variables so the same definition is visible to the .so,
// the test binary, and any other TU that includes the header.
#pragma once

namespace timeflux::predictor {

// --- 19 GUCs (PRD §7.1) ---------------------------------------------------

// .enabled
inline bool   guc_enabled              = true;
// .log_level  (LogLevel: 0=DEBUG 1=INFO 2=WARNING 3=ERROR)
inline int    guc_log_level            = 2;
// .collector.interval_ms
inline int    guc_collector_interval_ms      = 1000;
// .collector.procfs_sample
inline bool   guc_procfs_sample        = true;
// .hw.alpha / beta / gamma
inline double guc_hw_alpha             = 0.3;
inline double guc_hw_beta              = 0.1;
inline double guc_hw_gamma             = 0.1;
// .hw.season_length
inline int    guc_hw_season_length     = 60;
// .advisor_batch.interval_ms
inline int    guc_advisor_batch_interval_ms   = 1000;
// .advisor_partition.interval_ms
inline int    guc_advisor_partition_interval_ms = 60000;
// .advisor_table.interval_ms
inline int    guc_advisor_table_interval_ms      = 300000;
// .peak.write_threshold / query_threshold
inline double guc_peak_write_threshold = 1.5;
inline double guc_peak_query_threshold = 1.5;
// .peak.baseline_window_s
inline int    guc_peak_baseline_window_s  = 300;
// .hot_table.lru_capacity
inline int    guc_hot_table_lru_capacity   = 16;
// .hot_table.heat_threshold
inline double guc_hot_table_heat_threshold = 0.1;
// .compression.lz4_level / zstd_level
inline int    guc_compression_lz4_level  = 1;
inline int    guc_compression_zstd_level = 3;
// .compression.entropy_threshold
inline double guc_compression_entropy_threshold = 0.6;

// --- Check predicates -----------------------------------------------------
// Each takes a pointer (matching openGauss's GucXxxCheckHook signature style)
// and returns true if the value is acceptable, false if it should be rejected.
// Rejection policy: the openGauss trampoline resets the value to the default
// and emits WARNING (GUC_check_errmsg). The unit test exercises these
// predicates directly — no postgres.h required.

// Accept iff 0 < *newval < 1. Used for α/β/γ/heat_threshold/entropy_threshold.
inline bool check_unit_interval(double* newval) {
    return newval != nullptr && *newval > 0.0 && *newval < 1.0;
}

// Accept iff *newval > 0. Used for peak.*_threshold (multipliers can be > 1).
inline bool check_positive_double(double* newval) {
    return newval != nullptr && *newval > 0.0;
}

// Accept iff *newval > 0. Used for intervals, capacities, season_length, levels.
inline bool check_positive_int(int* newval) {
    return newval != nullptr && *newval > 0;
}

// --- Snapshot -------------------------------------------------------------

// One-tick-pull copy of the 19 GUCs. The worker main loop calls
// read_guc_snapshot() once per tick (F003 / F012) and reads from `snap`,
// not from the inline storage directly.
struct GucSnapshot {
    bool   enabled;
    int    log_level;
    int    collector_interval_ms;
    bool   procfs_sample;
    double hw_alpha;
    double hw_beta;
    double hw_gamma;
    int    hw_season_length;
    int    advisor_batch_interval_ms;
    int    advisor_partition_interval_ms;
    int    advisor_table_interval_ms;
    double peak_write_threshold;
    double peak_query_threshold;
    int    peak_baseline_window_s;
    int    hot_table_lru_capacity;
    double hot_table_heat_threshold;
    int    compression_lz4_level;
    int    compression_zstd_level;
    double compression_entropy_threshold;
};

// Read all 19 GUCs into a struct. Cheap (~19 stores); safe to call every tick.
inline GucSnapshot read_guc_snapshot() {
    GucSnapshot s{};
    s.enabled                       = guc_enabled;
    s.log_level                     = guc_log_level;
    s.collector_interval_ms         = guc_collector_interval_ms;
    s.procfs_sample                 = guc_procfs_sample;
    s.hw_alpha                      = guc_hw_alpha;
    s.hw_beta                       = guc_hw_beta;
    s.hw_gamma                      = guc_hw_gamma;
    s.hw_season_length              = guc_hw_season_length;
    s.advisor_batch_interval_ms     = guc_advisor_batch_interval_ms;
    s.advisor_partition_interval_ms = guc_advisor_partition_interval_ms;
    s.advisor_table_interval_ms     = guc_advisor_table_interval_ms;
    s.peak_write_threshold          = guc_peak_write_threshold;
    s.peak_query_threshold          = guc_peak_query_threshold;
    s.peak_baseline_window_s        = guc_peak_baseline_window_s;
    s.hot_table_lru_capacity        = guc_hot_table_lru_capacity;
    s.hot_table_heat_threshold      = guc_hot_table_heat_threshold;
    s.compression_lz4_level         = guc_compression_lz4_level;
    s.compression_zstd_level        = guc_compression_zstd_level;
    s.compression_entropy_threshold = guc_compression_entropy_threshold;
    return s;
}

// Called once from _PG_init (F003 wires it). Declared here so the test
// header doesn't need to know about the .cpp body. The .cpp body uses
// postgres.h; the test does not call this.
void register_gucs();

}  // namespace timeflux::predictor

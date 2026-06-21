// src/timeflux_guc.cpp
// openGauss GUC registration for timeflux_predictor.
//
// All storage lives in include/timeflux_guc.hpp as C++17 `inline` variables,
// so this file only wires DefineCustom*Variable calls and trampoline check
// hooks. The trampolines call the header predicates (testable in isolation)
// and emit GUC_check_errmsg + return false on rejection. openGauss then
// resets the value to the bootValue and continues.
//
// Note: knl/knl_variable.h is required (not optional) because GUC_check_errmsg
// expands to reference u_sess->utils_cxt, which needs knl_session.h.
#include "timeflux_guc.hpp"

#include "postgres.h"
#include "knl/knl_variable.h"
#include "utils/guc.h"
#include "utils/elog.h"

namespace timeflux::predictor {

namespace {

// Enum options for .log_level. openGauss's config_enum_entry uses
// {string, value, hidden}. DEBUG/INFO/WARNING/ERROR in that order.
const config_enum_entry kLogLevelOptions[] = {
    {"debug",   0, false},
    {"info",    1, false},
    {"warning", 2, false},
    {"error",   3, false},
    {nullptr,   0, false},
};

// Trampolines. Each one calls the header predicate, and on rejection sets
// the GUC error fields (so openGauss resets the value to bootValue and logs
// the WARNING) and returns false.

bool tramp_unit_interval(double* newval, void** /*extra*/, GucSource /*source*/) {
    if (check_unit_interval(newval)) {
        return true;
    }
    GUC_check_errcode(ERRCODE_INVALID_PARAMETER_VALUE);
    GUC_check_errmsg("timeflux_predictor: value must be in (0, 1), got %g", *newval);
    return false;
}

bool tramp_positive_double(double* newval, void** /*extra*/, GucSource /*source*/) {
    if (check_positive_double(newval)) {
        return true;
    }
    GUC_check_errcode(ERRCODE_INVALID_PARAMETER_VALUE);
    GUC_check_errmsg("timeflux_predictor: value must be > 0, got %g", *newval);
    return false;
}

bool tramp_positive_int(int* newval, void** /*extra*/, GucSource /*source*/) {
    if (check_positive_int(newval)) {
        return true;
    }
    GUC_check_errcode(ERRCODE_INVALID_PARAMETER_VALUE);
    GUC_check_errmsg("timeflux_predictor: value must be > 0, got %d", *newval);
    return false;
}

}  // namespace

void register_gucs() {
    if (find_option("timeflux_predictor.enabled", false, WARNING) != nullptr) {
        EmitWarningsOnPlaceholders("timeflux_predictor");
        return;
    }

    // .enabled — bool
    DefineCustomBoolVariable(
        "timeflux_predictor.enabled",
        "Master switch for the predictor worker (off → worker exits).",
        nullptr,
        &guc_enabled,
        true,
        PGC_SIGHUP,
        0,
        nullptr, nullptr, nullptr);

    // .log_level — enum
    DefineCustomEnumVariable(
        "timeflux_predictor.log_level",
        "Log verbosity for the predictor worker (debug/info/warning/error).",
        nullptr,
        &guc_log_level,
        2,  // WARNING
        kLogLevelOptions,
        PGC_SIGHUP,
        0,
        nullptr, nullptr, nullptr);

    // .collector.interval_ms — int (>0)
    DefineCustomIntVariable(
        "timeflux_predictor.collector.interval_ms",
        "Collector tick interval in milliseconds.",
        nullptr,
        &guc_collector_interval_ms,
        1000,
        1,
        INT_MAX,
        PGC_SIGHUP,
        0,
        tramp_positive_int, nullptr, nullptr);

    // .collector.procfs_sample — bool
    DefineCustomBoolVariable(
        "timeflux_predictor.collector.procfs_sample",
        "Whether to sample /proc (CPU/IO/mem).",
        nullptr,
        &guc_procfs_sample,
        true,
        PGC_SIGHUP,
        0,
        nullptr, nullptr, nullptr);

    // .hw.alpha / .hw.beta / .hw.gamma — real in (0, 1)
    DefineCustomRealVariable(
        "timeflux_predictor.hw.alpha",
        "Holt-Winters level smoothing (must be in (0, 1)).",
        nullptr,
        &guc_hw_alpha,
        0.3, 0.0, 1.0,
        PGC_SIGHUP,
        0,
        tramp_unit_interval, nullptr, nullptr);
    DefineCustomRealVariable(
        "timeflux_predictor.hw.beta",
        "Holt-Winters trend smoothing (must be in (0, 1)).",
        nullptr,
        &guc_hw_beta,
        0.1, 0.0, 1.0,
        PGC_SIGHUP,
        0,
        tramp_unit_interval, nullptr, nullptr);
    DefineCustomRealVariable(
        "timeflux_predictor.hw.gamma",
        "Holt-Winters seasonal smoothing (must be in (0, 1)).",
        nullptr,
        &guc_hw_gamma,
        0.1, 0.0, 1.0,
        PGC_SIGHUP,
        0,
        tramp_unit_interval, nullptr, nullptr);

    // .hw.season_length — int (>0)
    DefineCustomIntVariable(
        "timeflux_predictor.hw.season_length",
        "Holt-Winters season length in samples (needs worker restart to change).",
        nullptr,
        &guc_hw_season_length,
        60,
        1,
        INT_MAX,
        PGC_SIGHUP,
        0,
        tramp_positive_int, nullptr, nullptr);

    // .advisor_batch.interval_ms — int (>0)
    DefineCustomIntVariable(
        "timeflux_predictor.advisor_batch.interval_ms",
        "AdvisorBatch tick interval in milliseconds.",
        nullptr,
        &guc_advisor_batch_interval_ms,
        1000,
        1,
        INT_MAX,
        PGC_SIGHUP,
        0,
        tramp_positive_int, nullptr, nullptr);

    // .advisor_partition.interval_ms — int (>0; needs worker restart to change)
    DefineCustomIntVariable(
        "timeflux_predictor.advisor_partition.interval_ms",
        "AdvisorPartition tick interval in milliseconds (needs worker restart).",
        nullptr,
        &guc_advisor_partition_interval_ms,
        60000,
        1,
        INT_MAX,
        PGC_SIGHUP,
        0,
        tramp_positive_int, nullptr, nullptr);

    // .advisor_table.interval_ms — int (>0; needs worker restart to change)
    DefineCustomIntVariable(
        "timeflux_predictor.advisor_table.interval_ms",
        "AdvisorTable tick interval in milliseconds (needs worker restart).",
        nullptr,
        &guc_advisor_table_interval_ms,
        300000,
        1,
        INT_MAX,
        PGC_SIGHUP,
        0,
        tramp_positive_int, nullptr, nullptr);

    // .peak.write_threshold / .peak.query_threshold — real > 0
    DefineCustomRealVariable(
        "timeflux_predictor.peak.write_threshold",
        "Write peak detection multiplier (baseline × threshold).",
        nullptr,
        &guc_peak_write_threshold,
        1.5, 0.0, 1000.0,
        PGC_SIGHUP,
        0,
        tramp_positive_double, nullptr, nullptr);
    DefineCustomRealVariable(
        "timeflux_predictor.peak.query_threshold",
        "Query peak detection multiplier (baseline × threshold).",
        nullptr,
        &guc_peak_query_threshold,
        1.5, 0.0, 1000.0,
        PGC_SIGHUP,
        0,
        tramp_positive_double, nullptr, nullptr);

    // .peak.baseline_window_s — int (>0; needs worker restart to change)
    DefineCustomIntVariable(
        "timeflux_predictor.peak.baseline_window_s",
        "Peak detection baseline window in seconds (needs worker restart).",
        nullptr,
        &guc_peak_baseline_window_s,
        300,
        1,
        INT_MAX,
        PGC_SIGHUP,
        0,
        tramp_positive_int, nullptr, nullptr);

    // .hot_table.lru_capacity — int (>0; needs worker restart to change)
    DefineCustomIntVariable(
        "timeflux_predictor.hot_table.lru_capacity",
        "HotTableLRU capacity (needs worker restart to change).",
        nullptr,
        &guc_hot_table_lru_capacity,
        16,
        1,
        1024,
        PGC_SIGHUP,
        0,
        tramp_positive_int, nullptr, nullptr);

    // .hot_table.heat_threshold — real in (0, 1)
    DefineCustomRealVariable(
        "timeflux_predictor.hot_table.heat_threshold",
        "Minimum rows/s to promote a table into the hot LRU.",
        nullptr,
        &guc_hot_table_heat_threshold,
        0.1, 0.0, 1.0,
        PGC_SIGHUP,
        0,
        tramp_unit_interval, nullptr, nullptr);

    // .compression.lz4_level — int (>0)
    DefineCustomIntVariable(
        "timeflux_predictor.compression.lz4_level",
        "LZ4 default compression level (1 = fastest).",
        nullptr,
        &guc_compression_lz4_level,
        1,
        1,
        16,
        PGC_SIGHUP,
        0,
        tramp_positive_int, nullptr, nullptr);

    // .compression.zstd_level — int (>0)
    DefineCustomIntVariable(
        "timeflux_predictor.compression.zstd_level",
        "ZSTD default compression level (1 = fastest, 22 = max).",
        nullptr,
        &guc_compression_zstd_level,
        3,
        1,
        22,
        PGC_SIGHUP,
        0,
        tramp_positive_int, nullptr, nullptr);

    // .compression.entropy_threshold — real in (0, 1)
    DefineCustomRealVariable(
        "timeflux_predictor.compression.entropy_threshold",
        "Entropy threshold for choosing LZ4 vs ZSTD.",
        nullptr,
        &guc_compression_entropy_threshold,
        0.6, 0.0, 1.0,
        PGC_SIGHUP,
        0,
        tramp_unit_interval, nullptr, nullptr);

    EmitWarningsOnPlaceholders("timeflux_predictor");
}

}  // namespace timeflux::predictor

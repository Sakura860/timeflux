// src/timeflux_mot_init.cpp
// register_gucs() body for tfp_mot.
//
//   All 22 GUC inline variables (timeflux_mot_guc.hpp) are bound to
//   openGauss GUC system calls here. Trampolines call the header
//   predicates (testable in isolation) and emit GUC_check_errmsg +
//   return false on rejection. openGauss then resets the value to
//   the bootValue and continues.
//
//   This file does NOT contain _PG_init (that lives in
//   timeflux_mot_init_og.cpp). The split mirrors tfp_predictor's
//   "_og 分离" pattern: init_og.cpp carries the openGauss-shaped
//   entry point and the hook bodies (which need the hook-type
//   typedefs from executor.h / objectaccess.h); this file carries
//   just the GUC wiring.
#include "timeflux_mot_guc.hpp"

#include "postgres.h"
#include "knl/knl_variable.h"
#include "utils/guc.h"
#include "utils/elog.h"

namespace timeflux::mot {

namespace {

// ---- Trampolines ----------------------------------------------------------
// Each one calls the header predicate from timeflux_mot_guc.hpp, and on
// rejection sets the GUC error fields (so openGauss resets to bootValue
// and logs a WARNING). Pattern matches tfp_predictor's
// src/timeflux_guc.cpp.

bool tramp_unit_interval(double* newval, void** /*extra*/, GucSource /*source*/) {
    if (check_unit_interval(newval)) {
        return true;
    }
    GUC_check_errcode(ERRCODE_INVALID_PARAMETER_VALUE);
    GUC_check_errmsg("timeflux_mot: value must be in (0, 1), got %g", *newval);
    return false;
}

// .resource.mot_soft_limit_pct: open interval [0, 1) so 0.0 is a
// legal "soft limit disabled" sentinel. See check_unit_interval_with_zero_disabled.
bool tramp_unit_interval_with_zero_disabled(double* newval, void** /*extra*/, GucSource /*source*/) {
    if (check_unit_interval_with_zero_disabled(newval)) {
        return true;
    }
    GUC_check_errcode(ERRCODE_INVALID_PARAMETER_VALUE);
    GUC_check_errmsg("timeflux_mot: value must be in [0, 1), got %g", *newval);
    return false;
}

bool tramp_positive_double(double* newval, void** /*extra*/, GucSource /*source*/) {
    if (check_positive_double(newval)) {
        return true;
    }
    GUC_check_errcode(ERRCODE_INVALID_PARAMETER_VALUE);
    GUC_check_errmsg("timeflux_mot: value must be > 0, got %g", *newval);
    return false;
}

bool tramp_positive_int(int* newval, void** /*extra*/, GucSource /*source*/) {
    if (check_positive_int(newval)) {
        return true;
    }
    GUC_check_errcode(ERRCODE_INVALID_PARAMETER_VALUE);
    GUC_check_errmsg("timeflux_mot: value must be > 0, got %d", *newval);
    return false;
}

}  // namespace

void register_gucs() {
    if (find_option("timeflux_mot.enabled", false, WARNING) != nullptr) {
        EmitWarningsOnPlaceholders("timeflux_mot");
        return;
    }

    // ---- .enabled ----
    DefineCustomBoolVariable(
        "timeflux_mot.enabled",
        "Master switch for the tfp_mot extension (off -> tick is a no-op).",
        nullptr,
        &guc_enabled,
        true,
        PGC_SIGHUP,
        0,
        nullptr, nullptr, nullptr);

    // ---- .log_level ----
    // 0=DEBUG 1=INFO 2=WARNING 3=ERROR. Stored as int for parity with
    // tfp_predictor (which also uses an int + config_enum_entry table).
    DefineCustomIntVariable(
        "timeflux_mot.log_level",
        "Log verbosity (0=DEBUG 1=INFO 2=WARNING 3=ERROR).",
        nullptr,
        &guc_log_level,
        2,            // WARNING
        0, 3,
        PGC_SIGHUP,
        0,
        nullptr, nullptr, nullptr);

    // ---- .tick_interval_ms ----
    DefineCustomIntVariable(
        "timeflux_mot.tick_interval_ms",
        "Suggested interval between tfp_mot.tick() calls (milliseconds).",
        nullptr,
        &guc_tick_interval_ms,
        60000,
        1, INT_MAX,
        PGC_SIGHUP,
        0,
        tramp_positive_int, nullptr, nullptr);

    // ---- .heat.promote_threshold ----
    DefineCustomRealVariable(
        "timeflux_mot.heat.promote_threshold",
        "Minimum heat to promote a source into the mirror LRU.",
        nullptr,
        &guc_heat_promote_threshold,
        0.1, 0.0, 1.0,
        PGC_SIGHUP,
        0,
        tramp_unit_interval, nullptr, nullptr);

    // ---- .heat.idle_threshold ----
    DefineCustomRealVariable(
        "timeflux_mot.heat.idle_threshold",
        "Heat below which a HOT mirror is demoted back to COLD.",
        nullptr,
        &guc_heat_idle_threshold,
        0.001, 0.0, 1.0,
        PGC_SIGHUP,
        0,
        tramp_positive_double, nullptr, nullptr);

    // ---- .ttl_safety_margin_min ----
    DefineCustomIntVariable(
        "timeflux_mot.ttl_safety_margin_min",
        "Safety margin added to the predicted TTL (minutes).",
        nullptr,
        &guc_ttl_safety_margin_min,
        5,
        1, INT_MAX,
        PGC_SIGHUP,
        0,
        tramp_positive_int, nullptr, nullptr);

    // ---- .resource.max_mirrors ----
    // PGC_USERSET (not PGC_SIGHUP) so F014's integration test can
    // `SET timeflux_mot.resource.max_mirrors = 2` mid-session to
    // force the cap to bite. PGC_SIGHUP GUCs reject `SET` mid-session
    // with "cannot be changed now". Same fix as F008/F012 applied to
    // write_fanout.enabled / schema_sync.enabled.
    DefineCustomIntVariable(
        "timeflux_mot.resource.max_mirrors",
        "Hard cap on simultaneously HOT mirrors.",
        nullptr,
        &guc_resource_max_mirrors,
        32,
        1, 1024,
        PGC_USERSET,
        0,
        tramp_positive_int, nullptr, nullptr);

    // ---- .resource.mot_soft_limit_pct ----
    // PGC_USERSET for the same reason as .resource.max_mirrors.
    // Uses tramp_unit_interval_with_zero_disabled (not the strict
    // unit_interval) so 0.0 is a legal "soft limit disabled" sentinel.
    DefineCustomRealVariable(
        "timeflux_mot.resource.mot_soft_limit_pct",
        "Soft memory cap on MOT (fraction of MOT's hard limit).",
        nullptr,
        &guc_resource_mot_soft_limit_pct,
        0.85, 0.0, 1.0,
        PGC_USERSET,
        0,
        tramp_unit_interval_with_zero_disabled, nullptr, nullptr);

    // ---- .resource.mirror_repopulate_max_rows (F018) ----
    // Max source rows eligible for automatic mirror repopulate. Source
    // tables with more than this many rows block the repopulate branch
    // (transition to COOLDOWN); DBA must backfill manually. PGC_USERSET
    // so an operator can shrink the cap without an openGauss reload.
    DefineCustomIntVariable(
        "timeflux_mot.resource.mirror_repopulate_max_rows",
        "F018: max source rows eligible for automatic mirror repopulate. "
        "Source tables with more than this many rows block the repopulate "
        "branch (transition to COOLDOWN); DBA must backfill manually.",
        nullptr,
        &guc_resource_mirror_repopulate_max_rows,
        1000000,
        1000, INT_MAX / 2,
        PGC_USERSET,
        0,
        nullptr, nullptr, nullptr);

    // ---- .schema_sync.enabled ----
    // PGC_USERSET (not PGC_SIGHUP) so F012's S4 test (and ad-hoc
    // `SET timeflux_mot.schema_sync.enabled = 'off'` from any
    // session) can flip the switch without an openGauss reload.
    // PGC_SIGHUP GUCs reject `SET` mid-session with "cannot be
    // changed now". Same fix as F008 applied to write_fanout.enabled.
    DefineCustomBoolVariable(
        "timeflux_mot.schema_sync.enabled",
        "Whether schema drift triggers mirror resync.",
        nullptr,
        &guc_schema_sync_enabled,
        true,
        PGC_USERSET,
        0,
        nullptr, nullptr, nullptr);

    // ---- .write_fanout.enabled ----
    // PGC_USERSET (not PGC_SIGHUP) so F008's R4 test (and ad-hoc
    // `SET timeflux_mot.write_fanout.enabled = 'off'` from any
    // session) can flip the switch without an openGauss reload.
    // PGC_SIGHUP GUCs reject `SET` mid-session with "cannot be
    // changed now".
    DefineCustomBoolVariable(
        "timeflux_mot.write_fanout.enabled",
        "Whether INSERT/UPDATE/DELETE on a registered source mirrors to MOT.",
        nullptr,
        &guc_write_fanout_enabled,
        true,
        PGC_USERSET,
        0,
        nullptr, nullptr, nullptr);

    // ---- .read_routing.enabled ----
    // PGC_USERSET (not PGC_SIGHUP) so F011's R7 test (and ad-hoc
    // `SET timeflux_mot.read_routing.enabled = 'off'` from any
    // session) can flip the switch without an openGauss reload.
    // PGC_SIGHUP GUCs reject `SET` mid-session with "cannot be
    // changed now". Same fix as F008/F012/F014 applied to
    // write_fanout.enabled / schema_sync.enabled / .resource.*.
    DefineCustomBoolVariable(
        "timeflux_mot.read_routing.enabled",
        "Whether SELECT on a registered source is rewritten to the mirror.",
        nullptr,
        &guc_read_routing_enabled,
        true,
        PGC_USERSET,
        0,
        nullptr, nullptr, nullptr);

    // ---- .trigger.failure_mode ----
    DefineCustomIntVariable(
        "timeflux_mot.trigger.failure_mode",
        "0=warn on trigger failure, 1=strict (rollback the DML).",
        nullptr,
        &guc_trigger_failure_mode,
        0,
        0, 1,
        PGC_SIGHUP,
        0,
        nullptr, nullptr, nullptr);

    // ---- .cooldown.after_failure_s ----
    DefineCustomIntVariable(
        "timeflux_mot.cooldown.after_failure_s",
        "Cooldown applied to a mirror after a failed action (seconds).",
        nullptr,
        &guc_cooldown_after_failure_s,
        300,
        1, INT_MAX,
        PGC_SIGHUP,
        0,
        tramp_positive_int, nullptr, nullptr);

    // ---- .cooldown.max_failures ----
    DefineCustomIntVariable(
        "timeflux_mot.cooldown.max_failures",
        "Consecutive failures before a mirror is forced into long COOLDOWN.",
        nullptr,
        &guc_cooldown_max_failures,
        5,
        1, INT_MAX,
        PGC_SIGHUP,
        0,
        tramp_positive_int, nullptr, nullptr);

    // ---- .mirror.name_suffix ----
    DefineCustomStringVariable(
        "timeflux_mot.mirror.name_suffix",
        "Suffix appended to mirror relation names.",
        nullptr,
        &guc_mirror_name_suffix,
        "__mot_mirror",
        PGC_SIGHUP,
        0,
        nullptr, nullptr, nullptr);

    // ---- .mirror.namespace ----
    DefineCustomStringVariable(
        "timeflux_mot.mirror.namespace",
        "Schema for mirror relations ('' = same as source).",
        nullptr,
        &guc_mirror_namespace,
        "",
        PGC_SIGHUP,
        0,
        nullptr, nullptr, nullptr);

    // ---- .mirror.index_strategy ----
    DefineCustomIntVariable(
        "timeflux_mot.mirror.index_strategy",
        "0=copy source indexes  1=minimal (PK only)  2=none.",
        nullptr,
        &guc_mirror_index_strategy,
        0,
        0, 2,
        PGC_SIGHUP,
        0,
        nullptr, nullptr, nullptr);

    // ---- .mirror.fillfactor ----
    DefineCustomIntVariable(
        "timeflux_mot.mirror.fillfactor",
        "Fillfactor for mirror heap pages (10..100).",
        nullptr,
        &guc_mirror_fillfactor,
        100,
        10, 100,
        PGC_SIGHUP,
        0,
        tramp_positive_int, nullptr, nullptr);

    // ---- .monitor.sample_period_s ----
    DefineCustomIntVariable(
        "timeflux_mot.monitor.sample_period_s",
        "How often the background monitor samples heat (seconds).",
        nullptr,
        &guc_monitor_sample_period_s,
        60,
        1, INT_MAX,
        PGC_SIGHUP,
        0,
        tramp_positive_int, nullptr, nullptr);

    // ---- .stale_fallback_off_s ----
    DefineCustomIntVariable(
        "timeflux_mot.stale_fallback_off_s",
        "After this many seconds without a refresh, fallback to source (seconds).",
        nullptr,
        &guc_stale_fallback_off_s,
        900,
        1, INT_MAX,
        PGC_SIGHUP,
        0,
        tramp_positive_int, nullptr, nullptr);

    // ---- .dry_run ----
    DefineCustomBoolVariable(
        "timeflux_mot.dry_run",
        "If true, tick() reports what it would do but does not mutate state.",
        nullptr,
        &guc_dry_run,
        false,
        PGC_SIGHUP,
        0,
        nullptr, nullptr, nullptr);

    EmitWarningsOnPlaceholders("timeflux_mot");
}

}  // namespace timeflux::mot
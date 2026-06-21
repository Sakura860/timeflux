// include/timeflux_mot_guc.hpp
// GUC contract for tfp_mot.
//
//   22 inline GUC variables — single source of truth, mutated by the
//   openGauss-shaped trampolines in src/timeflux_init_og.cpp and read by
//   the per-tick / per-DML code paths via GucSnapshot.
//
//   check_unit_interval / check_positive_double / check_positive_int —
//   pure predicates that return true if the proposed value is acceptable.
//   They are the testable core of the GUC check_hook logic; the openGauss
//   trampolines call these and emit WARNING on rejection (F003).
//
// This header deliberately does NOT include postgres.h. All storage uses
// C++17 `inline` variables so the same definition is visible to the .so,
// the test binary, and any other TU that includes the header.
#pragma once

#include <cstddef>

namespace timeflux::mot {

// ---- 22 GUCs (PRD §7.1) --------------------------------------------------

// .enabled
inline bool   guc_enabled                       = true;
// .log_level  (0=DEBUG 1=INFO 2=WARNING 3=ERROR)
inline int    guc_log_level                     = 2;
// .tick_interval_ms
inline int    guc_tick_interval_ms              = 60000;
// .heat.promote_threshold
inline double guc_heat_promote_threshold        = 0.1;
// .heat.idle_threshold
inline double guc_heat_idle_threshold           = 0.001;
// .ttl_safety_margin_min
inline int    guc_ttl_safety_margin_min         = 5;
// .resource.max_mirrors
inline int    guc_resource_max_mirrors          = 32;
// .resource.mot_soft_limit_pct
inline double guc_resource_mot_soft_limit_pct   = 0.85;
// .resource.mirror_repopulate_max_rows (F018)
// Max rows for SPI batched mirror repopulate. Source tables with more
// than this many rows block the repopulate branch and transition to
// COOLDOWN (DBA must backfill manually). Default 1,000,000 keeps a
// single tick under a few seconds.
inline int    guc_resource_mirror_repopulate_max_rows = 1000000;
// .schema_sync.enabled
inline bool   guc_schema_sync_enabled           = true;
// .write_fanout.enabled
inline bool   guc_write_fanout_enabled          = true;
// .read_routing.enabled
inline bool   guc_read_routing_enabled          = true;
// .trigger.failure_mode  (0=warn 1=strict)
inline int    guc_trigger_failure_mode          = 0;
// .cooldown.after_failure_s
inline int    guc_cooldown_after_failure_s      = 300;
// .cooldown.max_failures
inline int    guc_cooldown_max_failures         = 5;
// .mirror.name_suffix
// openGauss's DefineCustomStringVariable requires a `char**` (it owns
// the heap-allocated string and reassigns the pointer on SET). We
// initialise to nullptr here and let the bootValue ("__mot_mirror")
// from register_gucs() do the actual allocation.
inline char*  guc_mirror_name_suffix            = nullptr;
// .mirror.namespace  ("" = same schema as source)
inline char*  guc_mirror_namespace              = nullptr;
// .mirror.index_strategy  (0=copy 1=minimal 2=none)
inline int    guc_mirror_index_strategy         = 0;
// .mirror.fillfactor
inline int    guc_mirror_fillfactor             = 100;
// .monitor.sample_period_s
inline int    guc_monitor_sample_period_s       = 60;
// .stale_fallback_off_s
inline int    guc_stale_fallback_off_s          = 900;
// .dry_run
inline bool   guc_dry_run                       = false;

// ---- Spec-pinned constants (F003) -----------------------------------------
// All hook-registration sites in src/timeflux_mot_init_og.cpp follow this
// pattern: "save prev pointer, install ours, call prev from inside ours".
// Pinned here so the harness can grep for it and reviewers can spot a
// deviation in one place.
inline constexpr const char* kHookChainPattern = "prev_xxx -> ours -> next_prev";

// kMotEnableCheckFn points at openGauss's MOTCheckIsEnable() (declared in
// storage/mot/mot_fdw.h:36) — returns void, takes no args. We hold it
// as a function-pointer indirection rather than a direct reference so
// unit tests can mock it without pulling in postgres.h. The indirection
// is set once in _PG_init; the empty parens `()` make the no-argument
// contract explicit (vs. the `bool (*)` unspecific-args shorthand).
using MotEnableCheckFn = void (*)();
inline MotEnableCheckFn g_mot_enable_check_fn = nullptr;

// ---- Check predicates -----------------------------------------------------
// Pointer-typed signature mirrors the openGauss GucXxxCheckHook style so
// the trampoline body (F003) is a one-liner. The predicate is the only
// authoritative source of truth — the trampoline is a thin WARNING-emitter.

inline bool check_unit_interval(double* newval) {
    return newval != nullptr && *newval > 0.0 && *newval < 1.0;
}

// .resource.mot_soft_limit_pct allows 0.0 as a sentinel meaning
// "soft limit disabled" (v0.2 will use it to gate the second resource
// guard fence; 0 is a useful way to disable the gate without flipping
// a separate GUC). Strict open-interval (0, 1) is reserved for the
// heat thresholds where 0 means "always trigger", a footgun we don't
// want on the soft-limit knob.
inline bool check_unit_interval_with_zero_disabled(double* newval) {
    return newval != nullptr && *newval >= 0.0 && *newval < 1.0;
}

inline bool check_positive_double(double* newval) {
    return newval != nullptr && *newval > 0.0;
}

inline bool check_positive_int(int* newval) {
    return newval != nullptr && *newval > 0;
}

// ---- Snapshot -------------------------------------------------------------
// Per-tick / per-DML value-typed copy. Cheap (~22 stores); safe to call
// every tick. Field order matches the GUC inline declarations above for
// copy-paste maintenance.
struct GucSnapshot {
    bool   enabled;
    int    log_level;
    int    tick_interval_ms;
    double heat_promote_threshold;
    double heat_idle_threshold;
    int    ttl_safety_margin_min;
    int    resource_max_mirrors;
    double resource_mot_soft_limit_pct;
    int    resource_mirror_repopulate_max_rows;
    bool   schema_sync_enabled;
    bool   write_fanout_enabled;
    bool   read_routing_enabled;
    int    trigger_failure_mode;
    int    cooldown_after_failure_s;
    int    cooldown_max_failures;
    const char* mirror_name_suffix;
    const char* mirror_namespace;
    int    mirror_index_strategy;
    int    mirror_fillfactor;
    int    monitor_sample_period_s;
    int    stale_fallback_off_s;
    bool   dry_run;
};

inline GucSnapshot read_guc_snapshot() {
    GucSnapshot s{};
    s.enabled                    = guc_enabled;
    s.log_level                  = guc_log_level;
    s.tick_interval_ms           = guc_tick_interval_ms;
    s.heat_promote_threshold     = guc_heat_promote_threshold;
    s.heat_idle_threshold        = guc_heat_idle_threshold;
    s.ttl_safety_margin_min      = guc_ttl_safety_margin_min;
    s.resource_max_mirrors       = guc_resource_max_mirrors;
    s.resource_mot_soft_limit_pct = guc_resource_mot_soft_limit_pct;
    s.resource_mirror_repopulate_max_rows = guc_resource_mirror_repopulate_max_rows;
    s.schema_sync_enabled        = guc_schema_sync_enabled;
    s.write_fanout_enabled       = guc_write_fanout_enabled;
    s.read_routing_enabled       = guc_read_routing_enabled;
    s.trigger_failure_mode       = guc_trigger_failure_mode;
    s.cooldown_after_failure_s   = guc_cooldown_after_failure_s;
    s.cooldown_max_failures      = guc_cooldown_max_failures;
    s.mirror_name_suffix         = guc_mirror_name_suffix;
    s.mirror_namespace           = guc_mirror_namespace;
    s.mirror_index_strategy      = guc_mirror_index_strategy;
    s.mirror_fillfactor          = guc_mirror_fillfactor;
    s.monitor_sample_period_s    = guc_monitor_sample_period_s;
    s.stale_fallback_off_s       = guc_stale_fallback_off_s;
    s.dry_run                    = guc_dry_run;
    return s;
}

// Declared here so the test header doesn't need to know about the .cpp body.
// The .cpp body uses postgres.h; the test does not call this.
void register_gucs();

}  // namespace timeflux::mot

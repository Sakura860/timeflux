// src/timeflux_mot_resource_guard_og.cpp
// F024 — Real MOT soft-limit probe (v0.2).
//
//   mot_soft_limit_reached_v2_og() sums pg_total_relation_size across
//   every tfp_mot mirror foreign table and compares the total to:
//
//       guc_resource_mot_soft_limit_pct
//         × max_process_memory (SHOW)
//         × 0.80                 (mot.conf default: max_mot_global_memory = 80%)
//
//   If the total exceeds that threshold, returns true; else false.
//   The MOT engine's internal IsSoftMemoryLimitReached() is NOT
//   called — contrib cannot link to the kernel C++ engine. The
//   pg_total_relation_size sum is a v0.2 approximation; for
//   production MOT deployments a follow-up (v0.3) should expose
//   IsSoftMemoryLimitReached via a SQL function in pg_catalog.
//
//   Falls back to false if SPI is not available (we are not in a
//   backend context, e.g. unit-test build that loads _og.cpp anyway).

#include "timeflux_mot_resource_guard.hpp"
#include "timeflux_mot_types.hpp"          // kMirrorFTOptionSource
#include "timeflux_mot_guc.hpp"            // guc_resource_mot_soft_limit_pct

#include "postgres.h"
#include "fmgr.h"
#include "executor/spi.h"
#include "utils/builtins.h"
#include "utils/elog.h"
#include "utils/lsyscache.h"
#include "catalog/pg_foreign_table.h"
#include "foreign/foreign.h"

#include <cstring>
#include <string>

namespace timeflux::mot {

namespace {

// Sum pg_total_relation_size across all mirror foreign tables.
// Returns -1 on SPI failure (the caller treats that as "no signal" =
// false; we never promote when we can't measure).
int64 sum_mirror_total_size_bytes() {
    bool spi_owned = false;
    if (SPI_connect_ext(DestSPI, nullptr, nullptr, SPI_OPT_NONATOMIC) == SPI_OK_CONNECT) {
        spi_owned = true;
    }
    // (If connect failed, SPI is already open in the caller. We use
    //  the existing connection and don't SPI_finish at the end.)

    // We sum on the SQL side: pg_total_relation_size returns int8.
    // Filter to foreign tables whose ftoptions carry the
    // kMirrorFTOptionSource key (= the F007 marker). Build the
    // LIKE pattern. Extracting into a named variable keeps
    // the SQL string itself readable; the % wildcards mark a substring
    // match within the ftoptions text representation.
    std::string pattern = std::string("%") + kMirrorFTOptionSource + "%";
    std::string sql =
        "SELECT COALESCE(SUM(pg_total_relation_size(c.oid)), 0)::bigint "
        "  FROM pg_foreign_table ft "
        "  JOIN pg_class c ON c.oid = ft.ftrelid "
        " WHERE c.relkind = 'f' "
        "   AND ftoptions IS NOT NULL "
        "   AND ftoptions::text LIKE '";
    sql += pattern;
    sql += "'";

    int ret = SPI_execute(sql.c_str(), /*read_only=*/true, /*tcount=*/0);
    if (ret != SPI_OK_SELECT || SPI_processed == 0) {
        if (spi_owned) SPI_finish();
        return -1;
    }
    bool isnull = false;
    Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
    int64 total = 0;
    if (!isnull) {
        total = static_cast<int64>(DatumGetInt64(d));
    }

    if (spi_owned) SPI_finish();
    return total;
}

// Read max_process_memory from pg_settings. Returns -1 if the
// setting cannot be parsed or the lookup fails.
int64 get_max_process_memory_bytes() {
    int ret = SPI_execute(
        "SELECT setting FROM pg_settings WHERE name = 'max_process_memory';",
        /*read_only=*/true, /*tcount=*/1);
    if (ret != SPI_OK_SELECT || SPI_processed == 0) {
        return -1;
    }
    char* val = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
    if (val == nullptr) {
        return -1;
    }
    // Parse "12GB" / "2048MB" / "1024kB" / raw integer (kB).
    int64 bytes = 0;
    char unit[8] = {0};
    int n = std::sscanf(val, "%lld%7s", (long long*)&bytes, unit);
    if (n < 1) {
        pfree(val);
        return -1;
    }
    if (n == 2) {
        if (std::strcmp(unit, "GB") == 0) bytes *= 1024LL * 1024LL * 1024LL;
        else if (std::strcmp(unit, "MB") == 0) bytes *= 1024LL * 1024LL;
        else if (std::strcmp(unit, "kB") == 0) bytes *= 1024LL;
        else if (std::strcmp(unit, "B")  == 0) bytes *= 1LL;
        // unknown unit: leave as-is
    } else {
        // No unit → kB (openGauss convention).
        bytes *= 1024LL;
    }
    pfree(val);
    return bytes;
}

}  // namespace

// ---- F024: real probe -------------------------------------------------
bool mot_soft_limit_reached_v2_og() {
    int64 total = sum_mirror_total_size_bytes();
    if (total < 0) {
        return false;  // SPI failure: don't gate
    }

    int64 max_mem = get_max_process_memory_bytes();
    if (max_mem <= 0) {
        return false;
    }

    // Threshold = pct * max_process_memory * MOT global share (80%).
    // 0.80 is the openGauss mot.conf default for max_mot_global_memory.
    // A v0.3 may read the actual value from a SQL function; for v0.2
    // we hard-code the share and call it out in the comment.
    const double kMotGlobalShare = 0.80;
    double threshold_d = static_cast<double>(max_mem)
                       * guc_resource_mot_soft_limit_pct
                       * kMotGlobalShare;
    int64 threshold = static_cast<int64>(threshold_d);

    return total > threshold;
}

__attribute__((constructor))
static void init_resource_guard_og_globals() {
    g_mot_soft_limit_reached_og = &mot_soft_limit_reached_v2_og;
}

}  // namespace timeflux::mot

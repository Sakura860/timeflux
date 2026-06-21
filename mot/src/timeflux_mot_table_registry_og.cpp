// src/timeflux_mot_table_registry_og.cpp
// F007: SPI-side catalog loader for TableRegistry.
//
//   Scans pg_foreign_table JOIN pg_class projecting rows whose
//   ftoptions contains the key 'mot_mirror_source' (constant
//   kMirrorFTOptionSource) into MirrorRecord entries. Called by the
//   tfp_mot.refresh_cache() SQL function once the user invalidates
//   the per-backend cache.
//
//   Pure SPI. The TableRegistry class itself stays pure C++; this TU
//   is the only place that pulls in postgres.h / spi.h for the cache.
//
//   Spec refs:
//     - M1 spec §设计决定 — "TableRegistry 走 per-backend read-through cache"
//     - M1 spec §Spec-pinned constants — kMirrorFTOptionSource
//     - F005 follow-up — kMirrorFTOptionSource lives in timeflux_mot_types.hpp
#include "timeflux_mot_table_registry.hpp"
#include "timeflux_mot_types.hpp"
#include "timeflux_mot_guc.hpp"

#include "postgres.h"
#include "fmgr.h"
#include "executor/spi.h"
#include "utils/builtins.h"
#include "utils/elog.h"
#include "utils/lsyscache.h"
#include "utils/array.h"
#include "catalog/pg_foreign_table.h"
#include "catalog/pg_class.h"
#include "foreign/foreign.h"

#include <cstring>
#include <string>

namespace timeflux::mot {

namespace {

// Parse a single ftoptions entry of the form `key 'value'` (the textual
// format pq_send / pg_dump uses). Returns true on a match and writes
// the value (un-quoted) into out_value. This is intentionally
// string-based — the alternative (deconstruct_array on the FdwOptions
// array) is more code and not more correct for our single-key lookup.
bool ftoption_has_key(const char* ftoptions_text, const char* key,
                      std::string& out_value) {
    // ftoptions::text looks like: "{key1=value1,key2=value2}"
    // The PG array_out function quotes values that contain special
    // chars, so we cannot naively split on '='. Instead, do a substring
    // search for `key=` and parse the next token.
    if (ftoptions_text == nullptr) return false;
    std::string needle = std::string(key) + "=";
    const char* p = std::strstr(ftoptions_text, needle.c_str());
    if (p == nullptr) return false;
    p += needle.size();
    // Skip the opening quote if present.
    if (*p == '"') {
        ++p;
        std::string buf;
        while (*p != '\0' && *p != '"') {
            if (*p == '\\' && *(p + 1) != '\0') {
                buf.push_back(*(p + 1));
                p += 2;
            } else {
                buf.push_back(*p++);
            }
        }
        out_value = std::move(buf);
        return true;
    }
    // Unquoted value: read until ',' or '}' or end.
    std::string buf;
    while (*p != '\0' && *p != ',' && *p != '}') {
        buf.push_back(*p++);
    }
    // Trim leading whitespace.
    while (!buf.empty() && (buf.front() == ' ' || buf.front() == '\'')) {
        buf.erase(buf.begin());
    }
    while (!buf.empty() && (buf.back() == ' ' || buf.back() == '\'')) {
        buf.pop_back();
    }
    out_value = std::move(buf);
    return !out_value.empty();
}

}  // namespace

// Populate `reg` from the catalog. The function is the SPI equivalent
// of the read-through cache: clear, scan, insert one MirrorRecord per
// mot_mirror_source='<oid>' row. Returns the number of records loaded
// (0 if the catalog has no mirrors).
//
// F022b: tolerates being called when SPI is already connected. The
// F022b deferred-resync path calls this from
// refresh_table_registry_og() (driven by tick()) where SPI is
// already open. We use the existing connection in that case
// (spi_owned=false) and don't call SPI_finish at the end. The
// SQL function entry (`tfp_mot.refresh_cache()`) still has the
// original behavior (open new, close at end) because it's
// typically called outside of an outer SPI context.
int load_table_registry_from_catalog(TableRegistry* reg) {
    if (reg == nullptr) return 0;
    reg->clear();

    // SPI path: scan pg_class + pg_foreign_table for ALL foreign tables.
    // We DO NOT touch ftoptions here — the tuptoaster::pglz_decompress
    // path on the ftoptions ArrayType is unstable in some openGauss 7.x
    // backends (see F012 investigation 2026-06-16: error
    // 'invalid memory alloc request size 1936028771 in tuptoaster.cpp:156'
    // after a prior F009 SpiConnection in the same backend). Instead
    // we use GetForeignTableOptionByName (syscache-based) to read
    // options one at a time, which sidesteps the toaster entirely.
    bool spi_owned = false;
    if (SPI_connect_ext(DestSPI, nullptr, nullptr, SPI_OPT_NONATOMIC) == SPI_OK_CONNECT) {
        spi_owned = true;
    }
    // (If connect failed, SPI is already open in the caller. We use
    // the existing connection and don't SPI_finish at the end — see
    // comment above.)

    const char* sql =
        "SELECT c.oid, c.relname "
        "  FROM pg_foreign_table ft "
        "  JOIN pg_class c ON c.oid = ft.ftrelid";

    int ret = SPI_execute(sql, /*read_only=*/true, /*tcount=*/0);
    if (ret != SPI_OK_SELECT) {
        if (spi_owned) SPI_finish();
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("tfp_mot: SPI_execute failed in load_table_registry_from_catalog")));
    }

    int loaded = 0;
    for (uint32 i = 0; i < SPI_processed; ++i) {
        HeapTuple  tup  = SPI_tuptable->vals[i];
        bool       isnull = false;
        Datum      d;

        // Col 0: mirror_oid
        d = SPI_getbinval(tup, SPI_tuptable->tupdesc, 1, &isnull);
        if (isnull) continue;
        oid_t mirror_oid = DatumGetObjectId(d);

        // Col 1: relname
        d = SPI_getbinval(tup, SPI_tuptable->tupdesc, 2, &isnull);
        if (isnull) continue;
        // Use SPI_getvalue to get the text representation. Avoid
        // textout on the datum — name-type columns (cstring-style)
        // truncated to "ensor_data__mot_mirror" (missing the
        // leading 's') when textout was used; SPI_getvalue handles
        // the name->text conversion internally without the
        // first-byte skip.
        char* relname = SPI_getvalue(tup, SPI_tuptable->tupdesc, 2);
        if (relname == nullptr) continue;
        std::string relname_owned(relname);
        pfree(relname);

        // Read the source_oid option from ftoptions via syscache
        // (avoids the SPI detoast path that hits tuptoaster.cpp:156).
        DefElem* opt = GetForeignTableOptionByName(mirror_oid,
                                                  kMirrorFTOptionSource);
        if (opt == nullptr) {
            continue;   // not a tfp_mot mirror
        }
        char* source_oid_str = defGetString(opt);
        if (source_oid_str == nullptr) {
            continue;
        }
        char* endp = nullptr;
        unsigned long source_oid_ul = std::strtoul(source_oid_str, &endp, 10);
        if (endp == source_oid_str || source_oid_ul == 0) {
            continue;   // malformed ftoptions
        }
        oid_t source_oid = static_cast<oid_t>(source_oid_ul);

        MirrorRecord rec{};
        rec.source_oid = source_oid;
        rec.mirror_oid = mirror_oid;
        rec.state      = MirrorState::HOT;   // default; user can refresh
        std::strncpy(rec.mirror_name, relname_owned.c_str(),
                     sizeof(rec.mirror_name) - 1);
        rec.mirror_name[sizeof(rec.mirror_name) - 1] = '\0';
        reg->add_or_replace_record(rec);
        ++loaded;
    }

    if (spi_owned) SPI_finish();
    return loaded;
}

}  // namespace timeflux::mot
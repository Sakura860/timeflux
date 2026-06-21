// src/timeflux_mot_trigger_og.cpp
// F009 — production IMirrorBackend-style SPI TU for the M2 write-fanout.
//
//   This TU is the "OG" companion to timeflux_mot_mirror_manager.cpp's
//   pure-C++ shells. The shells (Task 5) look up three function pointers
//   (g_trigger_write_mirror_og / g_ensure_trigger_og / g_drop_trigger_og)
//   at call time and trampoline into the bodies defined here. The
//   function-pointer pattern keeps the .hpp postgres.h-free; this .cpp
//   pulls in SPI / syscache freely.
//
//   Three responsibilities live here:
//
//   1. SpiConnection — per-backend long-lived SPI connection (DML path
//      only; see below). Lazy open on first use; invalidated and
//      reopened on any SPI_execute error. One instance per backend
//      process via a thread_local singleton rooted in
//      MotEngine::instance().
//
//   2. mirror_manager_ensure_trigger_og / drop_trigger_og — per-call
//      SPI_connect_ext / SPI_finish (F006 pattern). These delegate to
//      the F008 PL/pgSQL helpers (`install_mirror_write_trigger` /
//      `uninstall_mirror_write_trigger`) via SPI_execute_with_args. The
//      PL/pgSQL helpers do their own pg_trigger pre-check + CREATE /
//      DROP TRIGGER with proper quoting, all inside PL/pgSQL's own SPI
//      context, which sidesteps the openGauss 7.x SPI cleanup bug at
//      mcxt.cpp:1492 (the bug fires when the C++ side does two
//      SPI_execute calls on one connection, even with per-call
//      connect/finish — empirically verified in the F009 follow-up
//      session; the PL/pgSQL delegation pattern is what avoids it).
//
//   3. mirror_manager_trigger_write_mirror_og — gate on HOT (NOT
//      has_mirror — RESYNC is excluded per S5), build the DML
//      (INSERT/UPDATE/DELETE) for the mirror using the source's
//      pg_attribute schema, SPI_execute over the cached SpiConnection.
//      Throws MirrorBackendError on failure. The DML body is currently
//      a stub (Task 7/9 will fill it in); when the DML body is added,
//      the long-lived SpiConnection may need to be revisited if the
//      same mcxt.cpp:1492 bug surfaces (DML is a single SPI_execute
//      per call, which is what the F006 pattern already exercises).
//
//   All three free functions are assigned to the function pointers
//   declared in src/timeflux_mot_mirror_manager.cpp at static-init
//   time (via the kSpiCacheKey-tagged globals below).
#include "timeflux_mot_engine.hpp"
#include "timeflux_mot_mirror_manager.hpp"
#include "timeflux_mot_mirror_backend.hpp"
#include "timeflux_mot_guc.hpp"
#include "timeflux_mot_types.hpp"

#include "postgres.h"
#include "fmgr.h"
#include "funcapi.h"
#include "executor/spi.h"
#include "utils/builtins.h"
#include "utils/elog.h"
#include "utils/lsyscache.h"
#include "utils/syscache.h"
#include "utils/memutils.h"
#include "catalog/pg_attribute.h"
#include "catalog/pg_class.h"
#include "catalog/pg_namespace.h"
#include "catalog/pg_trigger.h"
#include "catalog/pg_type.h"
#include "utils/rel.h"
#include "utils/rel_gs.h"
#include "access/heapam.h"
#include "access/htup.h"
#include "access/tupdesc.h"
#include "utils/snapmgr.h"

#include <cstdio>
#include <cstring>
#include <cstdarg>
#include <string>
#include <vector>
#include <exception>
#include <stdexcept>

namespace timeflux::mot {

// ---- SpiConnection ---------------------------------------------------
// Per-backend long-lived SPI connection. Lazy-open / reconnect-on-fail.
//
// The Spec-pinned key (kSpiCacheKey) is MotEngine::instance() — i.e.
// one connection per backend process. We use a static-local pointer
// inside this TU (file-scope) because the connection is a process
// singleton anyway; the MotEngine instance pointer is the sentinel
// value used by the open/close check (so the connection can be
// recreated if the engine is somehow reset, which is defensive
// overkill but cheap).

class SpiConnection {
public:
    SpiConnection() : open_(false) {}

    ~SpiConnection() { close(); }

    // Idempotent. Returns true if the connection is open after the
    // call (was already open OR was just opened). Returns false on
    // SPI_connect_ext failure (caller treats as backend error).
    //
    // openGauss's SPI_connect_ext takes (CommandDest, callback,
    // clientData, options) — use DestSPI + nullptr + nullptr +
    // SPI_OPT_NONATOMIC to match the F006 backend's call sites.
    bool ensure_open() {
        if (open_) return true;
        if (SPI_connect_ext(DestSPI, nullptr, nullptr, SPI_OPT_NONATOMIC)
            == SPI_OK_CONNECT) {
            open_ = true;
            return true;
        }
        return false;
    }

    // Force-close. Next ensure_open() reconnects. Used in error paths
    // so a stale / half-broken connection doesn't survive.
    void invalidate() {
        if (open_) {
            SPI_finish();
            open_ = false;
        }
    }

    bool is_open() const { return open_; }

    // Reconnect: invalidate() then ensure_open(). Used after a
    // MirrorBackendError from any call — the next call gets a fresh
    // connection.
    bool reconnect() {
        invalidate();
        return ensure_open();
    }

    void close() { invalidate(); }

private:
    bool open_;
};

// Per-backend singleton. thread_local so a multi-threaded backend
// (WLM parallel workers) gets one connection per thread, not a
// shared-and-contended one.
static thread_local SpiConnection* g_spi = nullptr;

SpiConnection* MotEngine::trigger_spi() {
    if (g_spi == nullptr) {
        g_spi = new SpiConnection();
    }
    return g_spi;
}

// ---- Internal helpers -----------------------------------------------
// Local equivalent of F006's throw_fdw_error. We use the same sqlstate
// (HV000 = ERRCODE_FDW_ERROR) so the F007 record_failure log path
// recognises the throw site. Kept in an anonymous namespace so it does
// not collide with the SpiMirrorBackend::throw_fdw_error symbol from
// timeflux_mot_mirror_manager_og.cpp (they have identical bodies
// because the MirrorBackendError struct has a fixed-size msg[] buffer
// and both call-sites are 1:1; consolidating is a future refactor).

namespace {

constexpr int kSqlstateFdwError = MAKE_SQLSTATE('H', 'V', '0', '0', '0');

[[noreturn]] void throw_fdw_error(const char* fmt, ...) {
    char buf[sizeof(MirrorBackendError::msg)];
    va_list ap;
    va_start(ap, fmt);
    std::vsnprintf(buf, sizeof(buf), fmt, ap);
    va_end(ap);
    MirrorBackendError err{kSqlstateFdwError, {}};
    std::strncpy(err.msg, buf, sizeof(err.msg) - 1);
    err.msg[sizeof(err.msg) - 1] = '\0';
    throw err;
}

// Build a MirrorBackendError from a borrowed C string. The
// err.msg[] is a fixed-size char buffer; we strncpy with explicit
// NUL termination. Used by the outer catch-all in the exported
// C functions to convert non-MirrorBackendError exceptions
// (std::bad_alloc, etc.) to the right type so the C entry's
// catch block can route them through ereport().
MirrorBackendError make_backend_error(int sqlstate, const char* what) {
    MirrorBackendError err{sqlstate, {}};
    if (what != nullptr) {
        std::strncpy(err.msg, what, sizeof(err.msg) - 1);
        err.msg[sizeof(err.msg) - 1] = '\0';
    } else {
        err.msg[0] = '\0';
    }
    return err;
}

// ---- Row-data deserialization (F020) ----------------------------------
// The PL/pgSQL wrapper serializes NEW/OLD with `convert_to(NEW::text,
// 'UTF8')`. The payload is the text representation of the source's
// composite type, e.g. "(1,v1)" or "(1,)" for a NULL second column.
// We deserialize via openGauss's `record_in` against the source's
// composite type OID, then `heap_deform_tuple` into a per-column
// Datum/nulls array suitable for SPI_execute_with_args.
//
// The Datum/nulls arrays are palloc'd in the caller's memory context
// (the SPI utility context opened by the per-call
// SPI_connect_ext/SPI_finish pattern in the DML body below). They
// are freed by SPI_finish() at the end of the call, so the caller
// does not need to pfree them individually.

struct RowData {
    Datum* values;
    bool*  nulls;
    size_t ncols;
};

// Convert a bool nulls array to the openGauss SPI bitmap: a string
// of length ncols where each byte is 'n' (null) or ' ' (not null).
// The returned pointer is palloc'd; SPI_finish cleans it up with
// the rest of the SPI utility context.
const char* build_null_bitmap(const bool* nulls, size_t ncols) {
    char* bm = static_cast<char*>(palloc(ncols + 1));
    for (size_t i = 0; i < ncols; ++i) {
        bm[i] = nulls[i] ? 'n' : ' ';
    }
    bm[ncols] = '\0';
    return bm;
}

RowData deserialize_row(const char* data, size_t len, oid_t source_oid,
                        const std::vector<ColumnDef>& cols) {
    if (data == nullptr || len == 0) {
        throw_fdw_error("trigger_write_mirror: empty row payload for source_oid=%u",
                        (unsigned)source_oid);
    }
    if (cols.empty()) {
        throw_fdw_error("trigger_write_mirror: no columns for source_oid=%u",
                        (unsigned)source_oid);
    }

    // 1. Resolve the source's composite type OID (the type of NEW/OLD
    //    in a row-level trigger on this source). The source's
    //    rowtype is the registered composite type, looked up via
    //    pg_type.typrelid.
    Oid row_type_oid = get_rel_type_id(source_oid);
    if (!OidIsValid(row_type_oid)) {
        throw_fdw_error("trigger_write_mirror: source_oid=%u has no composite type",
                        (unsigned)source_oid);
    }

    // 2. Resolve the composite type's input function OID. The
    //    record_in function is the standard input function for
    //    composite types in openGauss. We look it up via
    //    getTypeInputInfo (which uses syscache); for a composite
    //    type, typinput points to record_in (oid 2291 by default
    //    in openGauss, but we don't hardcode it).
    Oid typinput;
    Oid typioparam;
    getTypeInputInfo(row_type_oid, &typinput, &typioparam);
    if (!OidIsValid(typinput)) {
        throw_fdw_error("trigger_write_mirror: source_oid=%u has no input function for row type %u",
                        (unsigned)source_oid, (unsigned)row_type_oid);
    }

    // 3. Build a NUL-terminated text buffer (record_in requires a C string).
    //    The bytea payload is the UTF-8 bytes of record_out; we just
    //    borrow + append NUL. The C string is short-lived in this scope;
    //    it's not held past the record_in call.
    std::string text(data, len);

    // 4. Call the input function. OidInputFunctionCall takes
    //    (function_oid, str, typioparam, typmod). The typioparam is
    //    the type OID (used by record_in to disambiguate composite
    //    types during recursion). typmod is -1 (no typmod on the
    //    composite type itself).
    Datum record_datum = OidInputFunctionCall(typinput,
                                              const_cast<char*>(text.c_str()),
                                              /*typioparam=*/typioparam,
                                              /*typmod=*/-1);
    HeapTupleHeader ht = DatumGetHeapTupleHeader(record_datum);

    // 5. Build a TupleDesc matching cols. CreateTemplateTupleDesc
    //    allocates an empty desc; TupleDescInitEntry fills each slot.
    //    BlessTupleDesc finalizes the desc so it can be used by
    //    heap_deform_tuple. The typmod is per-column; we pass the
    //    source column's typmod.
    TupleDesc tupdesc = CreateTemplateTupleDesc(cols.size(), /*hasoid=*/false);
    for (size_t i = 0; i < cols.size(); ++i) {
        TupleDescInitEntry(tupdesc,
                           static_cast<AttrNumber>(i + 1),
                           cols[i].name,
                           cols[i].type_oid,
                           cols[i].typmod,
                           /*attdim=*/0);
    }
    BlessTupleDesc(tupdesc);

    // 6. Deform the HeapTupleHeader into per-column Datums + nulls.
    //    heap_deform_tuple takes a HeapTuple (which wraps a header
    //    with metadata). The record_in result is a bare header, so
    //    we wrap it in a stack-allocated HeapTupleData with the
    //    minimum fields populated. t_data points at the header
    //    (borrowed from record_in's returned datum); t_len is the
    //    total length of the composite tuple; t_self and
    //    t_tableOid are not used by heap_deform_tuple.
    HeapTupleData tup_data;
    tup_data.t_data = ht;
    tup_data.t_len  = VARSIZE(ht);
    ItemPointerSetInvalid(&tup_data.t_self);
    tup_data.t_tableOid = InvalidOid;
    HeapTuple tuple = &tup_data;
    RowData out;
    out.ncols = cols.size();
    out.values = static_cast<Datum*>(palloc(out.ncols * sizeof(Datum)));
    out.nulls  = static_cast<bool*>(palloc(out.ncols * sizeof(bool)));
    heap_deform_tuple(tuple, tupdesc, out.values, out.nulls);
    return out;
}

// ---- DML body (F020) --------------------------------------------------
// Replace the F009 TODO-MVP stub with actual INSERT/UPDATE/DELETE.
// SPI strategy: per-call SPI_connect_ext / SPI_finish (matches the
// ensure_trigger_og / drop_trigger_og pattern). We do NOT use the
// long-lived SpiConnection (eng.trigger_spi()) because two consecutive
// SPI_execute calls in the same connection corrupt openGauss's per-
// backend memory context (see header comment + the 2026-06-16 incident
// in f009_exception_safety_finding.md).
//
// Builds parameterized SQL with type-cast args, executes via
// SPI_execute_with_args. For UPDATE/DELETE, the WHERE clause uses
// ALL columns of OLD (v0.1: no PK introspection yet). This is
// correct (rows are uniquely identified by their full old values)
// but sub-optimal for tables with non-PK indexes; F020+ will add
// PK-aware WHERE once we have a syscache path to the PK columns.

// Fetch the source's column list from pg_attribute. Equivalent to
// SpiMirrorBackend::do_get_source_columns, but inlined here because
// the DML body is already inside an SPI context and we don't have
// direct access to MirrorManager::backend_ (private member). The
// caller is responsible for SPI_connect_ext first.
std::vector<ColumnDef> fetch_source_columns_spi(oid_t source_oid) {
    std::vector<ColumnDef> out;
    const char* sql =
        "SELECT attname::text, atttypid, atttypmod, attnotnull "
        "  FROM pg_attribute "
        " WHERE attrelid = $1 AND attnum > 0 AND NOT attisdropped "
        " ORDER BY attnum";
    Oid argtypes[1] = {OIDOID};
    Datum values[1] = {ObjectIdGetDatum(source_oid)};
    int ret = SPI_execute_with_args(sql, 1, argtypes, values,
                                    /*Nulls=*/nullptr, /*read_only=*/true,
                                    /*tcount=*/0,
                                    /*cursor_data=*/nullptr,
                                    /*parser=*/nullptr);
    if (ret != SPI_OK_SELECT) {
        throw_fdw_error("trigger_write_mirror: fetch_source_columns SPI returned %d for oid=%u",
                        ret, (unsigned)source_oid);
    }
    if (SPI_processed == 0) {
        return out;
    }
    out.reserve(SPI_processed);
    for (uint32 i = 0; i < SPI_processed; ++i) {
        HeapTuple  tup  = SPI_tuptable->vals[i];
        bool       isnull = false;
        Datum      d;
        d = SPI_getbinval(tup, SPI_tuptable->tupdesc, 1, &isnull);
        if (isnull) continue;
        // SPI_getvalue runs the column's typoutput function and
        // returns a palloc'd C string in the current SPI context
        // (safer than DirectFunctionCall1(textout, ...) because
        // it doesn't rely on the FmgrInfo cache being valid for
        // the duration of the call).
        char* name_cstr = SPI_getvalue(tup, SPI_tuptable->tupdesc, 1);
        if (name_cstr == nullptr) continue;
        std::string name_owned(name_cstr);
        // SPI_getvalue palloc'd the string in the SPI utility
        // context; SPI_finish reclaims.

        d = SPI_getbinval(tup, SPI_tuptable->tupdesc, 2, &isnull);
        if (isnull) continue;
        oid_t type_oid = DatumGetObjectId(d);

        d = SPI_getbinval(tup, SPI_tuptable->tupdesc, 3, &isnull);
        int32_t typmod = isnull ? -1 : DatumGetInt32(d);

        d = SPI_getbinval(tup, SPI_tuptable->tupdesc, 4, &isnull);
        bool    not_null = !isnull && DatumGetBool(d);

        ColumnDef c{};
        std::strncpy(c.name, name_owned.c_str(), sizeof(c.name) - 1);
        c.name[sizeof(c.name) - 1] = '\0';
        c.type_oid  = type_oid;
        c.typmod    = typmod;
        c.not_null  = not_null;
        out.push_back(c);
    }
    return out;
}

void do_trigger_insert(oid_t mirror_oid, oid_t source_oid,
                       const std::vector<ColumnDef>& cols,
                       const char* new_data, size_t new_len) {
    if (cols.empty()) {
        throw_fdw_error("trigger_write_mirror: no columns for source_oid=%u",
                        (unsigned)source_oid);
    }
    RowData row = deserialize_row(new_data, new_len, source_oid, cols);

    // Resolve the mirror's qualified name. mirror_oid is the OID of
    // the mirror foreign table; we get namespace + relname and
    // assemble "schema.table". quote_identifier on each part is
    // required to handle unusual identifiers (mixed case, keywords).
    Oid  nsp_oid  = get_rel_namespace(mirror_oid);
    char* nspname = get_namespace_name(nsp_oid);
    char* relname = get_rel_name(mirror_oid);
    if (nspname == nullptr || relname == nullptr) {
        if (nspname) pfree(nspname);
        if (relname) pfree(relname);
        throw_fdw_error("trigger_write_mirror: mirror_oid=%u not found in pg_class",
                        (unsigned)mirror_oid);
    }
    const char* qnsp = quote_identifier(nspname);
    const char* qrel = quote_identifier(relname);
    std::string mirror_qname = std::string(qnsp) + "." + std::string(qrel);
    pfree(nspname);
    pfree(relname);
    // qnsp / qrel are palloc'd in the SPI utility context; SPI_finish
    // will reclaim them, so do not pfree individually.

    // Build the parameterized SQL:
    //   INSERT INTO <mirror> ("col1", "col2") VALUES ($1::type1, $2::type2)
    std::string sql = "INSERT INTO " + mirror_qname + " (";
    for (size_t i = 0; i < cols.size(); ++i) {
        if (i > 0) sql += ", ";
        const char* qc = quote_identifier(cols[i].name);
        sql += qc;
        // qc palloc'd in SPI utility context; SPI_finish reclaims.
    }
    sql += ") VALUES (";
    for (size_t i = 0; i < cols.size(); ++i) {
        if (i > 0) sql += ", ";
        sql += "$";
        sql += std::to_string(i + 1);
        // Append a type cast for safety. format_type_with_typemod
        // returns the canonical SQL type name (e.g. "integer",
        // "character varying(64)"). The cast is necessary because
        // SPI_execute_with_args infers param types from the values'
        // storage layout; the source's column types match the
        // mirror's column types, but the explicit cast catches any
        // catalog skew at execution time.
        char* type_str = format_type_with_typemod(cols[i].type_oid, cols[i].typmod);
        sql += "::";
        sql += type_str;
        pfree(type_str);
    }
    sql += ")";

    // Helper runs inside the outer caller's SPI connection. We do
    // NOT call SPI_connect_ext / SPI_finish here — the caller owns
    // the connection lifecycle for the whole trigger_write_mirror
    // call.
    Oid* argtypes = static_cast<Oid*>(palloc(cols.size() * sizeof(Oid)));
    for (size_t i = 0; i < cols.size(); ++i) argtypes[i] = cols[i].type_oid;
    const char* nulls_bm = build_null_bitmap(row.nulls, cols.size());
    int ret = SPI_execute_with_args(sql.c_str(),
                                    static_cast<int>(cols.size()),
                                    argtypes,
                                    row.values,
                                    nulls_bm,
                                    /*read_only=*/false,
                                    /*tcount=*/0,
                                    /*cursor_data=*/nullptr,
                                    /*parser=*/nullptr);
    if (ret < 0) {
        throw_fdw_error("trigger_write_mirror: INSERT into %s failed (ret=%d)",
                        mirror_qname.c_str(), ret);
    }
    // SPI_execute_with_args for a non-SELECT command returns
    // SPI_OK_INSERT (or SPI_OK_UPDATE / SPI_OK_DELETE) on success,
    // or SPI_OK_UTILITY (4) for DDL — for plain DML it should be
    // SPI_OK_INSERT (= 2). ret >= 0 means the command ran.
}

void do_trigger_update(oid_t mirror_oid, oid_t source_oid,
                       const std::vector<ColumnDef>& cols,
                       const char* new_data, size_t new_len,
                       const char* old_data, size_t old_len) {
    if (cols.empty()) {
        throw_fdw_error("trigger_write_mirror: no columns for source_oid=%u",
                        (unsigned)source_oid);
    }
    RowData new_row = deserialize_row(new_data, new_len, source_oid, cols);
    RowData old_row = deserialize_row(old_data, old_len, source_oid, cols);

    Oid  nsp_oid  = get_rel_namespace(mirror_oid);
    char* nspname = get_namespace_name(nsp_oid);
    char* relname = get_rel_name(mirror_oid);
    if (nspname == nullptr || relname == nullptr) {
        if (nspname) pfree(nspname);
        if (relname) pfree(relname);
        throw_fdw_error("trigger_write_mirror: mirror_oid=%u not found in pg_class",
                        (unsigned)mirror_oid);
    }
    const char* qnsp = quote_identifier(nspname);
    const char* qrel = quote_identifier(relname);
    std::string mirror_qname = std::string(qnsp) + "." + std::string(qrel);
    pfree(nspname);
    pfree(relname);
    // qnsp / qrel are palloc'd in the SPI utility context; SPI_finish
    // will reclaim them, so do not pfree individually.

    // SET clause: every column = $i::type (use NEW values).
    // WHERE clause: every column = $N+i::type (use OLD values).
    // v0.1 uses ALL columns in WHERE for uniqueness; a future
    // release can switch to PK-only when we add PK introspection.
    const size_t n = cols.size();
    std::string sql = "UPDATE " + mirror_qname + " SET ";
    for (size_t i = 0; i < n; ++i) {
        if (i > 0) sql += ", ";
        const char* qc = quote_identifier(cols[i].name);
        sql += qc;
        sql += " = $";
        sql += std::to_string(i + 1);
        const char* type_str = format_type_with_typemod(cols[i].type_oid, cols[i].typmod);
        sql += "::";
        sql += type_str;
        // qc / type_str palloc'd in SPI utility context; SPI_finish reclaims.
    }
    sql += " WHERE ";
    for (size_t i = 0; i < n; ++i) {
        if (i > 0) sql += " AND ";
        const char* qc = quote_identifier(cols[i].name);
        sql += qc;
        sql += " = $";
        sql += std::to_string(n + i + 1);
        const char* type_str = format_type_with_typemod(cols[i].type_oid, cols[i].typmod);
        sql += "::";
        sql += type_str;
    }

    // Merge new + old values + nulls into a single arg array.
    Datum* all_values = static_cast<Datum*>(palloc(2 * n * sizeof(Datum)));
    bool*  all_nulls  = static_cast<bool*>(palloc(2 * n * sizeof(bool)));
    Oid*   argtypes   = static_cast<Oid*>(palloc(2 * n * sizeof(Oid)));
    for (size_t i = 0; i < n; ++i) {
        all_values[i]      = new_row.values[i];
        all_nulls[i]       = new_row.nulls[i];
        argtypes[i]        = cols[i].type_oid;
        all_values[n + i]  = old_row.values[i];
        all_nulls[n + i]   = old_row.nulls[i];
        argtypes[n + i]    = cols[i].type_oid;
    }

    int ret = SPI_execute_with_args(sql.c_str(),
                                    static_cast<int>(2 * n),
                                    argtypes,
                                    all_values,
                                    build_null_bitmap(all_nulls, 2 * n),
                                    /*read_only=*/false,
                                    /*tcount=*/0,
                                    /*cursor_data=*/nullptr,
                                    /*parser=*/nullptr);
    if (ret < 0) {
        throw_fdw_error("trigger_write_mirror: UPDATE on %s failed (ret=%d)",
                        mirror_qname.c_str(), ret);
    }
}

void do_trigger_delete(oid_t mirror_oid, oid_t source_oid,
                       const std::vector<ColumnDef>& cols,
                       const char* old_data, size_t old_len) {
    if (cols.empty()) {
        throw_fdw_error("trigger_write_mirror: no columns for source_oid=%u",
                        (unsigned)source_oid);
    }
    RowData old_row = deserialize_row(old_data, old_len, source_oid, cols);

    Oid  nsp_oid  = get_rel_namespace(mirror_oid);
    char* nspname = get_namespace_name(nsp_oid);
    char* relname = get_rel_name(mirror_oid);
    if (nspname == nullptr || relname == nullptr) {
        if (nspname) pfree(nspname);
        if (relname) pfree(relname);
        throw_fdw_error("trigger_write_mirror: mirror_oid=%u not found in pg_class",
                        (unsigned)mirror_oid);
    }
    const char* qnsp = quote_identifier(nspname);
    const char* qrel = quote_identifier(relname);
    std::string mirror_qname = std::string(qnsp) + "." + std::string(qrel);
    pfree(nspname);
    pfree(relname);
    // qnsp / qrel are palloc'd in the SPI utility context; SPI_finish
    // will reclaim them, so do not pfree individually.

    // WHERE clause: every column = $i::type (OLD values).
    const size_t n = cols.size();
    std::string sql = "DELETE FROM " + mirror_qname + " WHERE ";
    for (size_t i = 0; i < n; ++i) {
        if (i > 0) sql += " AND ";
        const char* qc = quote_identifier(cols[i].name);
        sql += qc;
        sql += " = $";
        sql += std::to_string(i + 1);
        const char* type_str = format_type_with_typemod(cols[i].type_oid, cols[i].typmod);
        sql += "::";
        sql += type_str;
        // qc / type_str palloc'd in SPI utility context; SPI_finish reclaims.
    }

    Oid* argtypes = static_cast<Oid*>(palloc(n * sizeof(Oid)));
    for (size_t i = 0; i < n; ++i) argtypes[i] = cols[i].type_oid;
    int ret = SPI_execute_with_args(sql.c_str(),
                                    static_cast<int>(n),
                                    argtypes,
                                    old_row.values,
                                    build_null_bitmap(old_row.nulls, n),
                                    /*read_only=*/false,
                                    /*tcount=*/0,
                                    /*cursor_data=*/nullptr,
                                    /*parser=*/nullptr);
    if (ret < 0) {
        throw_fdw_error("trigger_write_mirror: DELETE on %s failed (ret=%d)",
                        mirror_qname.c_str(), ret);
    }
}

// (resolve_source_qualified, build_trigger_name, trigger_exists were
//  here in earlier revisions but are no longer used — the DDL paths
//  now delegate to the F008 PL/pgSQL helpers via SPI_execute_with_args
//  to sidestep the openGauss 7.x SPI-cleanup bug at mcxt.cpp:1492.
 // The PL/pgSQL helpers do their own pg_trigger pre-check + CREATE /
 // DROP TRIGGER with proper quoting, all inside their own SPI
 // context, which is what avoids the bug.)

}  // namespace

// ---- Function pointer exports ----------------------------------------
// These are the OG-TU implementations of the shells in
// mirror_manager.cpp. The shells check for nullptr (defensive; unit
// tests don't link this TU) before calling.

extern "C" oid_t mirror_manager_trigger_write_mirror_og(
        MirrorManager* mm, oid_t source_oid, const char* tg_op,
        const char* new_data, size_t new_len,
        const char* old_data, size_t old_len) {
    // Outer catch-all: the C entry in trigger.cpp / sql.cpp only
    // catches MirrorBackendError. If THIS function lets any other
    // C++ exception escape (e.g. std::bad_alloc from a std::string
    // ctor, or a throw_fdw_error from a helper), the exception
    // escapes the .so, hits openGauss's backend code, and triggers
    // a memory context assertion (mcxt.cpp:1492) that crashes the
    // backend. Convert any non-MirrorBackendError exception into
    // one so the C entry's catch block can handle it cleanly.
    try {
        // Gating: shell already gated on state == HOT; the redundant
        // check here is defence-in-depth (S5). The mirror OID and name
        // come from TableRegistry via mm.
        if (mm->state_of(source_oid) != MirrorState::HOT) {
            return 0;  // no fanout for RESYNC / COLD / COOLDOWN
        }
        oid_t mirror_oid = mm->mirror_of(source_oid);
        if (mirror_oid == 0) {
            return 0;  // no mirror (race with demote)
        }

        // F020: actual DML body. Open a single per-call SPI
        // connection (avoids the long-lived SpiConnection pattern
        // that hits the 2026-06-16 mcxt.cpp:1492 corruption bug),
        // fetch the source's column list, then dispatch to the
        // INSERT/UPDATE/DELETE helper. SPI_finish cleans up the
        // per-call memory context (including the palloc'd values/
        // nulls arrays).
        bool spi_owned = false;
        if (SPI_connect_ext(DestSPI, nullptr, nullptr, SPI_OPT_NONATOMIC) != SPI_OK_CONNECT) {
            throw_fdw_error("trigger_write_mirror: SPI_connect failed for oid=%u",
                            (unsigned)source_oid);
        }
        spi_owned = true;
        try {
            std::vector<ColumnDef> cols = fetch_source_columns_spi(source_oid);
            if (cols.empty()) {
                throw_fdw_error("trigger_write_mirror: source_oid=%u has no columns",
                                (unsigned)source_oid);
            }

            // dispatch
            if (tg_op == nullptr) {
                throw_fdw_error("trigger_write_mirror: tg_op is NULL");
            }
            if (std::strcmp(tg_op, "INSERT") == 0) {
                if (new_data == nullptr || new_len == 0) {
                    throw_fdw_error("trigger_write_mirror: INSERT with empty NEW data");
                }
                do_trigger_insert(mirror_oid, source_oid, cols, new_data, new_len);
            } else if (std::strcmp(tg_op, "UPDATE") == 0) {
                if (new_data == nullptr || new_len == 0) {
                    throw_fdw_error("trigger_write_mirror: UPDATE with empty NEW data");
                }
                if (old_data == nullptr || old_len == 0) {
                    throw_fdw_error("trigger_write_mirror: UPDATE with empty OLD data");
                }
                do_trigger_update(mirror_oid, source_oid, cols,
                                  new_data, new_len, old_data, old_len);
            } else if (std::strcmp(tg_op, "DELETE") == 0) {
                if (old_data == nullptr || old_len == 0) {
                    throw_fdw_error("trigger_write_mirror: DELETE with empty OLD data");
                }
                do_trigger_delete(mirror_oid, source_oid, cols, old_data, old_len);
            } else {
                throw_fdw_error("trigger_write_mirror: unknown tg_op='%s'", tg_op);
            }
        } catch (...) {
            if (spi_owned) SPI_finish();
            throw;
        }
        if (spi_owned) SPI_finish();
        return mirror_oid;
    } catch (const MirrorBackendError&) {
        // Already the right type — let it propagate to the C entry.
        throw;
    } catch (const std::exception& e) {
        // Convert std::bad_alloc (string ctor), etc. to MirrorBackendError.
        throw make_backend_error(0, e.what());
    } catch (...) {
        throw MirrorBackendError{0, "unknown C++ exception in OG TU (trigger_write_mirror_og)"};
    }
}

extern "C" bool mirror_manager_ensure_trigger_og(MirrorManager* /*mm*/,
                                                  oid_t source_oid) {
    // Outer catch-all: the C entry in trigger.cpp / sql.cpp only
    // catches MirrorBackendError. Convert any non-MirrorBackendError
    // exception (e.g. std::bad_alloc from a std::string ctor inside
    // build_trigger_name / std::string ctor inside the DDL build, or
    // any other unexpected throw) to MirrorBackendError so the C
    // entry's catch block handles it cleanly. Without this, an
    // exception escaping the .so crashes the openGauss backend via
    // a memory context assertion (mcxt.cpp:1492).
    try {
        // Implementation: per-call SPI_connect_ext / SPI_finish (F006
        // pattern). We do NOT use the long-lived SpiConnection here
        // because two SPI_execute calls on one connection hit
        // openGauss 7.x's SPI cleanup assertion at mcxt.cpp:1492.
        // We delegate to the F008 PL/pgSQL helper via
        // SPI_execute_with_args; the helper handles pg_trigger pre-
        // check + CREATE TRIGGER in PL/pgSQL's own SPI context (which
        // sidesteps the bug). The DML path keeps the long-lived
        // SpiConnection and is addressed in a separate F009 follow-up.
        bool spi_connected = false;
        try {
            if (SPI_connect_ext(DestSPI, nullptr, nullptr, SPI_OPT_NONATOMIC)
                != SPI_OK_CONNECT) {
                throw_fdw_error("ensure_trigger: SPI_connect failed for oid=%u",
                                (unsigned)source_oid);
            }
            spi_connected = true;

            // Delegate to the F008 PL/pgSQL helper. Pass the OID as
            // a parameterised arg so regclass resolution happens in
            // the helper's SPI context (which is safe across SPI
            // cleanup). The helper does its own pg_trigger pre-check
            // + CREATE TRIGGER with proper quoting; we only need to
            // call it and check the return code.
            const char* sql =
                "SELECT tfp_mot.install_mirror_write_trigger($1::oid::regclass)";
            Oid argtypes[1] = {OIDOID};
            Datum values[1]  = {ObjectIdGetDatum(source_oid)};
            int ret = SPI_execute_with_args(sql, /*nargs=*/1, argtypes, values,
                                            /*Nulls=*/nullptr,
                                            /*read_only=*/false,
                                            /*tcount=*/0,
                                            /*cursor_data=*/nullptr,
                                            /*parser=*/nullptr);
            if (ret != SPI_OK_SELECT) {
                throw_fdw_error("ensure_trigger: SPI_execute_with_args "
                                "returned %d for oid=%u",
                                ret, (unsigned)source_oid);
            }
            SPI_finish();
            spi_connected = false;
            return true;
        } catch (...) {
            if (spi_connected) {
                SPI_finish();
            }
            throw;
        }
    } catch (const MirrorBackendError&) {
        throw;
    } catch (const std::exception& e) {
        throw make_backend_error(0, e.what());
    } catch (...) {
        throw MirrorBackendError{0, "unknown C++ exception in OG TU (ensure_trigger_og)"};
    }
}

extern "C" bool mirror_manager_drop_trigger_og(MirrorManager* /*mm*/,
                                                oid_t source_oid) {
    // Outer catch-all: see mirror_manager_ensure_trigger_og for the
    // rationale. Without this, a std::bad_alloc (or any non-
    // MirrorBackendError exception) escaping the .so would crash
    // the openGauss backend via mcxt.cpp:1492.
    try {
        // SPI strategy: per-call SPI_connect_ext / SPI_finish (F006
        // pattern). Delegate to the F008 PL/pgSQL helper via
        // SPI_execute_with_args; the helper handles pg_trigger pre-
        // check + DROP TRIGGER in its own SPI context (sidesteps the
        // mcxt.cpp:1492 bug). The DML path keeps the long-lived
        // SpiConnection and is addressed in a separate F009 follow-up.
        bool spi_connected = false;
        try {
            if (SPI_connect_ext(DestSPI, nullptr, nullptr, SPI_OPT_NONATOMIC)
                != SPI_OK_CONNECT) {
                throw_fdw_error("drop_trigger: SPI_connect failed for oid=%u",
                                (unsigned)source_oid);
            }
            spi_connected = true;

            const char* sql =
                "SELECT tfp_mot.uninstall_mirror_write_trigger($1::oid::regclass)";
            Oid argtypes[1] = {OIDOID};
            Datum values[1]  = {ObjectIdGetDatum(source_oid)};
            int ret = SPI_execute_with_args(sql, /*nargs=*/1, argtypes, values,
                                            /*Nulls=*/nullptr,
                                            /*read_only=*/false,
                                            /*tcount=*/0,
                                            /*cursor_data=*/nullptr,
                                            /*parser=*/nullptr);
            if (ret != SPI_OK_SELECT) {
                throw_fdw_error("drop_trigger: SPI_execute_with_args "
                                "returned %d for oid=%u",
                                ret, (unsigned)source_oid);
            }
            SPI_finish();
            spi_connected = false;
            return true;
        } catch (...) {
            if (spi_connected) {
                SPI_finish();
            }
            throw;
        }
    } catch (const MirrorBackendError&) {
        throw;
    } catch (const std::exception& e) {
        throw make_backend_error(0, e.what());
    } catch (...) {
        throw MirrorBackendError{0, "unknown C++ exception in OG TU (drop_trigger_og)"};
    }
}

// ---- Function pointer initialisation (runtime) -----------------------
// The function pointers are default-initialised to nullptr in
// src/timeflux_mot_mirror_manager.cpp. This constructor function
// runs at .so-load time and assigns the real implementations.
// The pattern (default-nullptr + runtime assignment) lets the
// unit-test build (which doesn't link this TU) link cleanly while
// still letting the shells work in production.
extern "C" oid_t (*g_trigger_write_mirror_og)(
    MirrorManager*, oid_t, const char*,
    const char*, size_t, const char*, size_t);
extern "C" bool (*g_ensure_trigger_og)(MirrorManager*, oid_t);
extern "C" bool (*g_drop_trigger_og)(MirrorManager*, oid_t);

__attribute__((constructor))
static void init_trigger_og_globals() {
    g_trigger_write_mirror_og = &mirror_manager_trigger_write_mirror_og;
    g_ensure_trigger_og        = &mirror_manager_ensure_trigger_og;
    g_drop_trigger_og          = &mirror_manager_drop_trigger_og;
}

}  // namespace timeflux::mot

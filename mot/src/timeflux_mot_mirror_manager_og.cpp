// src/timeflux_mot_mirror_manager_og.cpp
// Production IMirrorBackend implementation (SpiMirrorBackend).
//
//   Every method runs SPI to talk to the openGauss catalog. The class is
//   only used in the production .so (it pulls in postgres.h via the .cpp
//   root). Unit tests use FakeMirrorBackend (test/unit/fake_mirror_backend.hpp)
//   and never instantiate this class.
//
//   F006 (this feature) implements all four methods. F007's MirrorManager
//   takes an IMirrorBackend* and calls these methods from inside the
//   state machine. F009's trigger write-fanout reuses the same backend
//   instance to look up mirror OIDs.
//
//   Spec references:
//     - M1 spec §SPI 细节 — the build_create_sql algorithm
//     - M1 spec §Spec-pinned constants — kMirrorFTOptionSource,
//       kSavepointName (used below)
//     - F005 follow-up memory — the 4 static_asserts at the top of this
//       file (compile-time guard against IMirrorBackend signature drift)
#include "timeflux_mot_mirror_backend.hpp"
#include "timeflux_mot_types.hpp"
#include "timeflux_mot_guc.hpp"
#include "timeflux_mot_engine.hpp"

#include "postgres.h"
#include "fmgr.h"
#include "funcapi.h"
#include "executor/spi.h"
#include "utils/builtins.h"
#include "utils/elog.h"
#include "utils/lsyscache.h"
#include "utils/syscache.h"
#include "catalog/pg_attribute.h"
#include "catalog/pg_class.h"
#include "catalog/pg_foreign_table.h"
#include "catalog/pg_type.h"
#include "nodes/parsenodes.h"
#include "access/heapam.h"
#include "access/htup.h"
#include "utils/rel.h"
#include "utils/array.h"
#include "utils/snapmgr.h"
#include "foreign/foreign.h"

#include <cstdio>
#include <cstring>
#include <string>
#include <vector>
#include <type_traits>

// ---- Compile-time signature asserts (F005 follow-up) -------------------
// These four lines catch any accidental signature change in IMirrorBackend
// before it reaches runtime. If you ever modify the IMirrorBackend header,
// update the corresponding type-list literal below — the build will fail
// at this line until the two are in sync.

namespace timeflux::mot {
namespace {

static_assert(std::is_same<
    decltype(&IMirrorBackend::create_mirror),
    oid_t (IMirrorBackend::*)(oid_t, const char*, const char*)>::value,
    "IMirrorBackend::create_mirror signature drift");

static_assert(std::is_same<
    decltype(&IMirrorBackend::drop_mirror),
    void (IMirrorBackend::*)(oid_t)>::value,
    "IMirrorBackend::drop_mirror signature drift");

static_assert(std::is_same<
    decltype(&IMirrorBackend::resync_mirror),
    oid_t (IMirrorBackend::*)(oid_t, oid_t)>::value,
    "IMirrorBackend::resync_mirror signature drift");

// std::vector<ColumnDef> as a template-argument-list nested inside
// std::is_same<...> parses cleanly only if the inner <...> is
// parenthesised — the comma between ColumnDef and the outer comma
// otherwise splits the outer template-argument-list. Wrap in a typedef.
using GetSourceColumnsSig = std::vector<ColumnDef> (IMirrorBackend::*)(oid_t);
static_assert(std::is_same<
    decltype(&IMirrorBackend::get_source_columns),
    GetSourceColumnsSig>::value,
    "IMirrorBackend::get_source_columns signature drift");

// ---- ColumnDef factory (F005 follow-up helper) -------------------------
// SpiMirrorBackend::get_source_columns() needs to populate a ColumnDef
// from a pg_attribute row + its typname. F005 left ColumnDef a POD; this
// private helper gives SpiMirrorBackend a one-liner to build one, the
// same role mkcol() plays in test_fake_backend.cpp.

ColumnDef make_column(const char* name, oid_t type_oid, int32_t typmod,
                      bool not_null) {
    ColumnDef c{};
    std::strncpy(c.name, name, sizeof(c.name) - 1);
    c.name[sizeof(c.name) - 1] = '\0';
    c.type_oid = type_oid;
    c.typmod   = typmod;
    c.not_null = not_null;
    return c;
}

// ---- SPI helpers (F006 internal) --------------------------------------
// Throw a MirrorBackendError tagged with the PG_ERRCODE_FDW_ERROR sqlstate
// (= 'HV000' as int). MirrorManager::record_failure (F007) catches and
// logs these; any other exception is a backend bug and crashes the
// manager (per the IMirrorBackend docblock).
//
// OpenGauss sqlstate codes are 5-character ASCII encoded as int (the PG
// convention: 5 chars in the lower 30 bits, high bits unused). For
// simplicity we encode the 4-character ERRCODE_FDW_ERROR ("HV00") plus
// a 5th zero byte — the MirrorManager only reads it for logging; the
// sqlstate literal here is a stable, recognizable constant for the
// MirrorRecord.last_errcode field.
// Encode 'H','V','0','0','0' via openGauss's MAKE_SQLSTATE (utils/elog.h).
// Each PGSIXBIT(c) packs an ASCII char into 6 bits, and the 5-char sqlstate
// fits in the low 30 bits of an int. The previous hand-rolled literal
// 0x0056'4856'3030 overflowed int and produced a -Woverflow warning.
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

// Build the CREATE FOREIGN TABLE SQL for a mirror. Format:
//
//   CREATE FOREIGN TABLE <schema>.<source_table><suffix> (
//     <col1> <type1>,
//     <col2> <type2>,
//     ...
//   ) SERVER <server_name>
//     OPTIONS (mot_mirror_source '<source_oid>')
//
// NOT NULL is intentionally stripped (M1 spec §SPI 细节 "注意") to avoid
// schema-drift complexity when the source adds NOT NULL later. guc_mirror_*
// GUCs are NOT consulted here — the IMirrorBackend's caller is expected
// to pass a fully-resolved mirror_name and server_name. The suffix is
// taken from the guc_mirror_name_suffix inline.
//
// DEFERRED: guc_mirror_index_strategy (0=copy / 1=minimal PK only /
// 2=none) is NOT consulted in F006. The current SQL omits all INDEX
// clauses — equivalent to strategy=2=none. M1 spec §SPI 细节 calls for
// "按 guc_mirror_index_strategy 加索引", but the F006 file_fdw-backed
// integration test (Task 9) doesn't have indexes available, and the
// production mot_fdw is not installed in this env, so emitting INDEX
// DDL here would be untestable in F006. F007's MirrorManager will own
// the index-strategy decision: it will either pre-resolve the index
// list and pass it through a new IMirrorBackend method, or do the
// CREATE INDEX step itself after create_mirror returns.
std::string build_create_sql(oid_t source_oid, const char* mirror_name,
                              const char* server_name,
                              const std::vector<ColumnDef>& cols) {
    // Resolve the source's qualified name. mirror_name passed in is the
    // source's qualified name (per the F005 contract: backend is responsible
    // for any suffix-appending). If guc_mirror_namespace is set, use it as
    // the schema; otherwise keep the source's schema.
    char* source_schema = get_namespace_name(get_rel_namespace(source_oid));
    if (source_schema == nullptr) {
        throw_fdw_error("create_mirror: source_oid=%u has no namespace",
                        (unsigned)source_oid);
    }
    const char* schema = (guc_mirror_namespace != nullptr && guc_mirror_namespace[0] != '\0')
                          ? guc_mirror_namespace
                          : source_schema;
    const char* suffix = (guc_mirror_name_suffix != nullptr) ? guc_mirror_name_suffix : "";

    // Compose the unqualified mirror relname: <mirror_name_base><suffix>.
    // mirror_name looks like "schema.table" — split on the last dot to get
    // the unqualified base. If there's no dot, treat the whole thing as
    // the base.
    std::string mn(mirror_name);
    auto last_dot = mn.rfind('.');
    std::string base = (last_dot == std::string::npos) ? mn : mn.substr(last_dot + 1);
    std::string qualified = std::string(schema) + "." + base + suffix;

    // Column list. format_type_be returns the canonical SQL name (e.g.
    // "integer", "character varying(64)"). The mirror's columns drop
    // NOT NULL per spec — see header comment.
    std::string cols_sql;
    for (size_t i = 0; i < cols.size(); ++i) {
        if (i > 0) cols_sql += ", ";
        char* type_name = format_type_with_typemod(cols[i].type_oid, cols[i].typmod);
        cols_sql += std::string(cols[i].name) + " " + std::string(type_name);
        pfree(type_name);
    }

    // OID literal for the OPTIONS key — must be a SQL integer, but
    // mot_mirror_source wants a string for round-tripping. Use
    // quote_literal_cstring to handle edge cases.
    char oid_str[32];
    std::snprintf(oid_str, sizeof(oid_str), "%u", (unsigned)source_oid);

    std::string sql = "CREATE FOREIGN TABLE " + qualified + " ("
                      + cols_sql
                      + ") SERVER " + std::string(server_name)
                      + " OPTIONS (" + kMirrorFTOptionSource + " '"
                      + oid_str + "')";

    pfree(source_schema);
    return sql;
}

}  // namespace

// ---- SpiMirrorBackend method definitions ----------------------------
// Bodies are kept in this TU (rather than split into a separate .cpp)
// so the four static_asserts above and the vtable signatures stay in
// the same translation unit; the link is through the vtable on first
// use of the class.

oid_t SpiMirrorBackend::create_mirror(oid_t source_oid, const char* mirror_name,
                                       const char* server_name) {
    // SPI strategy: handle both normal-SQL and event-trigger contexts.
    // In event-trigger context, SPI_connect returns SPI_ERROR_CONNECT
    // because the PL/pgSQL wrapper already has SPI open. We then use
    // the EXISTING connection (don't close it at the end).
    bool spi_owned = false;
    if (SPI_connect_ext(DestSPI, nullptr, nullptr, SPI_OPT_NONATOMIC) == SPI_OK_CONNECT) {
        spi_owned = true;
    }
    // (No else: fall through with spi_owned=false. The existing SPI
    // context will be used for subsequent SPI_execute calls.)

    // 1. Read source columns. We deliberately call do_get_source_columns
    // (the SPI-lifecycle-free helper) instead of get_source_columns here,
    // because we're already inside an SPI connection. Nested
    // SPI_connect_ext calls fail with SPI_ERROR_CONNECT in openGauss when
    // _curid != _connected (the per-backend protocol counter). The public
    // get_source_columns() still does its own connect/finish for callers
    // that don't have an outer SPI connection.
    std::vector<ColumnDef> cols = do_get_source_columns(source_oid);
    if (cols.empty()) {
        if (spi_owned) SPI_finish();
        throw_fdw_error("create_mirror: source_oid=%u has no columns (unknown source?)",
                        (unsigned)source_oid);
    }

    // 2. Build + execute CREATE FOREIGN TABLE.
    std::string sql = build_create_sql(source_oid, mirror_name, server_name, cols);
    int ret = SPI_execute(sql.c_str(), /*read_only=*/false, /*tcount=*/0);
    if (ret < 0) {
        if (spi_owned) SPI_finish();
        throw_fdw_error("create_mirror: SPI_execute returned %d (sql=%s)",
                        ret, sql.c_str());
    }
    // SPI_execute on a utility command returns SPI_OK_UTILITY (=4) on
    // success; we don't strictly check the constant — anything < 0 is an
    // error and anything else means the command ran.

    // 3. Resolve the new mirror OID. Parse mirror_name to get the unqualified
    // relname, then look up by namespace + relname.
    std::string mn(mirror_name);
    auto last_dot = mn.rfind('.');
    std::string base = (last_dot == std::string::npos) ? mn : mn.substr(last_dot + 1);
    std::string suffix = (guc_mirror_name_suffix != nullptr) ? guc_mirror_name_suffix : "";
    std::string final_relname = base + suffix;
    Oid nsp_oid = (guc_mirror_namespace != nullptr && guc_mirror_namespace[0] != '\0')
                    ? get_namespace_oid(guc_mirror_namespace, /*missing_ok=*/false)
                    : get_rel_namespace(source_oid);
    oid_t mirror_oid = get_relname_relid(final_relname.c_str(), nsp_oid);
    if (mirror_oid == InvalidOid) {
        if (spi_owned) SPI_finish();
        throw_fdw_error("create_mirror: created table not found in pg_class "
                        "(relname=%s, nsp=%u)", final_relname.c_str(), (unsigned)nsp_oid);
    }

    if (spi_owned) SPI_finish();
    return mirror_oid;
}

void SpiMirrorBackend::drop_mirror(oid_t mirror_oid) {
    // SPI DROP FOREIGN TABLE IF EXISTS semantics — a missing mirror is
    // not an error. The IMirrorBackend contract (F005) requires idempotent
    // drop so F007's unregister_source path is safe to call on a
    // half-initialized state.
    if (mirror_oid == InvalidOid) return;

    // Resolve the mirror's qualified name from its OID so we don't depend
    // on the caller passing it. get_rel_name + get_namespace_name.
    char* relname = get_rel_name(mirror_oid);
    if (relname == nullptr) {
        // OID is invalid (already dropped by another path). Idempotent.
        return;
    }
    Oid  nsp_oid  = get_rel_namespace(mirror_oid);
    char* nspname = get_namespace_name(nsp_oid);
    if (nspname == nullptr) {
        pfree(relname);
        return;
    }
    std::string sql = "DROP FOREIGN TABLE IF EXISTS "
                      + std::string(nspname) + "." + std::string(relname);

    // SPI strategy: see create_mirror's comment. In event-trigger
    // context, SPI_connect returns SPI_ERROR_CONNECT; we use the
    // existing connection and skip SPI_finish.
    bool spi_owned = false;
    if (SPI_connect_ext(DestSPI, nullptr, nullptr, SPI_OPT_NONATOMIC) == SPI_OK_CONNECT) {
        spi_owned = true;
    }
    int ret = SPI_execute(sql.c_str(), /*read_only=*/false, /*tcount=*/0);
    pfree(relname);
    pfree(nspname);
    if (spi_owned) SPI_finish();
    if (ret < 0) {
        throw_fdw_error("drop_mirror: SPI_execute returned %d (sql=%s)",
                        ret, sql.c_str());
    }
}

oid_t SpiMirrorBackend::resync_mirror(oid_t source_oid, oid_t old_mirror_oid) {
    // DROP + CREATE without SAVEPOINT protection.
    //
    // The F006 spec called for a SAVEPOINT-protected resync ("SAVEPOINT
    // mot_resync" before the DROP+CREATE, "ROLLBACK TO SAVEPOINT" on
    // CREATE failure) so a resync failure wouldn't lose the prior HOT
    // mirror. In practice this DOES NOT WORK in openGauss:
    //   - SPI_execute("SAVEPOINT ...") returns < 0 with
    //     "cannot call transaction statements in EXECUTE IMMEDIATE"
    //     when called from inside an event trigger (or any other
    //     context that's already in an implicit SPI transaction).
    //   - PL/pgSQL's `EXECUTE 'SAVEPOINT ...'` fails with the same
    //     error (verified 2026-06-16).
    //   - The event trigger ddl_command_end path (F012's main call
    //     site) is exactly the kind of "already in a transaction"
    //     context where SAVEPOINT is rejected.
    //
    // F012 fallback: skip the SAVEPOINT entirely. The resync is no
    // longer atomic, but the failure mode is acceptable:
    //   - DROP old mirror: succeeds (or no-op if old_mirror_oid is 0)
    //   - CREATE new mirror: may fail (e.g. FDW unavailable)
    //   - On failure: log + return 0. The outer MirrorManager
    //     state machine marks the source COOLDOWN. The next
    //     successful resync (after a DBA fixes the FDW) will
    //     CREATE a new mirror from scratch.
    //
    // The downside: a failed CREATE leaves the source with no mirror
    // at all (vs. the SAVEPOINT path which would preserve the old one).
    // This is a known limitation of v0.1; a future F014+ release can
    // implement a proper atomic resync using pg_class rename swap.
    //
    // SPI strategy in event-trigger context: when called from an
    // event trigger, SPI_connect_ext returns SPI_ERROR_CONNECT (the
    // PL/pgSQL event trigger wrapper already has SPI open). In that
    // case we use the EXISTING SPI connection (don't bail) and skip
    // the SPI_finish at the end (closing the PL/pgSQL wrapper's
    // connection would be catastrophic). When called from a normal
    // SQL function (refresh_cache, tick), SPI_connect succeeds and
    // we get a fresh connection that we must close.
    bool spi_owned = false;
    if (SPI_connect_ext(DestSPI, nullptr, nullptr, SPI_OPT_NONATOMIC) != SPI_OK_CONNECT) {
        spi_owned = false;
    } else {
        spi_owned = true;
    }

    // 1. Look up the old mirror's name (we need it to drop + recreate).
    char* old_name = (old_mirror_oid != InvalidOid) ? get_rel_name(old_mirror_oid)
                                                     : nullptr;
    if (old_mirror_oid != InvalidOid && old_name == nullptr) {
        // Old mirror was dropped out-of-band; nothing to resync over.
        if (spi_owned) SPI_finish();
        return 0;
    }

    // 1b. F022b: Look up the server_name from pg_foreign_table BEFORE
    // the drop. After DROP, the pg_foreign_table row is gone, so we
    // can't recover the server name.
    //
    // We use SPI_execute to query pg_foreign_table + pg_foreign_server
    // rather than the FOREIGNTABLEREL syscache. The syscache
    // (SearchSysCache1 on FOREIGNTABLEREL) crashes in this codebase's
    // openGauss LSC (local-syscache) infrastructure for unknown
    // reasons — the LSC cc_tupdesc is NULL at the call site, causing
    // a SIGSEGV inside heap_getattr. SPI is safer because we already
    // have a connection open (the resync_mirror outer wrapper did
    // SPI_connect_ext above).
    //
    // (The F006 implementation had a REVISIT-LEFT comment at this
    // exact spot noting the structural bug; F022b fixes it. The fix
    // is necessary for the deferred-resync path (F022b's tick()
    // context) to actually succeed.)
    char* server_name = nullptr;
    char* mirror_name_for_create = nullptr;
    if (old_mirror_oid != InvalidOid) {
        // Look up server OID from pg_foreign_table.
        char oid_str[32];
        std::snprintf(oid_str, sizeof(oid_str), "%u", (unsigned)old_mirror_oid);
        std::string ft_query = "SELECT ftserver FROM pg_foreign_table WHERE ftrelid = "
                              + std::string(oid_str);
        int ft_ret = SPI_execute(ft_query.c_str(), /*read_only=*/true, /*tcount=*/1);
        if (ft_ret == SPI_OK_SELECT && SPI_processed > 0) {
            bool isnull = false;
            Datum ftserver_d = SPI_getbinval(SPI_tuptable->vals[0],
                                              SPI_tuptable->tupdesc, 1, &isnull);
            if (!isnull) {
                Oid ftserver_oid = DatumGetObjectId(ftserver_d);
                if (ftserver_oid != InvalidOid) {
                    // Look up server name from pg_foreign_server. Use
                    // SPI_getvalue (not textout on the datum) to avoid
                    // the name-type-vs-text-type confusion that
                    // truncates the first byte of "mot_server" to
                    // "ot_server".
                    char srv_oid_str[32];
                    std::snprintf(srv_oid_str, sizeof(srv_oid_str), "%u",
                                  (unsigned)ftserver_oid);
                    std::string srv_query = "SELECT srvname FROM pg_foreign_server WHERE oid = "
                                          + std::string(srv_oid_str);
                    int srv_ret = SPI_execute(srv_query.c_str(),
                                              /*read_only=*/true, /*tcount=*/1);
                    if (srv_ret == SPI_OK_SELECT && SPI_processed > 0) {
                        char* sname_c = SPI_getvalue(SPI_tuptable->vals[0],
                                                     SPI_tuptable->tupdesc, 1);
                        if (sname_c != nullptr) {
                            server_name = strdup(sname_c);
                            pfree(sname_c);
                        }
                    }
                }
            }
        }
        // Compose the qualified mirror_name for create_mirror:
        //   <schema>.<unqualified_relname>
        Oid  old_nsp = get_rel_namespace(old_mirror_oid);
        char* old_nspname = get_namespace_name(old_nsp);
        if (old_nspname != nullptr && old_name != nullptr) {
            std::string qname = std::string(old_nspname) + "." + std::string(old_name);
            mirror_name_for_create = strdup(qname.c_str());
            pfree(old_nspname);
        }
    }

    // 2. Drop the old mirror (idempotent — DROP IF EXISTS).
    if (old_name != nullptr) {
        Oid  nsp = get_rel_namespace(old_mirror_oid);
        char* nspname = get_namespace_name(nsp);
        if (nspname != nullptr) {
            std::string drop_sql = "DROP FOREIGN TABLE IF EXISTS "
                                   + std::string(nspname) + "." + std::string(old_name);
            SPI_execute(drop_sql.c_str(), false, 0);
            pfree(nspname);
        }
        pfree(old_name);
    }

    // 3. CREATE the new mirror. Re-use create_mirror's path: rebuild SQL
    // from the source's current schema + execute.
    std::vector<ColumnDef> cols = get_source_columns(source_oid);
    if (cols.empty()) {
        // Source schema gone — return 0 (no ROLLBACK needed;
        // SAVEPOINT was removed in 2026-06-16 cleanup).
        if (server_name)        free(server_name);
        if (mirror_name_for_create) free(mirror_name_for_create);
        if (spi_owned) SPI_finish();
        return 0;
    }

    // F022b: build the qualified mirror_name + server_name from the
    // values recovered in step 1b (BEFORE the drop). The old mirror's
    // pg_foreign_table row + the ftserver's pg_foreign_server row are
    // now gone, so this is the only way to get them. We need:
    //   - mirror_name: qualified name (e.g. "public.sensor_data__mot_mirror")
    //   - server_name: FDW server (e.g. "mot_server")
    //   - source columns: rebuilt from the source's current schema.
    //
    // Reuse build_create_sql (the same helper create_mirror uses) to
    // compose the SQL, then SPI_execute it.
    if (old_mirror_oid == InvalidOid || server_name == nullptr
            || mirror_name_for_create == nullptr) {
        // No prior mirror OR we couldn't recover the server/mirror
        // names — cannot create a new one with the right metadata.
        if (server_name)        free(server_name);
        if (mirror_name_for_create) free(mirror_name_for_create);
        if (spi_owned) SPI_finish();
        return 0;
    }

    // build_create_sql takes the SOURCE's qualified name as
    // mirror_name and appends the configured suffix. Pass the
    // SOURCE's qualified name (not the old mirror's) so the new
    // mirror uses the same naming convention as create_mirror.
    char* src_schema_for_create = get_namespace_name(get_rel_namespace(source_oid));
    char* src_rel_for_create    = get_rel_name(source_oid);
    std::string src_qualified_for_create;
    if (src_schema_for_create != nullptr && src_rel_for_create != nullptr) {
        src_qualified_for_create = std::string(src_schema_for_create) + "."
                                  + std::string(src_rel_for_create);
    }
    if (src_qualified_for_create.empty()) {
        if (src_schema_for_create) pfree(src_schema_for_create);
        if (src_rel_for_create)    pfree(src_rel_for_create);
        free(server_name);
        free(mirror_name_for_create);
        if (spi_owned) SPI_finish();
        return false;
    }

    std::string create_sql = build_create_sql(source_oid,
                                              src_qualified_for_create.c_str(),
                                              server_name, cols);
    int create_ret = SPI_execute(create_sql.c_str(),
                                 /*read_only=*/false, /*tcount=*/0);
    pfree(src_schema_for_create);
    pfree(src_rel_for_create);
    free(server_name);
    free(mirror_name_for_create);

    if (create_ret < 0) {
        if (spi_owned) SPI_finish();
        return 0;
    }

    // 4. Resolve and return the new mirror OID. The mirror was created
    //    as <source_schema>.<source_relname><suffix>.
    std::string base(src_qualified_for_create);
    auto last_dot = base.rfind('.');
    std::string unqualified_base = (last_dot == std::string::npos) ? base : base.substr(last_dot + 1);
    std::string suffix = (guc_mirror_name_suffix != nullptr) ? guc_mirror_name_suffix : "";
    std::string final_relname = unqualified_base + suffix;
    Oid nsp_oid = (guc_mirror_namespace != nullptr && guc_mirror_namespace[0] != '\0')
                    ? get_namespace_oid(guc_mirror_namespace, /*missing_ok=*/false)
                    : get_rel_namespace(source_oid);
    oid_t new_mirror_oid = get_relname_relid(final_relname.c_str(), nsp_oid);
    if (new_mirror_oid == InvalidOid) {
        if (spi_owned) SPI_finish();
        return 0;
    }

    if (spi_owned) SPI_finish();
    return new_mirror_oid;
}

std::vector<ColumnDef> SpiMirrorBackend::get_source_columns(oid_t source_oid) {
    // SPI is per-backend connection state. connect_ext with NONATOMIC so
    // the call can be made from inside an outer transaction (a registered
    // F007 tick path will run inside a SELECT statement). The connect call
    // is cheap — a no-op if SPI is already connected.
    //
    // In event-trigger context SPI_connect returns SPI_ERROR_CONNECT;
    // we fall through to use the existing connection (spi_owned=false
    // means we don't SPI_finish at the end).
    bool spi_owned = false;
    if (SPI_connect_ext(DestSPI, nullptr, nullptr, SPI_OPT_NONATOMIC) == SPI_OK_CONNECT) {
        spi_owned = true;
    }
    // (No else: fall through with spi_owned=false.)

    std::vector<ColumnDef> out;
    try {
        out = do_get_source_columns(source_oid);
    } catch (...) {
        if (spi_owned) SPI_finish();
        throw;
    }
    if (spi_owned) SPI_finish();
    return out;
}

std::vector<ColumnDef> SpiMirrorBackend::do_get_source_columns(oid_t source_oid) {
    // SPI-lifecycle-free helper. The caller is expected to have already
    // done an SPI_connect_ext (i.e. _curid == _connected inside the
    // current SPI stack frame). All we do here is run the SELECT and
    // copy the rows out into a vector.
    std::vector<ColumnDef> out;
    const char* sql =
        "SELECT attname::text, atttypid, atttypmod, attnotnull "
        "  FROM pg_attribute "
        " WHERE attrelid = $1 AND attnum > 0 AND NOT attisdropped "
        " ORDER BY attnum";
    Oid argtypes[1] = {OIDOID};
    Datum values[1] = {ObjectIdGetDatum(source_oid)};

    // openGauss SPI_execute_with_args takes two trailing params beyond the
    // upstream PG signature: Cursor_Data* cursor_data and parse_query_func
    // parser. Pass nullptr for both — we don't need a cursor and the
    // default raw parser is fine.
    int ret = SPI_execute_with_args(sql, /*nargs=*/1, argtypes, values,
                                    /*Nulls=*/nullptr, /*read_only=*/true,
                                    /*tcount=*/0,
                                    /*cursor_data=*/nullptr,
                                    /*parser=*/nullptr);
    if (ret != SPI_OK_SELECT) {
        throw_fdw_error("get_source_columns: SPI_execute_with_args returned %d for source_oid=%u",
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

        d = SPI_getbinval(tup, SPI_tuptable->tupdesc, /*fnumber=*/1, &isnull);
        if (isnull) continue;
        // F022b: use SPI_getvalue (not textout on the datum) to
        // avoid the name-type first-byte truncation bug. attname
        // is name type, not text; textout on a name datum dropped
        // the leading byte.
        char* name_cstr = SPI_getvalue(tup, SPI_tuptable->tupdesc, 1);
        if (name_cstr == nullptr) continue;
        std::string name_owned(name_cstr);
        pfree(name_cstr);

        d = SPI_getbinval(tup, SPI_tuptable->tupdesc, /*fnumber=*/2, &isnull);
        if (isnull) continue;
        oid_t  type_oid = DatumGetObjectId(d);

        d = SPI_getbinval(tup, SPI_tuptable->tupdesc, /*fnumber=*/3, &isnull);
        int32_t typmod = isnull ? -1 : DatumGetInt32(d);

        d = SPI_getbinval(tup, SPI_tuptable->tupdesc, /*fnumber=*/4, &isnull);
        bool    not_null = !isnull && DatumGetBool(d);

        out.push_back(make_column(name_owned.c_str(), type_oid, typmod, not_null));
    }

    return out;
}

// ---- F006 test entry -------------------------------------------------
// Invoked by the integration test (test/integration/test_spi_backend.cpp)
// to exercise SpiMirrorBackend end-to-end without needing the F007
// register_table SQL function. Not part of the public SQL surface
// (not in tfp_mot--1.0.sql) — the test creates the pg_proc entry
// ad-hoc via `CREATE OR REPLACE FUNCTION ... LANGUAGE C AS
// 'MODULE_PATHNAME', 'tfp_mot_internal_spi_create_mirror'`.
extern "C" PG_FUNCTION_INFO_V1(tfp_mot_internal_spi_create_mirror);
extern "C" Datum tfp_mot_internal_spi_create_mirror(PG_FUNCTION_ARGS) {
    using namespace timeflux::mot;
    MotEngine::instance().ensure_attached();
    IMirrorBackend* be = MotEngine::instance().backend();
    if (be == nullptr) {
        // dry_run is on, or wiring failed.
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("tfp_mot SPI backend is not wired (guc_dry_run=on?)")));
    }
    Oid     source_oid   = PG_GETARG_OID(0);
    text*   mirror_name  = PG_GETARG_TEXT_PP(1);
    text*   server_name  = PG_GETARG_TEXT_PP(2);

    char* mn_c = text_to_cstring(mirror_name);
    char* sn_c = text_to_cstring(server_name);
    Oid   mirror_oid = InvalidOid;
    try {
        mirror_oid = be->create_mirror(source_oid, mn_c, sn_c);
    } catch (const MirrorBackendError& err) {
        pfree(mn_c);
        pfree(sn_c);
        ereport(ERROR,
                (errcode(ERRCODE_FDW_ERROR),
                 errmsg("tfp_mot SPI create_mirror failed: %s", err.msg)));
    }
    pfree(mn_c);
    pfree(sn_c);
    PG_RETURN_OID(mirror_oid);
}

// ---- F018: mirror_row_count + repopulate_mirror -------------------------
// mirror_row_count returns -1 on any failure (bad OID, missing relation,
// SPI error, NULL result) so the caller can distinguish "unknown" from
// "known to be empty".  repopulate_mirror returns the number of rows
// inserted into the mirror, or 0 on any failure / skip / cap-exceeded
// case. The caller (MirrorManager::decide REPOPULATE branch) uses a 0
// return to drive the COOLDOWN state.

int64_t SpiMirrorBackend::mirror_row_count(oid_t mirror_oid) {
    if (mirror_oid == InvalidOid) {
        return -1;
    }
    char* mirror_name = get_rel_name(mirror_oid);
    if (mirror_name == nullptr) {
        return -1;
    }
    std::string mirror_name_owned(mirror_name);
    pfree(mirror_name);

    bool spi_owned = false;
    if (SPI_connect_ext(DestSPI, nullptr, nullptr, SPI_OPT_NONATOMIC) == SPI_OK_CONNECT) {
        spi_owned = true;
    }

    int64_t n = -1;
    try {
        std::string sql = "SELECT count(*)::bigint FROM " + mirror_name_owned;
        int ret = SPI_execute(sql.c_str(), /*read_only=*/true, /*tcount=*/0);
        if (ret != SPI_OK_SELECT || SPI_processed == 0) {
            throw 1;  // bail below
        }
        bool isnull = false;
        Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
        n = 0;
        if (!isnull) {
            n = static_cast<int64_t>(DatumGetInt64(d));
        }
    } catch (...) {
        if (spi_owned) SPI_finish();
        throw;
    }
    if (spi_owned) SPI_finish();
    return n;
}

int64_t SpiMirrorBackend::source_row_count(oid_t source_oid) {
    if (source_oid == InvalidOid) {
        return -1;
    }
    char* source_name = get_rel_name(source_oid);
    if (source_name == nullptr) {
        return -1;
    }
    std::string source_name_owned(source_name);
    pfree(source_name);

    bool spi_owned = false;
    if (SPI_connect_ext(DestSPI, nullptr, nullptr, SPI_OPT_NONATOMIC) == SPI_OK_CONNECT) {
        spi_owned = true;
    }

    int64_t n = -1;
    try {
        std::string sql = "SELECT count(*)::bigint FROM " + source_name_owned;
        int ret = SPI_execute(sql.c_str(), /*read_only=*/true, /*tcount=*/0);
        if (ret != SPI_OK_SELECT || SPI_processed == 0) {
            throw 1;  // bail below
        }
        bool isnull = false;
        Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
        n = 0;
        if (!isnull) {
            n = static_cast<int64_t>(DatumGetInt64(d));
        }
    } catch (...) {
        if (spi_owned) SPI_finish();
        throw;
    }
    if (spi_owned) SPI_finish();
    return n;
}

int64_t SpiMirrorBackend::repopulate_mirror(oid_t source_oid, oid_t mirror_oid) {
    if (source_oid == InvalidOid || mirror_oid == InvalidOid) {
        return 0;
    }
    char* mirror_name_c = get_rel_name(mirror_oid);
    if (mirror_name_c == nullptr) {
        return 0;
    }
    std::string mirror_name(mirror_name_c);
    pfree(mirror_name_c);
    char* source_name_c = get_rel_name(source_oid);
    if (source_name_c == nullptr) {
        return 0;
    }
    std::string source_name(source_name_c);
    pfree(source_name_c);

    bool spi_owned = false;
    if (SPI_connect_ext(DestSPI, nullptr, nullptr, SPI_OPT_NONATOMIC) == SPI_OK_CONNECT) {
        spi_owned = true;
    }

    int64_t result = 0;
    try {
        // Step 1: count source rows. If the source has more than the
        // GUC cap, bail without copying (caller marks COOLDOWN).
        std::string count_sql = "SELECT count(*)::bigint FROM " + source_name;
        int ret = SPI_execute(count_sql.c_str(), /*read_only=*/true, /*tcount=*/0);
        if (ret != SPI_OK_SELECT || SPI_processed == 0) {
            if (spi_owned) SPI_finish();
            return 0;  // SPI_finish happens on the normal exit path
        }
        bool isnull = false;
        Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
        int64_t n_source = 0;
        if (!isnull) {
            n_source = static_cast<int64_t>(DatumGetInt64(d));
        }
        if (n_source > guc_resource_mirror_repopulate_max_rows) {
            ereport(WARNING,
                    (errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
                     errmsg("tfp_mot: source \"%s\" has %ld rows, exceeds "
                            "guc_resource_mirror_repopulate_max_rows=%d; "
                            "skipping automatic repopulate",
                            source_name.c_str(),
                            (long)n_source,
                            guc_resource_mirror_repopulate_max_rows),
                     errhint("Backfill manually or raise the GUC.")));
            if (spi_owned) SPI_finish();
            return 0;
        }

        // Step 2: batched INSERT. kMirrorRepopulateBatchSize rows per
        // statement.  The mirror is a MOT table; each INSERT acquires
        // a short lock window.
        for (int64_t offset = 0; offset < n_source; offset += kMirrorRepopulateBatchSize) {
            std::string insert_sql =
                "INSERT INTO " + mirror_name +
                " SELECT * FROM " + source_name +
                " LIMIT " + std::to_string(kMirrorRepopulateBatchSize) +
                " OFFSET " + std::to_string(offset);
            ret = SPI_execute(insert_sql.c_str(), /*read_only=*/false, /*tcount=*/0);
            if (ret != SPI_OK_INSERT && ret != SPI_OK_UPDATE && ret != SPI_OK_UTILITY) {
                // SPI failed mid-batch. Bail; caller marks COOLDOWN.
                if (spi_owned) SPI_finish();
                return 0;
            }
        }

        result = n_source;
    } catch (...) {
        if (spi_owned) SPI_finish();
        throw;
    }
    if (spi_owned) SPI_finish();
    return result;
}

}  // namespace timeflux::mot

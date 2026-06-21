// include/timeflux_mot_mirror_backend.hpp
// Abstract backend interface for mirror-table lifecycle operations.
// Pure C++17; no postgres.h. The interface is the seam between
// MirrorManager (pure state machine, in src/timeflux_mot_mirror_manager.cpp)
// and the concrete backend that actually talks to openGauss (SPI in F006).
//
// Production build: SpiMirrorBackend (src/timeflux_mot_mirror_manager_og.cpp)
//   uses SPI_execute / GetSysCacheTuple to create / drop / resync foreign
//   tables and to read source-table column definitions from pg_attribute.
// Unit tests:      FakeMirrorBackend (test/unit/fake_mirror_backend.hpp)
//   keeps an in-memory map keyed by source OID and supports injected
//   failures so the 11-row decision table in F007 can be exercised
//   without an openGauss backend.
//
// Failure contract: create_mirror() / drop_mirror() throw MirrorBackendError
// on failure. resync_mirror() returns the new mirror OID (0 = fall back to
// COOLDOWN). All IMirrorBackend implementations MUST throw only
// MirrorBackendError (sqlstate + msg); any other exception is a backend bug
// and crashes the MirrorManager. The MirrorManager's record_failure() helper
// (F007) catches the exception and translates it into a COOLDOWN transition +
// errcode-stamped ActionLogEntry.
#pragma once

#include "timeflux_mot_types.hpp"   // oid_t

#include <cstdint>
#include <vector>

namespace timeflux::mot {

// OpenGauss NAMEDATALEN = 64. Re-declared here (rather than #include'ing
// postgres.h) so this header stays pure C++. Keep in sync with
// timeflux_mot_types.hpp's MirrorRecord::mirror_name[64] ABI pin.
inline constexpr int kNameDataLen = 64;

// ---- Column definition (1:1 schema copy payload) -----------------------
// Populated by get_source_columns(); consumed by build_create_sql() in
// the SPI backend (F006) and by every test that calls create_mirror() on
// the FakeBackend. not_null is tracked because the SPI backend's
// build_create_sql() (F006) currently strips NOT NULL from mirror
// columns (see M1 spec §SPI 细节) — but the field is part of the public
// payload so future index strategies (guc_mirror_index_strategy > 0)
// can re-introduce constraints without breaking the interface.
struct ColumnDef {
    char    name[kNameDataLen];
    oid_t   type_oid;
    int32_t typmod;
    bool    not_null;
};

// ---- Backend error ------------------------------------------------------
// sqlstate values mirror the PostgreSQL/openGauss ERRCODE_* constants the
// backend is expected to surface (e.g. ERRCODE_FDW_ERROR = 'HV000').
// MirrorManager's record_failure() (F007) reads errcode to populate
// MirrorRecord.last_errcode.
struct MirrorBackendError {
    int  sqlstate;
    char msg[256];
};

// ---- Abstract backend ---------------------------------------------------
class IMirrorBackend {
public:
    virtual ~IMirrorBackend() = default;

    // Create a mirror foreign table for the given source.
    //   source_oid   — OID of the source table in pg_class.
    //   mirror_name  — fully-qualified name (schema.table) the mirror
    //                  should be created under. The backend is responsible
    //                  for any suffix-appending (kDefaultMirrorNameSuffix).
    //   server_name  — the FDW server name (e.g. "mot_server") that owns
    //                  the mirror's SERVER clause.
    // Returns the OID of the newly created mirror foreign table.
    // Throws MirrorBackendError on failure (sqlstate + msg).
    virtual oid_t create_mirror(oid_t source_oid,
                                const char* mirror_name,
                                const char* server_name) = 0;

    // Drop a previously created mirror. Idempotent on the SPI side (F006):
    // a missing mirror OID is not an error. The FakeBackend mirrors that
    // contract — see fake_mirror_backend.hpp.
    virtual void drop_mirror(oid_t mirror_oid) = 0;

    // Replace an existing mirror with one whose schema matches the
    // current source. Used by the RESYNC transition in the state machine
    // (M1 spec §Decision table, row 'HOT | [E] | schema drift').
    //   source_oid     — OID of the source (whose schema we re-read).
    //   old_mirror_oid — mirror to drop before creating the new one.
    // Returns the OID of the newly created mirror on success; 0 if the
    // resync should fall back to COOLDOWN.
    virtual oid_t resync_mirror(oid_t source_oid, oid_t old_mirror_oid) = 0;

    // Read the source table's column list from the catalog.
    // Used by create_mirror() (in SpiMirrorBackend) and by tests that
    // verify schema-copy semantics. Returns empty vector for unknown
    // source_oid — callers must check before dereferencing.
    virtual std::vector<ColumnDef> get_source_columns(oid_t source_oid) = 0;

    // F018: return the mirror's current row count, or -1 on SPI failure.
    // Production (SpiMirrorBackend) issues
    //   SELECT count(*)::bigint FROM <mirror_name>
    // via SPI. FakeMirrorBackend returns a stored value.
    virtual int64_t mirror_row_count(oid_t mirror_oid) = 0;

    // F018: return the source table's current row count, or -1 on SPI
    // failure. Used by the REPOPULATE branch to distinguish "mirror empty
    // because the source itself is empty" (no work needed) from "mirror
    // empty after a MOT restart" (must backfill).
    virtual int64_t source_row_count(oid_t source_oid) = 0;

    // F018: rebuild a MOT mirror from its source after a restart.
    //   source_oid  — OID of the source table to copy from.
    //   mirror_oid  — OID of the (existing) mirror to fill.
    // Returns the number of rows inserted on success; 0 on failure
    // (caller marks COOLDOWN). Does NOT throw — the
    // resync_mirror (0 = COOLDOWN) convention is followed, so the
    // MirrorManager REPOPULATE branch can mark the source
    // COOLDOWN without exception handling. A WARNING is logged
    // for the >GUC-cap case (operator should backfill manually).
    virtual int64_t repopulate_mirror(oid_t source_oid, oid_t mirror_oid) = 0;
};

// ---- Production backend (F006) -----------------------------------------
// The class is declared in the header (F006 Task 7 / Fix B) so that
// _PG_init in src/timeflux_mot_init_og.cpp can write
//   std::unique_ptr<IMirrorBackend>(new SpiMirrorBackend())
// without reaching into the .cpp TU. Method bodies still live in
// src/timeflux_mot_mirror_manager_og.cpp — moving only the class
// declaration does NOT pull SPI / postgres.h into other TUs because
// SpiMirrorBackend's vtable and member functions are emitted in the
// .cpp TU (only the call site has the class complete enough to new it).
// Unit tests do NOT include this header-declared class (they construct
// FakeMirrorBackend instead); they include their own fake_mirror_backend.hpp.
class SpiMirrorBackend : public IMirrorBackend {
public:
    SpiMirrorBackend() = default;
    ~SpiMirrorBackend() override = default;

    oid_t create_mirror(oid_t source_oid, const char* mirror_name,
                        const char* server_name) override;
    void  drop_mirror(oid_t mirror_oid) override;
    oid_t resync_mirror(oid_t source_oid, oid_t old_mirror_oid) override;
    std::vector<ColumnDef> get_source_columns(oid_t source_oid) override;
    int64_t mirror_row_count(oid_t mirror_oid) override;
    int64_t source_row_count(oid_t source_oid) override;
    int64_t repopulate_mirror(oid_t source_oid, oid_t mirror_oid) override;

private:
    // SPI-lifecycle-free helper. The caller is expected to have already
    // established an SPI connection. Used by create_mirror() (which has
    // its own SPI_connect_ext at the top) to avoid the nested
    // SPI_connect/SPI_finish pattern that the spec reviewer flagged as
    // a runtime bug — openGauss's SPI_connect_ext refuses a second call
    // when _curid != _connected. Public get_source_columns() wraps this
    // with SPI_connect_ext / SPI_finish for standalone use.
    std::vector<ColumnDef> do_get_source_columns(oid_t source_oid);
};

}  // namespace timeflux::mot

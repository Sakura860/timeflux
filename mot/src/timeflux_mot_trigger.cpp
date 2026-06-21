// src/timeflux_mot_trigger.cpp
// F008 — C entry for the M2 write-fanout PL/pgSQL wrapper.
//
//   Exported function (registered in sql/tfp_mot--1.0.sql):
//
//     tfp_mot_trigger_write_mirror(
//         tg_new      bytea,      -- NEW serialized; NULL when TG_OP='DELETE'
//         tg_old      bytea,      -- OLD serialized; NULL when TG_OP='INSERT'
//         tg_op       text,
//         source_oid  oid
//     ) RETURNS oid
//       LANGUAGE C;
//
//   F008 contract:
//     - Argument 0 (NEW) and 1 (OLD) are currently ignored; F009 will
//       deserialize them for the SPI INSERT/UPDATE/DELETE. F008 keeps
//       the signature so F009's body change is a pure addition.
//     - Calls MotEngine::mirror_manager()->trigger_write_mirror.
//     - On MirrorBackendError, calls record_trigger_failure to stamp
//       the action log + bump failures_ + maybe emit WARNING (subject
//       to the per-OID rate limit).
//     - timeflux_mot.trigger.failure_mode = 'strict' (guc_trigger_failure_mode
//       == kTriggerFailureModeStrict) causes the C entry to ereport(ERROR,...)
//       on backend failure; the default 'warn' mode lets the main
//       transaction continue.
//
//   Returns the mirror OID written to (or InvalidOid when nothing was
//   written — source not HOT, or write_fanout disabled).
#include "timeflux_mot_engine.hpp"
#include "timeflux_mot_mirror_manager.hpp"
#include "timeflux_mot_mirror_backend.hpp"
#include "timeflux_mot_guc.hpp"
#include "timeflux_mot_types.hpp"

#include "postgres.h"
#include "fmgr.h"
#include "knl/knl_variable.h"
#include "utils/builtins.h"
#include "utils/elog.h"

extern "C" PG_FUNCTION_INFO_V1(tfp_mot_trigger_write_mirror);

extern "C" Datum tfp_mot_trigger_write_mirror(PG_FUNCTION_ARGS) {
    using namespace timeflux::mot;

    // Per F005 / F006 idiom: every SQL entry calls ensure_attached so
    // shmem is hooked up; sync_mirror_manager_backend re-points the
    // MirrorManager's backend_ at the engine's owned backend (no-op
    // after the first call). Both are idempotent.
    MotEngine& eng = MotEngine::instance();
    eng.ensure_attached();
    eng.sync_mirror_manager_backend();

    // Global switch. The PL/pgSQL wrapper checks this too, but a
    // second check here is cheap and avoids surprising behavior when
    // the wrapper is bypassed (e.g. direct SELECT tfp_mot_trigger_write_mirror(...)
    // from gsql for debugging).
    if (!guc_write_fanout_enabled) {
        PG_RETURN_OID(InvalidOid);
    }

    // Required positional args. Task 5's SQL declaration uses LANGUAGE C
    // (NOT STRICT) so the PL/pgSQL wrapper can pass empty bytea ('\x') for
    // NEW/OLD; F008 ignores those args, F009 will deserialize them here.
    // args 2 (tg_op) and 3 (source_oid) are always passed non-null by the
    // wrapper.
    text* tg_op_text = PG_GETARG_TEXT_PP(2);
    char* tg_op      = text_to_cstring(tg_op_text);
    Oid   source_oid = PG_GETARG_OID(3);

    MirrorManager* mm = eng.mirror_manager();
    if (mm == nullptr) {
        // WIRING_LOST. Safe-by-default: the main transaction proceeds.
        pfree(tg_op);
        PG_RETURN_OID(InvalidOid);
    }

    // NOTE for F009 maintainers: this try body MUST stay trivial (no
    // std::string/vector/unique_ptr) — ereport(ERROR,...) longjmps past
    // C++ destructors. And MirrorManager::trigger_write_mirror MUST throw
    // MirrorBackendError (not ereport(ERROR,...)) so the catch can route
    // to record_trigger_failure. Convert to PG_TRY()/PG_CATCH() if either
    // constraint becomes inconvenient.
    // F009: deserialize NEW/OLD bytea. The PL/pgSQL wrapper
    // serializes NEW/OLD into bytea; the exact representation is
    // decided in Task 9's SQL wrapper update. For the simplest MVP,
    // the bytea contains the text representation (record_out::text
    // cast to bytea); the C side passes the raw bytes to the
    // MirrorManager trigger_write_mirror shell, which delegates to
    // the SPI TU. The SPI TU owns the bytea -> Datum deserialization
    // (because it depends on the source's pg_attribute schema).
    bytea* new_bytea = PG_ARGISNULL(0) ? nullptr : PG_GETARG_BYTEA_PP(0);
    bytea* old_bytea = PG_ARGISNULL(1) ? nullptr : PG_GETARG_BYTEA_PP(1);

    const char* new_data = nullptr;
    size_t      new_len  = 0;
    if (new_bytea != nullptr) {
        new_data = VARDATA_ANY(new_bytea);
        new_len  = VARSIZE_ANY_EXHDR(new_bytea);
    }
    const char* old_data = nullptr;
    size_t      old_len  = 0;
    if (old_bytea != nullptr) {
        old_data = VARDATA_ANY(old_bytea);
        old_len  = VARSIZE_ANY_EXHDR(old_bytea);
    }

    Oid mirror_oid = InvalidOid;
    try {
        mirror_oid = static_cast<Oid>(mm->trigger_write_mirror(
            static_cast<oid_t>(source_oid), tg_op,
            new_data, new_len, old_data, old_len));
    } catch (const MirrorBackendError& e) {
        // Bookkeep + rate-limited WARNING. record_trigger_failure
        // returns true iff this call's WARNING was NOT suppressed.
        bool should_emit = mm->record_trigger_failure(
            static_cast<oid_t>(source_oid), e);
        if (should_emit) {
            // ereport at WARNING level; main transaction continues.
            ereport(WARNING,
                    (errcode(ERRCODE_FDW_ERROR),
                     errmsg("tfp_mot: trigger write_mirror failed on oid=%u (%s): %s",
                            (unsigned)source_oid, tg_op, e.msg)));
        }
        // Strict mode: re-raise as ERROR so the main transaction aborts.
        if (guc_trigger_failure_mode == kTriggerFailureModeStrict) {
            pfree(tg_op);
            ereport(ERROR,
                    (errcode(ERRCODE_FDW_ERROR),
                     errmsg("tfp_mot: strict mode — aborting transaction (oid=%u, %s): %s",
                            (unsigned)source_oid, tg_op, e.msg)));
        }
    }

    pfree(tg_op);
    PG_RETURN_OID(mirror_oid);
}

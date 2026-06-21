/*
 * tf_lifecycle.cpp -- TimeFlux+ lifecycle state machine (Phase 3/4).
 *
 * Tier rule (applied in PHP/plpgsql logic, or here in C):
 *   age_days = extract(day from now() - chunk.range_end)
 *   age_days <  hot_days                -> hot
 *   age_days <  hot_days + warm_days     -> warm
 *   else                                 -> cold => demote
 *
 * This C function performs ONE scan, updates tiers, and optionally triggers
 * cold demotion. It is designed to be called periodically (SQL-callable).
 */
#include "timeflux.h"
#include "tf_lifecycle.h"
#include "tf_catalog.h"
#include "tf_storage.h"
#include "timeflux_consumer.hpp"

#include "executor/spi.h"
#include "utils/builtins.h"
#include "utils/elog.h"

PG_FUNCTION_INFO_V1(timeflux_lifecycle_tick);

/*
 * We deliberately do NOT hold an SPI connection open while calling into
 * tf_demote_chunk_to_cold (which itself opens/closes SPI many times).
 * Instead, we collect the work list first, then process each item.
 */
int tf_lifecycle_tick(void)
{
    int rc;
    int updated = 0;
    int demoted = 0;

    /* ── 1. Collect chunks that need tier changes ── */
    rc = SPI_connect();
    if (rc != SPI_OK_CONNECT) {
        elog(WARNING, "timeflux: lifecycle_tick SPI_connect failed");
        return 0;
    }

    /*
     * Use a PL/pgSQL-like approach: let SQL compute age and target tier,
     * then collect the results. We process the rows in a read-only scan
     * first, storing chunk IDs in a simple array for the second pass.
     */
    char query[1024];
    snprintf(query, sizeof(query),
        "SELECT c.id, c.tier, "
        "  extract(day FROM now() - c.range_end)::int AS age_days, "
        "  h.hot_days, h.warm_days, h.cold_codec "
        "FROM " TIMEFLUX_SCHEMA ".chunk c "
        "JOIN " TIMEFLUX_SCHEMA ".hypertable h ON h.id = c.hypertable_id "
        "WHERE c.is_readonly = false "
        "ORDER BY c.id");

    rc = SPI_execute(query, true /* read_only */, 0);
    if (rc != SPI_OK_SELECT) {
        SPI_finish();
        return 0;
    }

    int nrows = SPI_processed;
    if (nrows == 0) {
        SPI_finish();
        return 0;
    }

    /*
     * Collect chunk IDs and target tiers into local arrays.
     * We use fixed-size arrays for simplicity (max 256 chunks per tick).
     */
    int    chunk_ids[256];
    char   target_tiers[256][8];   /* "hot", "warm", "cold" */
    char   target_codecs[256][16];
    bool   needs_demote[256];
    int    n_work = 0;
    timeflux::predictor::PartitionAdvice partition_advice =
        timeflux::predictor::read_partition_advice();

    for (int i = 0; i < nrows && n_work < 256; i++) {
        bool isnull;
        Datum d_id = SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1, &isnull);
        if (isnull) continue;
        int32 chunk_id = DatumGetInt32(d_id);

        d_id = SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 3, &isnull);
        int age_days = isnull ? 0 : DatumGetInt32(d_id);

        d_id = SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 4, &isnull);
        int hot_days = isnull ? 1 : DatumGetInt32(d_id);

        d_id = SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 5, &isnull);
        int warm_days = isnull ? 6 : DatumGetInt32(d_id);

        char *cur_tier = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 2);

        /* Determine target tier */
        const char *target;
        bool demote = false;

        if (age_days < hot_days) {
            target = "hot";
        } else if (age_days < hot_days + warm_days) {
            target = "warm";
        } else {
            target = "cold";
            /* Only demote if currently not cold */
            if (cur_tier == NULL || strcmp(cur_tier, "cold") != 0)
                demote = true;
        }

        if (partition_advice.fresh) {
            const timeflux::predictor::PartitionDecision& pd = partition_advice.decision;
            for (uint16 i = 0; i < pd.n; ++i) {
                if (pd.items[i].part_oid == (timeflux::predictor::oid_t)chunk_id &&
                    pd.items[i].to_columnar) {
                    target = "cold";
                    demote = true;
                    break;
                }
            }
        }

        /* Only act if tier changed or demotion needed */
        if ((cur_tier == NULL || strcmp(cur_tier, target) != 0) || demote) {
            chunk_ids[n_work] = chunk_id;
            strlcpy(target_tiers[n_work], target, sizeof(target_tiers[0]));
            strlcpy(target_codecs[n_work], "zstd", sizeof(target_codecs[0]));
            if (partition_advice.fresh) {
                const timeflux::predictor::PartitionDecision& pd = partition_advice.decision;
                for (uint16 j = 0; j < pd.n; ++j) {
                    if (pd.items[j].part_oid == (timeflux::predictor::oid_t)chunk_id) {
                        const char* algo =
                            pd.items[j].algo == timeflux::predictor::CompressionAlgo::LZ4 ? "lz4" :
                            pd.items[j].algo == timeflux::predictor::CompressionAlgo::ZSTD ? "zstd" : "none";
                        strlcpy(target_codecs[n_work], algo, sizeof(target_codecs[0]));
                        break;
                    }
                }
            }
            needs_demote[n_work] = demote;
            n_work++;
        }

        if (cur_tier) pfree(cur_tier);
    }

    SPI_finish();

    /* ── 2. Process each chunk (individual SPI connections) ── */
    for (int i = 0; i < n_work; i++) {
        int  cid = chunk_ids[i];
        bool demote = needs_demote[i];

        /* 2a. Update tier in catalog */
        {
            rc = SPI_connect();
            if (rc != SPI_OK_CONNECT) continue;

            char upd[256];
            snprintf(upd, sizeof(upd),
                "UPDATE " TIMEFLUX_SCHEMA ".chunk "
                "SET tier = '%s', last_transition = now() "
                "WHERE id = %d AND tier != '%s'",
                target_tiers[i], cid, target_tiers[i]);

            rc = SPI_execute(upd, false, 0);
            if (rc == SPI_OK_UPDATE)
                updated++;

            SPI_finish();
        }

        /* 2b. If transitioning to cold, trigger demotion */
        if (demote) {
            elog(LOG, "timeflux: demoting chunk %d to cold", cid);
            if (tf_demote_chunk_to_cold(cid, target_codecs[i])) {
                demoted++;
            }
        }
    }

    if (updated > 0 || demoted > 0)
        elog(LOG, "timeflux: lifecycle_tick updated %d tiers, demoted %d chunks",
             updated, demoted);

    return updated + demoted;
}

/*
 * SQL-callable: SELECT timeflux.lifecycle_tick();
 * Returns number of chunks whose tier was updated or demoted.
 */
Datum timeflux_lifecycle_tick(PG_FUNCTION_ARGS)
{
    int n = tf_lifecycle_tick();
    PG_RETURN_INT32(n);
}

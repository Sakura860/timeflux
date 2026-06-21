/*
 * tf_flush.h -- TimeFlux+ flush scheduler (component a, Phase 3).
 *
 * Responsible for:
 *   1. Deciding WHEN to flush (time/size thresholds, predictor signal).
 *   2. Draining WAL entries → batch INSERT into row-store partitions.
 *   3. Adaptive batch sizing.
 *   4. Providing flush statistics to the load predictor (component c).
 *
 * Phase 0: skeleton only.
 * Phase 2: WAL→table batch flush implementation.
 * Phase 3: intelligent commit timing + predictor interface.
 */

#ifndef TF_FLUSH_H
#define TF_FLUSH_H

#include "postgres.h"
#include "datatype/timestamp.h"

/* Reasons that trigger a buffer→WAL flush */
typedef enum TfFlushReason
{
    TF_FLUSH_SIZE,       /* shard row count reached threshold                 */
    TF_FLUSH_MEMORY,     /* per-backend total memory reached threshold        */
    TF_FLUSH_TIME,       /* oldest row age exceeded timeout                   */
    TF_FLUSH_PREDICTOR,  /* load predictor (component c) suggested flush      */
    TF_FLUSH_MANUAL      /* user called timeflux.flush()                      */
} TfFlushReason;

/* Statistics exposed to the load predictor (component c). */
typedef struct TfFlushStats
{
    int         backend_id;
    Oid         hypertable_oid;
    int         total_buffered_rows;
    Size        total_buffered_memory;
    double      write_rate_per_sec;      /* recent write velocity             */
    int64       last_flush_latency_us;   /* latency of most recent flush      */
    int         pending_wal_entries;     /* WAL entries not yet in tables     */
} TfFlushStats;

/*
 * Predictor callback signature (component c implements, we call).
 * Returns true → "flush now".
 * Called inside tf_buffer_should_flush() when default thresholds are not met.
 */
typedef bool (*TfPredictorFlushCallback)(const TfFlushStats *stats);

/*
 * Register a predictor callback.  NULL unregisters.
 * Only one callback can be registered at a time (last writer wins).
 */
extern void tf_register_predictor_callback(TfPredictorFlushCallback cb);

extern bool tf_predictor_should_flush(const TfFlushStats *stats);

/*
 * Core flush routine: drain WAL → batch INSERT into row-store partitions.
 * Returns the number of rows flushed to tables.
 */
extern int  tf_flush_wal_to_tables(void);

#endif /* TF_FLUSH_H */

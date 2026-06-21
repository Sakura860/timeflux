/*
 * tf_writer.h -- TimeFlux+ write scheduler (component a).
 *
 * Write interception (INSTEAD OF INSERT trigger) + per-backend
 * device-hash-sharded in-memory buffer pool + timestamp sorting.
 *
 * Phase 0: data structures + debug trigger function.
 * Phase 1: buffer pool implementation + real trigger function.
 */

#ifndef TF_WRITER_H
#define TF_WRITER_H

#include "postgres.h"
#include "access/transam.h"
#include "access/htup.h"
#include "fmgr.h"
#include "datatype/timestamp.h"
#include "utils/relcache.h"

/* ------------------------------------------------------------------
 * Data structures (full definition, progressively implemented)
 * ------------------------------------------------------------------ */

/*
 * One buffered row. The hot INSERT path stores a malloc-owned HeapTuple copy
 * and defers text conversion until WAL/row-store flush. This keeps trigger
 * latency close to a binary append instead of doing per-column output work.
 */
struct TfBufferedRow
{
    int64        sort_key;       /* (device_hash << 32) | (ts_epoch_lower32) */
    TimestampTz  ts;             /* original timestamp (for route_target)     */
    int32        device_hash;    /* hashtext(device_val)                      */
    HeapTuple    tuple;          /* malloc-owned full row tuple               */
    MinimalTuple min_tuple;      /* malloc-owned compact row tuple            */
    char        *tuple_text;     /* full TSV row: "col1\tcol2\t..."           */
    int32        tuple_len;      /* strlen(tuple_text)                        */
};

/*
 * One buffer shard. Rows with the same device_hash (mod N) land here.
 * Internally kept sorted by sort_key (device_hash, ts) so that flushing
 * produces device-clustered, time-ordered WAL segments.
 */
struct TfBufferShard
{
    int             shard_index;     /* 0 .. num_shards-1                     */
    TfBufferedRow  *rows;            /* dynamic array, sorted by sort_key     */
    int             num_rows;        /* current count                         */
    int             max_rows;        /* allocated capacity                    */
    Size            memory_bytes;    /* approximate memory footprint          */
    TimestampTz     oldest_ts;       /* oldest DATA timestamp in this shard   */
    TimestampTz     newest_ts;       /* newest DATA timestamp in this shard   */
    TimestampTz     first_buffered;  /* wall-clock time of first buffered row */
    bool            dirty;           /* true if new data since last flush     */
};

/*
 * Per-backend buffer (thread-local — no lock needed).
 *
 * openGauss is multi-threaded: every backend is a thread in the same
 * process.  We avoid a shared-memory buffer pool because the associated
 * global locking would become a concurrency bottleneck under high write
 * rates.  Instead each backend accumulates rows independently; the
 * shared WAL (tf_wal) is the sole synchronisation point.
 */
struct TfBackendBuffer
{
    int             backend_id;      /* MyBackendId                           */
    int32           hypertable_id;   /* timeflux.hypertable.id (catalog FK)   */
    Oid             row_relid;       /* row-store backing table OID           */
    Oid             delta_relid;     /* hot-delta heap table OID (Phase 5)    */
    TransactionId   owner_xid;       /* transaction that owns unflushed rows   */
    int             num_shards;      /* = hypertable.num_hash_parts           */
    TfBufferShard  *shards;          /* array [num_shards]                    */
    Size            total_memory;    /* sum of all shard memory               */
    TimestampTz     created_at;      /* when this buffer was initialised      */
};

struct TfFlushProfile
{
    uint64 rows;
    double tuple_to_tsv_ms;
    double wal_append_ms;
    double rowstore_insert_ms;
    double checkpoint_ms;
};

/* ------------------------------------------------------------------
 * Global registry of per-backend buffers.
 *
 * Indexed by backend_id (non-zero, 1..MaxBackends).  Each slot is
 * protected by the fact that only that backend writes to it.
 * ------------------------------------------------------------------ */
#define TF_MAX_BACKENDS  1024

/* ------------------------------------------------------------------
 * Lifecycle (called from _PG_init / _PG_fini).
 * ------------------------------------------------------------------ */
extern void tf_writer_init(void);
extern void tf_writer_fini(void);

/* ------------------------------------------------------------------
 * Phase 1 buffer-pool API (called from trigger + flush worker).
 * ------------------------------------------------------------------ */

/* Get or create the buffer for (backend_id, hypertable_id, num_shards). */
extern TfBackendBuffer *tf_buffer_get(int backend_id, int32 hypertable_id,
                                       Oid row_relid, int num_shards);

/* Append one row to the appropriate shard (binary tuple copy). */
extern void tf_buffer_append(TfBackendBuffer *buf, TimestampTz ts,
                             int32 device_hash, HeapTuple tuple);

/* Check whether a shard (or the whole buffer) should be flushed. */
extern bool tf_buffer_should_flush(TfBackendBuffer *buf, int shard_idx,
                                   int *reason);

/* Drain one shard, returning all its rows in sorted order. Caller frees. */
extern int  tf_buffer_drain_shard(TfBackendBuffer *buf, int shard_idx,
                                    TfBufferedRow **out_rows);

/* Discard the entire buffer (on backend exit, or after crash). */
extern void tf_buffer_discard(int backend_id);

/* Sum dirty shard count for the whole buffer registry. */
extern int  tf_buffer_total_dirty_shards(void);

/* Flush every dirty in-memory shard to WAL + row-store. */
extern int  tf_buffer_flush_all(void);

/* ------------------------------------------------------------------
 * GUCs (defined in tf_writer.cpp, registered in timeflux.cpp).
 * ------------------------------------------------------------------ */
extern int  timeflux_write_buffer_rows;
extern int  timeflux_write_buffer_memory;   /* MB */
extern int  timeflux_write_buffer_timeout;  /* ms  */

/* ------------------------------------------------------------------
 * SQL-callable functions.
 * ------------------------------------------------------------------ */
extern "C" Datum timeflux_write_row_debug(PG_FUNCTION_ARGS);  /* Phase 0 */
extern "C" Datum timeflux_write_row(PG_FUNCTION_ARGS);       /* Phase 1 — trigger */
extern "C" Datum timeflux_buffer_stats(PG_FUNCTION_ARGS);    /* Phase 1 — monitoring */
extern "C" Datum timeflux_flush(PG_FUNCTION_ARGS);           /* explicit tail flush */
extern "C" Datum timeflux_ingest_query(PG_FUNCTION_ARGS);    /* batch ingest path */
extern "C" Datum timeflux_flush_profile(PG_FUNCTION_ARGS);   /* latest flush timing */

#endif /* TF_WRITER_H */

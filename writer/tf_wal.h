/*
 * tf_wal.h -- TimeFlux+ private WAL (component a, Phase 2).
 *
 * A lightweight, append-only write-ahead log independent of the
 * openGauss kernel XLog.  Purpose:
 *   1. Durability — buffered rows survive a crash.
 *   2. Sequential-write optimisation — amortises random page splits
 *      across many rows.
 *
 * Format (little-endian on disk):
 *   File header:  [magic:4][version:4]
 *   Entry:        [checksum:4][total_len:4][ht_oid:4][ts:8]
 *                 [dev_hash:4][tuple_len:4][tuple_data:var]
 *
 * WAL files live under  $DATADIR/timeflux_wal/ .
 * A background worker (tf_flush) drains WAL entries into row-store
 * partitions and advances a lightweight checkpoint.
 */

#ifndef TF_WAL_H
#define TF_WAL_H

#include "postgres.h"
#include "access/htup.h"
#include "datatype/timestamp.h"

struct TfBufferedRow;

/* On-disk constants */
#define TF_WAL_MAGIC       0x4C465754   /* "TFWL" little-endian */
#define TF_WAL_VERSION     1
#define TF_WAL_ALIGN       8

/* One WAL entry header (fixed-size prefix before variable tuple_data) */
typedef struct TfWalEntryHeader
{
    uint32      checksum;        /* CRC32C of (total_len + payload)        */
    uint32      total_len;       /* entire entry length including header    */
    Oid         hypertable_oid;  /* target hypertable                       */
    TimestampTz ts;              /* row timestamp (microseconds since epoch)*/
    int32       device_hash;     /* hashtext(device_val), for partition key */
    int32       tuple_len;       /* length of tuple_data that follows       */
    /* -------- tuple_data[tuple_len] follows here --------- */
} TfWalEntryHeader;

typedef struct TfWalStats
{
    uint64 entries_written;
    uint64 bytes_written;
    uint64 fsync_count;
    uint64 batch_count;
} TfWalStats;

/*
 * Phase 2 interface (all return true on success; errors via ereport).
 */

/* One-time subsystem initialisation (called from _PG_init). */
extern bool tf_wal_init(void);

/* Resolve and create the private WAL directory used by all WAL readers. */
extern bool tf_wal_resolve_directory(char *out, size_t out_sz);
extern bool tf_wal_ensure_directory(void);

/* Close WAL subsystem (called from _PG_fini). */
extern void tf_wal_close(void);

/*
 * Append one row to the WAL.  Thread-safe (internal mutex).
 * tuple_data is the TSV-formatted row text.
 */
extern bool tf_wal_append(Oid ht_oid, TimestampTz ts, int32 dev_hash,
                          const char *tuple_data, int tuple_len);

/* Append a batch of buffered rows and fsync once for the whole batch. */
extern bool tf_wal_append_batch(Oid ht_oid, const TfBufferedRow *rows, int nrows);

/* Append a batch of binary heap tuples; tuple payloads are replayable. */
extern bool tf_wal_append_heap_batch(Oid ht_oid, HeapTuple *tuples,
                                     const int32 *device_hashes, int nrows);

/* Append lightweight logical markers for rows already durable in rowstore. */
extern bool tf_wal_append_marker_batch(Oid ht_oid, int nrows);

/* Lightweight counters for E2E and diagnostics. */
extern void tf_wal_get_stats(TfWalStats *stats);

/* Mark all currently visible WAL records as flushed to row-store. */
extern void tf_wal_checkpoint_current(void);
extern void tf_wal_checkpoint_current_nofsync(void);

/* Number of entries written to WAL but not yet flushed to tables. */
extern int  tf_wal_count_pending(void);

/* ---- Recovery & checkpoint (Phase 2) ---- */

/*
 * Replay any un-flushed WAL entries into their target partitions.
 * Called once from _PG_init after tf_wal_init().
 * Returns the number of rows recovered.
 */
extern int  tf_wal_recover(void);

#endif /* TF_WAL_H */

/*
 * tf_writer.cpp -- TimeFlux+ write scheduler (component a).
 *
 * Phase 0: debug trigger function (proves write interception works).
 * Phase 1: per-backend device-hash-sharded buffer pool +
 *          real INSTEAD OF INSERT trigger (timeflux.write_row) +
 *          buffer-stats monitoring function.
 */

#include "timeflux.h"
#include "tf_writer.h"
#include "tf_catalog.h"
#include "tf_partition.h"
#include "tf_wal.h"
#include "tf_flush.h"
#include "tf_tsv.h"

#include "access/hash.h"           /* hashtext() */
#include "catalog/pg_type.h"
#include "access/xact.h"
#include "access/htup.h"
#include "access/tupdesc.h"
#include "commands/trigger.h"
#include "executor/spi.h"
#include "utils/builtins.h"
#include "utils/elog.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/timestamp.h"

#include <pthread.h>
#include <stdlib.h>               /* malloc, free, realloc, strdup */
#include <string.h>               /* memmove */

/* ========================================================================
 * Per-backend slot allocator (pthread TLS).
 *
 * openGauss backends are threads; we cannot rely on MyBackendId (it is a
 * struct field, not a global).  Instead we lazily allocate a small-integer
 * slot for each thread via pthread TLS.  The slot is used to index the
 * buffer_registry array.
 * ======================================================================== */
static pthread_key_t  backend_slot_key;
static pthread_once_t backend_slot_once = PTHREAD_ONCE_INIT;
static int            backend_slot_next = 0;
static pthread_mutex_t backend_slot_mutex = PTHREAD_MUTEX_INITIALIZER;

static void tf_make_backend_slot_key(void)
{
    pthread_key_create(&backend_slot_key, NULL);
}

static int tf_get_backend_slot(void)
{
    pthread_once(&backend_slot_once, tf_make_backend_slot_key);
    void *ptr = pthread_getspecific(backend_slot_key);
    if (ptr != NULL)
        return (int)(intptr_t)ptr - 1;   /* 0-based */

    pthread_mutex_lock(&backend_slot_mutex);
    int slot = backend_slot_next++;
    pthread_mutex_unlock(&backend_slot_mutex);

    pthread_setspecific(backend_slot_key, (void *)(intptr_t)(slot + 1));
    return slot;
}

/* ========================================================================
 * GUC variables (defined here, registered in timeflux.cpp:_PG_init)
 * ======================================================================== */
int  timeflux_write_buffer_rows    = 10000;   /* rows-per-shard threshold */
int  timeflux_write_buffer_memory  = 64;      /* MB per backend          */
int  timeflux_write_buffer_timeout = 500;     /* ms before forced flush  */

/* ========================================================================
 * Buffer registry: one slot per backend.
 *
 * NOTE: All buffer memory is allocated with malloc/free (NOT palloc)
 * because trigger functions run in per-statement memory contexts that are
 * reset after each trigger returns.  openGauss's TopMemoryContext is sealed
 * and cannot be used for custom allocations.  malloc memory survives the
 * duration of the backend process.
 * ======================================================================== */
static TfBackendBuffer *buffer_registry[TF_MAX_BACKENDS];

#define TF_HT_CACHE_SIZE 128
typedef struct TfHypertableCacheEntry
{
    bool valid;
    Oid view_relid;
    TfHypertableRow row;
    int time_attno;
    int device_attno;
    Oid device_type;
} TfHypertableCacheEntry;

static TfHypertableCacheEntry ht_cache[TF_HT_CACHE_SIZE];
static pthread_mutex_t ht_cache_mutex = PTHREAD_MUTEX_INITIALIZER;
static __thread bool xact_callback_registered = false;
static __thread TransactionId cached_top_xid = InvalidTransactionId;
static __thread TfFlushProfile last_flush_profile;

static double tf_elapsed_ms(TimestampTz start, TimestampTz end)
{
    return (double)(end - start) / 1000.0;
}

static void tf_flush_profile_path(char *out, size_t out_sz)
{
    char wal_dir[1024];
    if (!tf_wal_resolve_directory(wal_dir, sizeof(wal_dir))) {
        snprintf(out, out_sz, "tfflush.profile");
        return;
    }
    snprintf(out, out_sz, "%s/tfflush.profile", wal_dir);
}

static void tf_persist_flush_profile(void)
{
    char path[1056];
    tf_flush_profile_path(path, sizeof(path));
    FILE *f = fopen(path, "w");
    if (f) {
        fprintf(f, "%llu %.3f %.3f %.3f %.3f\n",
                (unsigned long long)last_flush_profile.rows,
                last_flush_profile.tuple_to_tsv_ms,
                last_flush_profile.wal_append_ms,
                last_flush_profile.rowstore_insert_ms,
                last_flush_profile.checkpoint_ms);
        fclose(f);
    }
}

static void tf_load_flush_profile(TfFlushProfile *profile)
{
    if (profile == NULL) {
        return;
    }
    char path[1056];
    tf_flush_profile_path(path, sizeof(path));
    FILE *f = fopen(path, "r");
    if (f) {
        unsigned long long rows = 0;
        double tuple_to_tsv = 0.0;
        double wal_append = 0.0;
        double rowstore_insert = 0.0;
        double checkpoint = 0.0;
        if (fscanf(f, "%llu %lf %lf %lf %lf",
                   &rows, &tuple_to_tsv, &wal_append,
                   &rowstore_insert, &checkpoint) == 5) {
            profile->rows = rows;
            profile->tuple_to_tsv_ms = tuple_to_tsv;
            profile->wal_append_ms = wal_append;
            profile->rowstore_insert_ms = rowstore_insert;
            profile->checkpoint_ms = checkpoint;
        }
        fclose(f);
    }
}

static int tf_get_existing_backend_slot(void)
{
    pthread_once(&backend_slot_once, tf_make_backend_slot_key);
    void *ptr = pthread_getspecific(backend_slot_key);
    return ptr != NULL ? (int)(intptr_t)ptr - 1 : -1;
}

static TransactionId tf_writer_current_xid(void)
{
    if (TransactionIdIsValid(cached_top_xid)) {
        return cached_top_xid;
    }

    TransactionId xid = GetTopTransactionIdIfAny();
    if (!TransactionIdIsValid(xid)) {
        xid = GetTopTransactionId();
    }
    cached_top_xid = xid;
    return xid;
}

static void tf_writer_xact_callback(XactEvent event, void *arg)
{
    (void)arg;
    if (event == XACT_EVENT_ABORT) {
        int slot = tf_get_existing_backend_slot();
        if (slot >= 0) {
            tf_buffer_discard(slot);
        }
    }
    if (event == XACT_EVENT_ABORT || event == XACT_EVENT_COMMIT) {
        cached_top_xid = InvalidTransactionId;
    }
}

static bool tf_get_hypertable_cached(Relation rel, TfHypertableRow *out,
                                     int *time_attno, int *device_attno,
                                     Oid *device_type)
{
    Oid relid = RelationGetRelid(rel);
    uint32 slot = relid % TF_HT_CACHE_SIZE;

    pthread_mutex_lock(&ht_cache_mutex);
    if (ht_cache[slot].valid && ht_cache[slot].view_relid == relid) {
        *out = ht_cache[slot].row;
        if (time_attno) {
            *time_attno = ht_cache[slot].time_attno;
        }
        if (device_attno) {
            *device_attno = ht_cache[slot].device_attno;
        }
        if (device_type) {
            *device_type = ht_cache[slot].device_type;
        }
        pthread_mutex_unlock(&ht_cache_mutex);
        return true;
    }
    pthread_mutex_unlock(&ht_cache_mutex);

    char *schema = get_namespace_name(RelationGetNamespace(rel));
    const char *view = RelationGetRelationName(rel);
    TfHypertableRow row;
    if (!tf_get_hypertable_by_view(schema, view, &row)) {
        if (schema != NULL) {
            pfree(schema);
        }
        return false;
    }
    if (schema != NULL) {
        pfree(schema);
    }

    TupleDesc tupdesc = RelationGetDescr(rel);
    int cached_time_attno = InvalidAttrNumber;
    int cached_device_attno = InvalidAttrNumber;
    Oid cached_device_type = InvalidOid;
    for (int i = 0; i < tupdesc->natts; i++) {
        Form_pg_attribute attr = TupleDescAttr(tupdesc, i);
        if (attr->attisdropped) {
            continue;
        }
        if (strcmp(NameStr(attr->attname), row.time_column) == 0) {
            cached_time_attno = i + 1;
        }
        if (strcmp(NameStr(attr->attname), row.device_column) == 0) {
            cached_device_attno = i + 1;
            cached_device_type = attr->atttypid;
        }
    }

    pthread_mutex_lock(&ht_cache_mutex);
    ht_cache[slot].valid = true;
    ht_cache[slot].view_relid = relid;
    ht_cache[slot].row = row;
    ht_cache[slot].time_attno = cached_time_attno;
    ht_cache[slot].device_attno = cached_device_attno;
    ht_cache[slot].device_type = cached_device_type;
    pthread_mutex_unlock(&ht_cache_mutex);

    *out = row;
    if (time_attno) {
        *time_attno = cached_time_attno;
    }
    if (device_attno) {
        *device_attno = cached_device_attno;
    }
    if (device_type) {
        *device_type = cached_device_type;
    }
    return true;
}

/* ---------- public lifecycle ---------- */

void tf_writer_init(void)
{
    /*
     * Per-backend callback registration happens lazily in tf_buffer_get(),
     * because openGauss is multi-threaded and every backend thread needs
     * its own XactCallback registration.  Here we only handle global init.
     */
    elog(LOG, "timeflux: writer subsystem initialised (malloc-based buffer pool)");
}

void tf_writer_fini(void)
{
    /* Discard all per-backend buffers */
    for (int i = 0; i < TF_MAX_BACKENDS; i++)
        tf_buffer_discard(i);
    memset(ht_cache, 0, sizeof(ht_cache));
    elog(LOG, "timeflux: writer subsystem shut down");
}

/* ---------- internal helpers ---------- */

/*
 * Grow the shard's row array by doubling its capacity.
 */
static void buffer_shard_grow(TfBufferShard *shard)
{
    int new_max = shard->max_rows ? shard->max_rows * 2 : 4096;
    shard->rows = (TfBufferedRow *) realloc(shard->rows,
                                             new_max * sizeof(TfBufferedRow));
    if (shard->rows == NULL)
        ereport(ERROR, (errmsg("timeflux: out of memory growing buffer shard")));
    shard->max_rows = new_max;
}

/*
 * Approximate per-row overhead (struct + heap-allocated string fields).
 */
static Size row_overhead(const TfBufferedRow *row)
{
    return sizeof(TfBufferedRow)
        + (row->tuple ? HEAPTUPLESIZE + row->tuple->t_len : 0)
        + (row->min_tuple ? row->min_tuple->t_len : 0)
        + row->tuple_len + 1;
}

static int tf_effective_write_buffer_rows(void)
{
    static int cached_rows = 0;
    static uint32 refresh_counter = 0;

    if (cached_rows <= 0 || ((++refresh_counter & 1023U) == 0)) {
        const char *value = GetConfigOption("timeflux.write_buffer_rows", true, false);
        if (value != NULL && value[0] != '\0') {
            int parsed = atoi(value);
            if (parsed > 0) {
                cached_rows = parsed;
            }
        }
    }
    return cached_rows > 0 ? cached_rows : timeflux_write_buffer_rows;
}

static HeapTuple tf_heap_tuple_malloc_copy(HeapTuple src)
{
    if (src == NULL || src->t_data == NULL) {
        return NULL;
    }

    Size len = HEAPTUPLESIZE + src->t_len;
    HeapTuple dst = (HeapTuple) malloc(len);
    if (dst == NULL) {
        ereport(ERROR, (errmsg("timeflux: out of memory copying tuple")));
    }
    memcpy(dst, src, sizeof(HeapTupleData));
    dst->t_data = (HeapTupleHeader) ((char *) dst + HEAPTUPLESIZE);
    memcpy(dst->t_data, src->t_data, src->t_len);
    return dst;
}

static MinimalTuple tf_minimal_tuple_malloc_copy(HeapTuple src)
{
    if (src == NULL || src->t_data == NULL || src->t_len <= MINIMAL_TUPLE_OFFSET) {
        return NULL;
    }
    uint32 len = src->t_len - MINIMAL_TUPLE_OFFSET;
    MinimalTuple dst = (MinimalTuple) malloc(len);
    if (dst == NULL) {
        ereport(ERROR, (errmsg("timeflux: out of memory copying minimal tuple")));
    }
    memcpy(dst, (char *)src->t_data + MINIMAL_TUPLE_OFFSET, len);
    dst->t_len = len;
    return dst;
}

static int32 tf_hash_device_datum(Datum dev_datum, Oid device_type)
{
    if (device_type == INT4OID) {
        return DatumGetInt32(dev_datum);
    }

    Oid typoutput;
    bool typIsVarlena;
    getTypeOutputInfo(device_type, &typoutput, &typIsVarlena);
    char *device_text = OidOutputFunctionCall(typoutput, dev_datum);
    text *dev_text_datum = cstring_to_text(device_text);
    int32 device_hash = DatumGetInt32(
        DirectFunctionCall1(hashtext, PointerGetDatum(dev_text_datum)));
    pfree(dev_text_datum);
    pfree(device_text);
    return device_hash;
}

static char *tf_tuple_to_tsv(HeapTuple tuple, TupleDesc tupdesc, int *tuple_len)
{
    StringInfoData tsv;
    initStringInfo(&tsv);

    for (int i = 0; i < tupdesc->natts; i++) {
        Form_pg_attribute attr = TupleDescAttr(tupdesc, i);
        if (attr->attisdropped) {
            continue;
        }
        if (i > 0) {
            appendStringInfoChar(&tsv, '\t');
        }

        bool isnull;
        Datum val = heap_getattr(tuple, i + 1, tupdesc, &isnull);
        if (!isnull) {
            Oid typoutput;
            bool typIsVarlena;
            getTypeOutputInfo(attr->atttypid, &typoutput, &typIsVarlena);
            char *str = OidOutputFunctionCall(typoutput, val);
            appendStringInfoString(&tsv, str);
            pfree(str);
        }
    }

    if (tuple_len) {
        *tuple_len = tsv.len;
    }
    return tsv.data;
}

static void tf_validate_batch_tupledesc(TupleDesc expected, TupleDesc actual)
{
    if (expected->natts != actual->natts) {
        ereport(ERROR,
            (errmsg("timeflux.ingest_query: query returned %d columns, expected %d",
                    actual->natts, expected->natts)));
    }

    for (int i = 0; i < expected->natts; i++) {
        Form_pg_attribute exp = TupleDescAttr(expected, i);
        Form_pg_attribute got = TupleDescAttr(actual, i);
        if (exp->attisdropped || got->attisdropped) {
            continue;
        }
        if (exp->atttypid != got->atttypid) {
            ereport(ERROR,
                (errmsg("timeflux.ingest_query: column %d type mismatch", i + 1)));
        }
    }
}

/* Forward declarations for helpers defined later in this file. */
static int tf_buffered_row_cmp(const void *a, const void *b);
static int tf_flush_rows_to_rowstore(TfBackendBuffer *buf,
                                     TfBufferedRow *drained, int n);

/* ========================================================================
 * Buffer-pool API
 * ======================================================================== */

TfBackendBuffer *tf_buffer_get(int backend_id, int32 hypertable_id,
                                 Oid row_relid, int num_shards)
{
    if (backend_id < 0 || backend_id >= TF_MAX_BACKENDS)
        return NULL;

    /*
     * Register the ABORT callback for THIS backend thread.
     *
     * openGauss is multi-threaded (all backends share one process), and every
     * thread has its own XactCallback chain.  Using a plain static bool would
     * skip registration for every backend after the first, silently leaking
     * buffered rows when a transaction rolls back.  __thread makes the flag
     * per-thread so each backend registers once.
     */
    if (!xact_callback_registered) {
        RegisterXactCallback(tf_writer_xact_callback, NULL);
        xact_callback_registered = true;
    }

    TfBackendBuffer *buf = buffer_registry[backend_id];
    TransactionId xid = tf_writer_current_xid();

    /* Already have a buffer for this hypertable? */
    if (buf != NULL && buf->hypertable_id == hypertable_id && buf->owner_xid == xid)
        return buf;

    /* Different hypertable or stale transaction — discard old buffer first. */
    if (buf != NULL)
        tf_buffer_discard(backend_id);

    /*
     * Allocate buffer and all its shards/rows with malloc() so they survive
     * across trigger calls.  palloc() memory from a trigger context is freed
     * when the trigger returns; malloc() memory persists for the backend lifetime.
     */
    buf = (TfBackendBuffer *) calloc(1, sizeof(TfBackendBuffer));
    if (buf == NULL)
        ereport(ERROR, (errmsg("timeflux: out of memory allocating buffer")));
    /*
     * Derive the hot-delta table OID from the row-store table name.
     * Row table is named "{src}_row", delta table is "{src}_delta".
     */
    {
        char *row_name = get_rel_name(row_relid);
        Oid   delta_oid = InvalidOid;
        if (row_name != NULL) {
            int  row_len = strlen(row_name);
            /* Strip trailing "_row" and append "_delta" */
            if (row_len > 4 && strcmp(row_name + row_len - 4, "_row") == 0) {
                char delta_name[NAMEDATALEN];
                int base_len = row_len - 4;
                memcpy(delta_name, row_name, base_len);
                strcpy(delta_name + base_len, "_delta");
                Oid ns_oid = get_rel_namespace(row_relid);
                delta_oid = get_relname_relid(delta_name, ns_oid);
            }
            pfree(row_name);
        }
        buf->delta_relid = delta_oid;
    }

    buf->backend_id    = backend_id;
    buf->hypertable_id = hypertable_id;
    buf->row_relid     = row_relid;
    buf->owner_xid     = xid;
    buf->num_shards    = num_shards;
    buf->total_memory  = sizeof(TfBackendBuffer) + num_shards * sizeof(TfBufferShard);
    buf->created_at    = GetCurrentTimestamp();

    buf->shards = (TfBufferShard *) calloc(num_shards, sizeof(TfBufferShard));
    if (buf->shards == NULL)
        ereport(ERROR, (errmsg("timeflux: out of memory allocating buffer shards")));
    for (int i = 0; i < num_shards; i++) {
        buf->shards[i].shard_index = i;
        buf->shards[i].rows = NULL;
        buf->shards[i].num_rows  = 0;
        buf->shards[i].max_rows  = 0;
        buf->shards[i].memory_bytes = sizeof(TfBufferShard);
        buf->shards[i].oldest_ts = 0;
        buf->shards[i].newest_ts = 0;
        buf->shards[i].dirty     = false;
    }

    buffer_registry[backend_id] = buf;

    elog(LOG, "timeflux: backend %d created buffer for hypertable %d "
         "(%d shards, %d hash parts)",
         backend_id, hypertable_id, num_shards, num_shards);

    return buf;
}

void tf_buffer_append(TfBackendBuffer *buf, TimestampTz ts,
                      int32 device_hash, HeapTuple tuple)
{
    if (buf == NULL || buf->num_shards == 0)
        return;

    /* Route to shard */
    int shard_idx = (device_hash & 0x7FFFFFFF) % buf->num_shards;
    TfBufferShard *shard = &buf->shards[shard_idx];

    /* Build sort key: device_hash in high 32 bits, ts lower 32 bits in low 32.
     * This clusters rows by device first, then by time within each device,
     * matching the hash-subpartition scheme of the row-store backing table. */
    int64 sort_key = ((int64)(uint32)device_hash << 32)
                   | (uint32)(ts / USECS_PER_SEC);  /* seconds granularity for ordering */

    /* Grow if needed */
    if (shard->num_rows >= shard->max_rows)
        buffer_shard_grow(shard);

    /* Append now; drain sorts once per batch to avoid per-row memmove. */
    TfBufferedRow *row = &shard->rows[shard->num_rows];
    row->sort_key    = sort_key;
    row->ts          = ts;
    row->device_hash = device_hash;
    row->tuple       = tf_heap_tuple_malloc_copy(tuple);
    row->min_tuple   = NULL;
    row->tuple_text  = NULL;
    row->tuple_len   = 0;

    /* Update stats */
    Size row_sz = row_overhead(row);
    shard->num_rows++;
    shard->memory_bytes += row_sz;
    shard->dirty = true;

    if (shard->num_rows == 1 || ts < shard->oldest_ts)
        shard->oldest_ts = ts;
    if (shard->num_rows == 1 || ts > shard->newest_ts)
        shard->newest_ts = ts;
    if (shard->num_rows == 1)
        shard->first_buffered = GetCurrentTimestamp();  /* wall-clock of first row */

    buf->total_memory += row_sz;
}

static void tf_buffer_append_batch_fast(TfBackendBuffer *buf,
                                        int32 device_hash,
                                        HeapTuple tuple)
{
    if (buf == NULL || buf->num_shards == 0) {
        return;
    }

    int shard_idx = (device_hash & 0x7FFFFFFF) % buf->num_shards;
    TfBufferShard *shard = &buf->shards[shard_idx];
    if (shard->num_rows >= shard->max_rows) {
        buffer_shard_grow(shard);
    }

    TfBufferedRow *row = &shard->rows[shard->num_rows];
    row->sort_key = ((int64)(uint32)device_hash << 32);
    row->ts = 0;
    row->device_hash = device_hash;
    row->tuple = NULL;
    row->min_tuple = tf_minimal_tuple_malloc_copy(tuple);
    row->tuple_text = NULL;
    row->tuple_len = 0;

    Size row_sz = sizeof(TfBufferedRow)
                + (row->min_tuple ? row->min_tuple->t_len : 0)
                + 1;
    shard->num_rows++;
    shard->memory_bytes += row_sz;
    shard->dirty = true;
    if (shard->num_rows == 1) {
        shard->oldest_ts = 0;
        shard->newest_ts = 0;
        shard->first_buffered = GetCurrentTimestamp();
    }
    buf->total_memory += row_sz;
}

static int tf_buffered_row_cmp(const void *left, const void *right)
{
    const TfBufferedRow *a = (const TfBufferedRow *)left;
    const TfBufferedRow *b = (const TfBufferedRow *)right;
    if (a->sort_key < b->sort_key) {
        return -1;
    }
    if (a->sort_key > b->sort_key) {
        return 1;
    }
    if (a->ts < b->ts) {
        return -1;
    }
    if (a->ts > b->ts) {
        return 1;
    }
    return 0;
}

bool tf_buffer_should_flush(TfBackendBuffer *buf, int shard_idx,
                              int *reason)
{
    if (buf == NULL)
        return false;

    TfBufferShard *shard = &buf->shards[shard_idx];

    /* Condition 1: shard row count */
    if (shard->num_rows >= tf_effective_write_buffer_rows()) {
        *reason = 0;  /* TF_FLUSH_SIZE */
        return true;
    }

    /* Condition 2: per-backend total memory */
    Size mem_limit = (Size)timeflux_write_buffer_memory * 1024 * 1024;
    if (buf->total_memory >= mem_limit) {
        *reason = 1;  /* TF_FLUSH_MEMORY */
        return true;
    }

    /* Condition 3: oldest row timeout (wall-clock, not data timestamp) */
    if (shard->first_buffered != 0) {
        TimestampTz now = GetCurrentTimestamp();
        int64 age_us = now - shard->first_buffered;
        if (age_us > (int64)timeflux_write_buffer_timeout * 1000) {
            *reason = 2;  /* TF_FLUSH_TIME */
            return true;
        }
    }

    TfFlushStats stats;
    memset(&stats, 0, sizeof(stats));
    stats.backend_id = buf->backend_id;
    stats.hypertable_oid = buf->row_relid;
    stats.total_buffered_rows = shard->num_rows;
    stats.total_buffered_memory = buf->total_memory;
    if (tf_predictor_should_flush(&stats)) {
        *reason = 3;  /* TF_FLUSH_PREDICTOR */
        return true;
    }

    return false;
}

int tf_buffer_drain_shard(TfBackendBuffer *buf, int shard_idx,
                            TfBufferedRow **out_rows)
{
    if (buf == NULL || shard_idx >= buf->num_shards)
        return 0;

    TfBufferShard *shard = &buf->shards[shard_idx];
    int n = shard->num_rows;

    if (n == 0) {
        *out_rows = NULL;
        return 0;
    }

    /* Transfer ownership to caller */
    *out_rows = shard->rows;
    qsort(*out_rows, n, sizeof(TfBufferedRow), tf_buffered_row_cmp);

    /* Reset shard */
    Size freed = shard->memory_bytes - sizeof(TfBufferShard);
    shard->rows       = NULL;
    shard->num_rows   = 0;
    shard->max_rows   = 0;
    shard->memory_bytes = sizeof(TfBufferShard);
    shard->oldest_ts     = 0;
    shard->newest_ts     = 0;
    shard->first_buffered = 0;
    shard->dirty         = false;

    if (buf->total_memory >= freed) {
        buf->total_memory -= freed;
    }

    return n;
}

void tf_buffer_discard(int backend_id)
{
    if (backend_id < 0 || backend_id >= TF_MAX_BACKENDS)
        return;

    TfBackendBuffer *buf = buffer_registry[backend_id];
    if (buf == NULL)
        return;

    /* Free all rows in all shards */
    for (int i = 0; i < buf->num_shards; i++) {
        TfBufferShard *shard = &buf->shards[i];
        for (int j = 0; j < shard->num_rows; j++) {
            TfBufferedRow *row = &shard->rows[j];
            if (row->tuple) free(row->tuple);
            if (row->min_tuple) free(row->min_tuple);
            if (row->tuple_text) free(row->tuple_text);
        }
        if (shard->rows)
            free(shard->rows);
    }
    if (buf->shards)
        free(buf->shards);
    free(buf);
    buffer_registry[backend_id] = NULL;
}

int tf_buffer_total_dirty_shards(void)
{
    int dirty = 0;
    for (int i = 0; i < TF_MAX_BACKENDS; i++) {
        TfBackendBuffer *buf = buffer_registry[i];
        if (buf == NULL) continue;
        for (int j = 0; j < buf->num_shards; j++)
            if (buf->shards[j].dirty) dirty++;
    }
    return dirty;
}

static int tf_flush_rows_to_rowstore(TfBackendBuffer *buf, TfBufferedRow *drained, int n)
{
    if (buf == NULL || drained == NULL || n <= 0) {
        return 0;
    }

    memset(&last_flush_profile, 0, sizeof(last_flush_profile));
    last_flush_profile.rows = (uint64)n;

    /*
     * Phase 5 hot-delta: flush to the plain-heap delta table (fast path)
     * instead of the partitioned row-store.  Falls back to row_relid if
     * no delta table exists (backward compat).
     */
    Oid   flush_target = OidIsValid(buf->delta_relid) ? buf->delta_relid : buf->row_relid;
    char *tabname = get_rel_name(flush_target);
    char *schema = tabname ? get_namespace_name(get_rel_namespace(flush_target)) : NULL;
    Relation rowrel = NULL;

    if (schema == NULL || tabname == NULL) {
        ereport(ERROR,
            (errmsg("timeflux: cannot resolve flush target relation %u", flush_target)));
    }

    TimestampTz stage_start = GetCurrentTimestamp();
    rowrel = heap_open(flush_target, NoLock);
    TupleDesc rowdesc = RelationGetDescr(rowrel);
    for (int i = 0; i < n; i++) {
        HeapTuple converted = NULL;
        HeapTuple source_tuple = drained[i].tuple;
        if (source_tuple == NULL && drained[i].min_tuple != NULL) {
            converted = heap_tuple_from_minimal_tuple(drained[i].min_tuple);
            source_tuple = converted;
        }
        if (drained[i].tuple_text == NULL && source_tuple != NULL) {
            drained[i].tuple_text = tf_tuple_to_tsv(source_tuple, rowdesc,
                                                    &drained[i].tuple_len);
        }
        if (converted) {
            heap_freetuple(converted);
        }
    }
    heap_close(rowrel, NoLock);
    last_flush_profile.tuple_to_tsv_ms = tf_elapsed_ms(stage_start, GetCurrentTimestamp());

    stage_start = GetCurrentTimestamp();
    if (!tf_wal_append_batch(flush_target, drained, n)) {
        ereport(ERROR,
            (errmsg("timeflux: failed to append batch to private WAL")));
    }
    last_flush_profile.wal_append_ms = tf_elapsed_ms(stage_start, GetCurrentTimestamp());

    const char **tuple_data = (const char **) malloc(sizeof(char *) * n);
    int *tuple_lens = (int *) malloc(sizeof(int) * n);
    if (tuple_data == NULL || tuple_lens == NULL) {
        if (tuple_data) {
            free(tuple_data);
        }
        if (tuple_lens) {
            free(tuple_lens);
        }
        ereport(ERROR,
            (errmsg("timeflux: out of memory preparing batch flush")));
    }
    for (int i = 0; i < n; i++) {
        tuple_data[i] = drained[i].tuple_text;
        tuple_lens[i] = drained[i].tuple_len;
    }
    stage_start = GetCurrentTimestamp();
    if (!tf_tsv_insert_rows(schema, tabname, tuple_data, tuple_lens, n)) {
        free(tuple_data);
        free(tuple_lens);
        ereport(ERROR,
            (errmsg("timeflux: failed to batch flush %d rows to %s.%s", n, schema, tabname)));
    }
    last_flush_profile.rowstore_insert_ms = tf_elapsed_ms(stage_start, GetCurrentTimestamp());
    free(tuple_data);
    free(tuple_lens);

    stage_start = GetCurrentTimestamp();
    tf_wal_checkpoint_current();
    last_flush_profile.checkpoint_ms = tf_elapsed_ms(stage_start, GetCurrentTimestamp());

    if (schema) {
        pfree(schema);
    }
    if (tabname) {
        pfree(tabname);
    }

    for (int i = 0; i < n; i++) {
        if (drained[i].tuple) {
            free(drained[i].tuple);
        }
        if (drained[i].min_tuple) {
            free(drained[i].min_tuple);
        }
        if (drained[i].tuple_text) {
            pfree(drained[i].tuple_text);
        }
    }
    if (drained) {
        free(drained);
    }

    tf_persist_flush_profile();
    return n;
}

static void tf_free_drained_rows(TfBufferedRow *drained, int n)
{
    if (drained == NULL) {
        return;
    }
    for (int i = 0; i < n; i++) {
        if (drained[i].tuple) {
            free(drained[i].tuple);
        }
        if (drained[i].min_tuple) {
            free(drained[i].min_tuple);
        }
        if (drained[i].tuple_text) {
            pfree(drained[i].tuple_text);
        }
    }
    free(drained);
}

static int tf_drain_buffer_all_rows(TfBackendBuffer *buf, TfBufferedRow **out_rows)
{
    *out_rows = NULL;
    if (buf == NULL) {
        return 0;
    }

    TfBufferedRow *all_rows = NULL;
    int all_count = 0;
    for (int j = 0; j < buf->num_shards; j++) {
        TfBufferedRow *drained = NULL;
        int n = tf_buffer_drain_shard(buf, j, &drained);
        if (n > 0) {
            TfBufferedRow *new_rows = (TfBufferedRow *) realloc(
                all_rows, sizeof(TfBufferedRow) * (all_count + n));
            if (new_rows == NULL) {
                tf_free_drained_rows(all_rows, all_count);
                tf_free_drained_rows(drained, n);
                ereport(ERROR,
                    (errmsg("timeflux: out of memory combining flush shards")));
            }
            all_rows = new_rows;
            memcpy(all_rows + all_count, drained, sizeof(TfBufferedRow) * n);
            all_count += n;
            free(drained);
        }
    }

    if (all_count > 0) {
        qsort(all_rows, all_count, sizeof(TfBufferedRow), tf_buffered_row_cmp);
    }
    *out_rows = all_rows;
    return all_count;
}

static int tf_flush_rows_to_wal_only(TfBackendBuffer *buf, TfBufferedRow *drained, int n)
{
    if (buf == NULL || drained == NULL || n <= 0) {
        return 0;
    }

    memset(&last_flush_profile, 0, sizeof(last_flush_profile));
    last_flush_profile.rows = (uint64)n;

    TimestampTz stage_start = GetCurrentTimestamp();
    Relation rowrel = heap_open(buf->row_relid, NoLock);
    TupleDesc rowdesc = RelationGetDescr(rowrel);
    for (int i = 0; i < n; i++) {
        HeapTuple converted = NULL;
        HeapTuple source_tuple = drained[i].tuple;
        if (source_tuple == NULL && drained[i].min_tuple != NULL) {
            converted = heap_tuple_from_minimal_tuple(drained[i].min_tuple);
            source_tuple = converted;
        }
        if (drained[i].tuple_text == NULL && source_tuple != NULL) {
            drained[i].tuple_text = tf_tuple_to_tsv(source_tuple, rowdesc,
                                                    &drained[i].tuple_len);
        }
        if (converted) {
            heap_freetuple(converted);
        }
    }
    heap_close(rowrel, NoLock);
    last_flush_profile.tuple_to_tsv_ms = tf_elapsed_ms(stage_start, GetCurrentTimestamp());

    stage_start = GetCurrentTimestamp();
    if (!tf_wal_append_batch(buf->row_relid, drained, n)) {
        ereport(ERROR,
            (errmsg("timeflux: failed to append batch to private WAL")));
    }
    last_flush_profile.wal_append_ms = tf_elapsed_ms(stage_start, GetCurrentTimestamp());

    stage_start = GetCurrentTimestamp();
    tf_wal_checkpoint_current();
    last_flush_profile.checkpoint_ms = tf_elapsed_ms(stage_start, GetCurrentTimestamp());
    return n;
}

static int tf_flush_one_shard_to_rowstore(TfBackendBuffer *buf, int shard_idx)
{
    TfBufferedRow *drained = NULL;
    int n = tf_buffer_drain_shard(buf, shard_idx, &drained);

    if (n <= 0) {
        return 0;
    }

    return tf_flush_rows_to_rowstore(buf, drained, n);
}

int tf_buffer_flush_all(void)
{
    int total = 0;
    int my_slot = tf_get_existing_backend_slot();

    /*
     * Only flush the CURRENT backend's buffer.
     *
     * Other backends' buffers are owned by their respective threads and must
     * not be touched without synchronization (openGauss is multi-threaded).
     *
     * The previous owner_xid check caused silent data loss: when flush() was
     * called from a new transaction, committed buffers with a different XID
     * were discarded instead of flushed.  XID filtering is unnecessary here
     * because tf_writer_xact_callback already discards buffers on ABORT.
     */
    if (my_slot < 0 || my_slot >= TF_MAX_BACKENDS)
        return 0;

    TfBackendBuffer *buf = buffer_registry[my_slot];
    if (buf == NULL)
        return 0;

    TfBufferedRow *all_rows = NULL;
    int all_count = 0;
    for (int j = 0; j < buf->num_shards; j++) {
        TfBufferedRow *drained = NULL;
        int n = tf_buffer_drain_shard(buf, j, &drained);
        if (n > 0) {
            TfBufferedRow *new_rows = (TfBufferedRow *) realloc(
                all_rows, sizeof(TfBufferedRow) * (all_count + n));
            if (new_rows == NULL) {
                if (all_rows != NULL)
                    free(all_rows);
                if (drained != NULL)
                    free(drained);
                ereport(ERROR,
                    (errmsg("timeflux: out of memory combining flush shards")));
            }
            all_rows = new_rows;
            memcpy(all_rows + all_count, drained, sizeof(TfBufferedRow) * n);
            all_count += n;
            free(drained);
        }
    }
    if (all_count > 0) {
        qsort(all_rows, all_count, sizeof(TfBufferedRow), tf_buffered_row_cmp);
        total += tf_flush_rows_to_rowstore(buf, all_rows, all_count);
    }

    return total;
}

/* ========================================================================
 * timeflux.write_row() — INSTEAD OF INSERT trigger   [Phase 1]
 *
 * For each INSERTed row:
 *   1. Look up the hypertable via the view's relation OID.
 *   2. Extract time-column and device-column values.
 *   3. Serialize the full NEW row to TSV text.
 *   4. Hash the device value; route to the correct buffer shard.
 *   5. Check flush thresholds; if triggered, write to WAL (Phase 2).
 *   6. Return NULL → skip actual insert into the view.
 * ======================================================================== */
PG_FUNCTION_INFO_V1(timeflux_write_row);

Datum timeflux_write_row(PG_FUNCTION_ARGS)
{
    TriggerData *trigdata = (TriggerData *) fcinfo->context;

    if (!CALLED_AS_TRIGGER(fcinfo)) {
        int64 flushed = tf_buffer_flush_all();
        PG_RETURN_INT64(flushed);
    }

    if (!TRIGGER_FIRED_BY_INSERT(trigdata->tg_event))
        ereport(ERROR,
                (errmsg("timeflux.write_row: only INSERT triggers are supported")));

    if (!TRIGGER_FIRED_FOR_ROW(trigdata->tg_event))
        ereport(ERROR,
                (errmsg("timeflux.write_row: must be FOR EACH ROW")));

    Relation  rel     = trigdata->tg_relation;
    TupleDesc tupdesc = RelationGetDescr(rel);
    HeapTuple newtuple = trigdata->tg_newtuple;
    if (newtuple == NULL)
        newtuple = trigdata->tg_trigtuple;
    if (newtuple == NULL) {
        elog(LOG, "timeflux write_row: no tuple data — skipping");
        return PointerGetDatum(NULL);
    }

    /* ── 1. Look up hypertable and cached column metadata ── */
    TfHypertableRow ht;
    int time_attno = InvalidAttrNumber;
    int device_attno = InvalidAttrNumber;
    Oid device_type = InvalidOid;
    if (!tf_get_hypertable_cached(rel, &ht,
                                  &time_attno, &device_attno, &device_type)) {
        ereport(ERROR,
                (errmsg("timeflux.write_row: relation %u is not a registered hypertable",
                        RelationGetRelid(rel))));
    }

    if (time_attno <= 0 || device_attno <= 0) {
        ereport(ERROR,
                (errmsg("timeflux.write_row: missing time/dev columns in relation %u",
                        RelationGetRelid(rel))));
    }

    /* ── 2. Extract the shard routing column; timestamp stays in the tuple. ── */
    TimestampTz ts = 0;
    bool  dev_isnull;
    Datum dev_datum = heap_getattr(newtuple, device_attno, tupdesc, &dev_isnull);
    if (dev_isnull) {
        ereport(ERROR,
                (errmsg("timeflux.write_row: device column \"%s\" must not be NULL",
                        ht.device_column)));
    }

    int32 device_hash = tf_hash_device_datum(dev_datum, device_type);

    /* ── 3. Get or create the per-backend buffer ── */
    int backend_id = tf_get_backend_slot();

    TfBackendBuffer *buf = tf_buffer_get(backend_id, ht.id,
                                           ht.row_relid, ht.num_hash_parts);


    if (buf == NULL) {
        ereport(ERROR,
                (errmsg("timeflux.write_row: failed to get buffer for backend %d",
                        backend_id)));
    }

    /* ── 4. Append the binary tuple; text conversion is deferred to flush. ── */
    tf_buffer_append(buf, ts, device_hash, newtuple);

    /* ── 5. Check flush thresholds ── */
    int shard_idx = (device_hash & 0x7FFFFFFF) % buf->num_shards;
    TfBufferShard *shard = &buf->shards[shard_idx];
    int reason = 0;
    bool should_flush = shard->num_rows >= tf_effective_write_buffer_rows();
    if (!should_flush && ((shard->num_rows & 127) == 0)) {
        should_flush = tf_buffer_should_flush(buf, shard_idx, &reason);
    }


    if (should_flush) {
        tf_flush_one_shard_to_rowstore(buf, shard_idx);
    }

    /*
     * Return NULL: "row handled — skip the actual insert into the view".
     */
    return PointerGetDatum(NULL);
}

/* ========================================================================
 * timeflux.buffer_stats() → setof record   [Phase 1]
 *
 * Returns live buffer statistics: one row per (backend, hypertable, shard).
 * ======================================================================== */
PG_FUNCTION_INFO_V1(timeflux_buffer_stats);

Datum timeflux_buffer_stats(PG_FUNCTION_ARGS)
{
    int active_backends = 0;
    int total_rows = 0;
    Size total_mem = 0;
    int total_dirty = 0;
    TfWalStats wal;

    for (int i = 0; i < TF_MAX_BACKENDS; i++) {
        TfBackendBuffer *buf = buffer_registry[i];
        if (buf == NULL) continue;
        active_backends++;
        for (int j = 0; j < buf->num_shards; j++) {
            total_rows += buf->shards[j].num_rows;
            if (buf->shards[j].dirty) total_dirty++;
        }
        total_mem += buf->total_memory;
    }

    tf_wal_get_stats(&wal);

    char result[512];
    if (total_mem >= 1024)
        snprintf(result, sizeof(result),
            "[timeflux] buffer_stats: backends=%d total_rows=%d "
            "dirty_shards=%d total_mem=%zu KB wal_entries=%llu "
            "wal_bytes=%llu wal_fsyncs=%llu wal_batches=%llu",
            active_backends, total_rows, total_dirty, total_mem / 1024,
            (unsigned long long)wal.entries_written,
            (unsigned long long)wal.bytes_written,
            (unsigned long long)wal.fsync_count,
            (unsigned long long)wal.batch_count);
    else
        snprintf(result, sizeof(result),
            "[timeflux] buffer_stats: backends=%d total_rows=%d "
            "dirty_shards=%d total_mem=%zu B wal_entries=%llu "
            "wal_bytes=%llu wal_fsyncs=%llu wal_batches=%llu",
            active_backends, total_rows, total_dirty, total_mem,
            (unsigned long long)wal.entries_written,
            (unsigned long long)wal.bytes_written,
            (unsigned long long)wal.fsync_count,
            (unsigned long long)wal.batch_count);

    PG_RETURN_TEXT_P(cstring_to_text(result));
}

/* ========================================================================
 * timeflux.flush() → bigint
 *
 * Explicitly drains all backend-local TimeFlux+ buffers owned by this
 * process.  E2E tests use this to make tail batches deterministic without
 * forcing write_buffer_rows=1.
 * ======================================================================== */
PG_FUNCTION_INFO_V1(timeflux_flush);

Datum timeflux_flush(PG_FUNCTION_ARGS)
{
    PG_RETURN_INT64((int64)tf_buffer_flush_all());
}

PG_FUNCTION_INFO_V1(timeflux_flush_profile);

Datum timeflux_flush_profile(PG_FUNCTION_ARGS)
{
    tf_load_flush_profile(&last_flush_profile);
    char result[512];
    snprintf(result, sizeof(result),
        "rows=%llu tuple_to_tsv_ms=%.3f wal_append_ms=%.3f "
        "rowstore_insert_ms=%.3f checkpoint_ms=%.3f",
        (unsigned long long)last_flush_profile.rows,
        last_flush_profile.tuple_to_tsv_ms,
        last_flush_profile.wal_append_ms,
        last_flush_profile.rowstore_insert_ms,
        last_flush_profile.checkpoint_ms);
    PG_RETURN_TEXT_P(cstring_to_text(result));
}

/* ========================================================================
 * timeflux.ingest_query(target regclass, query text) -> bigint
 *
 * Recommended batch ingest path. It executes a read-only SELECT and appends
 * every returned tuple to the TimeFlux buffer in C, avoiding the per-row
 * INSTEAD OF trigger overhead used by the compatibility view path.
 * ======================================================================== */
PG_FUNCTION_INFO_V1(timeflux_ingest_query);

Datum timeflux_ingest_query(PG_FUNCTION_ARGS)
{
    Oid target_oid = PG_GETARG_OID(0);
    char *query = text_to_cstring(PG_GETARG_TEXT_PP(1));
    bool flush_after = PG_NARGS() >= 3 && !PG_ARGISNULL(2) && PG_GETARG_BOOL(2);

    if (query[0] == '\0') {
        int64 flushed = (int64)tf_buffer_flush_all();
        pfree(query);
        PG_RETURN_INT64(flushed);
    }

    Relation rel = heap_open(target_oid, AccessShareLock);
    TupleDesc target_desc = RelationGetDescr(rel);
    TfHypertableRow ht;
    int time_attno = InvalidAttrNumber;
    int device_attno = InvalidAttrNumber;
    Oid device_type = InvalidOid;

    if (!tf_get_hypertable_cached(rel, &ht,
                                  &time_attno, &device_attno, &device_type)) {
        heap_close(rel, AccessShareLock);
        ereport(ERROR,
            (errmsg("timeflux.ingest_query: relation %u is not a registered hypertable",
                    target_oid)));
    }
    if (device_attno <= 0) {
        heap_close(rel, AccessShareLock);
        ereport(ERROR,
            (errmsg("timeflux.ingest_query: missing device column in relation %u",
                    target_oid)));
    }

    int backend_id = tf_get_backend_slot();
    TfBackendBuffer *buf = tf_buffer_get(backend_id, ht.id,
                                         ht.row_relid, ht.num_hash_parts);
    if (buf == NULL) {
        heap_close(rel, AccessShareLock);
        ereport(ERROR,
            (errmsg("timeflux.ingest_query: failed to get buffer for backend %d",
                    backend_id)));
    }

    int rc = SPI_connect();
    if (rc != SPI_OK_CONNECT) {
        heap_close(rel, AccessShareLock);
        ereport(ERROR,
            (errmsg("timeflux.ingest_query: SPI_connect failed with rc=%d", rc)));
    }

    uint64 processed = 0;

    if (flush_after) {
        /* Phase 5 hot-delta: resolve delta table first, fall back to row */
        Oid target_oid = buf->delta_relid;
        if (!OidIsValid(target_oid))
            target_oid = ht.row_relid;

        char *tabname = get_rel_name(target_oid);
        char *schema = tabname ? get_namespace_name(get_rel_namespace(target_oid)) : NULL;
        if (schema == NULL || tabname == NULL) {
            SPI_finish();
            heap_close(rel, AccessShareLock);
            pfree(query);
            ereport(ERROR,
                (errmsg("timeflux.ingest_query: cannot resolve flush target %u",
                        target_oid)));
        }

        StringInfoData insert_sql;
        initStringInfo(&insert_sql);
        appendStringInfo(&insert_sql, "INSERT INTO %s.%s %s",
                         quote_identifier(schema), quote_identifier(tabname), query);

        memset(&last_flush_profile, 0, sizeof(last_flush_profile));
        TimestampTz stage_start = GetCurrentTimestamp();
        rc = SPI_execute(insert_sql.data, false, 0);
        last_flush_profile.rowstore_insert_ms =
            tf_elapsed_ms(stage_start, GetCurrentTimestamp());
        pfree(insert_sql.data);
        if (schema) {
            pfree(schema);
        }
        if (tabname) {
            pfree(tabname);
        }
        if (rc < 0) {
            SPI_finish();
            heap_close(rel, AccessShareLock);
            pfree(query);
            ereport(ERROR,
                (errmsg("timeflux.ingest_query: direct rowstore INSERT failed with rc=%d", rc)));
        }

        processed = SPI_processed;
        last_flush_profile.rows = processed;

        stage_start = GetCurrentTimestamp();
        if (!tf_wal_append_marker_batch(ht.row_relid, (int)processed)) {
            SPI_finish();
            heap_close(rel, AccessShareLock);
            pfree(query);
            ereport(ERROR,
                (errmsg("timeflux.ingest_query: failed to append rowstore marker batch to WAL")));
        }
        last_flush_profile.wal_append_ms =
            tf_elapsed_ms(stage_start, GetCurrentTimestamp());

        stage_start = GetCurrentTimestamp();
        tf_wal_checkpoint_current_nofsync();
        last_flush_profile.checkpoint_ms =
            tf_elapsed_ms(stage_start, GetCurrentTimestamp());
        tf_persist_flush_profile();

        SPI_finish();
        heap_close(rel, AccessShareLock);
        pfree(query);
        PG_RETURN_INT64((int64)processed);
    }

    rc = SPI_execute(query, true, 0);
    if (rc < 0 || SPI_tuptable == NULL) {
        SPI_finish();
        heap_close(rel, AccessShareLock);
        ereport(ERROR,
            (errmsg("timeflux.ingest_query: query execution failed with rc=%d", rc)));
    }

    TupleDesc query_desc = SPI_tuptable->tupdesc;
    tf_validate_batch_tupledesc(target_desc, query_desc);

    processed = SPI_processed;
    for (uint64 i = 0; i < processed; i++) {
        HeapTuple tuple = SPI_tuptable->vals[i];
        int32 device_hash = 0;
        if (buf->num_shards > 1) {
            bool dev_isnull = false;
            Datum dev_datum = heap_getattr(tuple, device_attno, query_desc, &dev_isnull);
            if (dev_isnull) {
                SPI_finish();
                heap_close(rel, AccessShareLock);
                ereport(ERROR,
                    (errmsg("timeflux.ingest_query: device column \"%s\" must not be NULL",
                            ht.device_column)));
            }
            device_hash = tf_hash_device_datum(dev_datum, device_type);
        }
        tf_buffer_append_batch_fast(buf, device_hash, tuple);
    }

    SPI_finish();
    heap_close(rel, AccessShareLock);
    pfree(query);
    PG_RETURN_INT64((int64)processed);
}

/* ========================================================================
 * timeflux.write_row_debug() → trigger   [Phase 0, kept for diagnostics]
 * ======================================================================== */
PG_FUNCTION_INFO_V1(timeflux_write_row_debug);

Datum timeflux_write_row_debug(PG_FUNCTION_ARGS)
{
    TriggerData *trigdata = (TriggerData *) fcinfo->context;

    if (!CALLED_AS_TRIGGER(fcinfo))
        ereport(ERROR,
                (errmsg("timeflux.write_row_debug: must be called as trigger")));

    if (!TRIGGER_FIRED_BY_INSERT(trigdata->tg_event))
        ereport(ERROR,
                (errmsg("timeflux.write_row_debug: only INSERT triggers are supported")));

    if (!TRIGGER_FIRED_FOR_ROW(trigdata->tg_event))
        ereport(ERROR,
                (errmsg("timeflux.write_row_debug: must be a FOR EACH ROW trigger")));

    Relation  rel      = trigdata->tg_relation;
    TupleDesc tupdesc  = RelationGetDescr(rel);

    /*
     * openGauss may place the NEW tuple in either tg_trigtuple or tg_newtuple
     * depending on the version.  Probe both and use whichever is non-NULL.
     */
    HeapTuple newtuple = trigdata->tg_newtuple;
    if (newtuple == NULL)
        newtuple = trigdata->tg_trigtuple;

    if (newtuple == NULL) {
        elog(NOTICE, "write_row_debug: %s.%s — INSERT fired but both "
             "tg_newtuple and tg_trigtuple are NULL (relation is a view?)",
             get_namespace_name(RelationGetNamespace(rel)),
             RelationGetRelationName(rel));
        return PointerGetDatum(NULL);
    }

    /*
     * Build a human-readable debug string:
     *   write_row: public.test_metrics | ts='2026-01-01 ...' | device_id='5' | val='10.5'
     */
    StringInfoData buf;
    initStringInfo(&buf);

    appendStringInfo(&buf, "write_row_debug: %s.%s |",
                     get_namespace_name(RelationGetNamespace(rel)),
                     RelationGetRelationName(rel));

    for (int i = 0; i < tupdesc->natts; i++) {
        Form_pg_attribute attr = TupleDescAttr(tupdesc, i);
        if (attr->attisdropped) continue;

        bool  isnull;
        Datum val = heap_getattr(newtuple, i + 1, tupdesc, &isnull);

        appendStringInfo(&buf, " %s=", NameStr(attr->attname));

        if (isnull) {
            appendStringInfoString(&buf, "NULL");
        } else {
            Oid  typoutput;
            bool typIsVarlena;
            getTypeOutputInfo(attr->atttypid, &typoutput, &typIsVarlena);
            char *str = OidOutputFunctionCall(typoutput, val);
            appendStringInfoString(&buf, str);
            pfree(str);
        }

        if (i < tupdesc->natts - 1)
            appendStringInfoChar(&buf, '|');
    }

    elog(NOTICE, "%s", buf.data);
    pfree(buf.data);

    /*
     * Return NULL: "row has been handled — do not try to insert into the
     * underlying view".  This is the standard INSTEAD OF pattern.
     */
    return PointerGetDatum(NULL);
}

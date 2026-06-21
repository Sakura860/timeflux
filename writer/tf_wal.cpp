/*
 * tf_wal.cpp -- TimeFlux+ private WAL (component a, Phase 2).
 *
 * Full implementation: format, append (thread-safe), scan, CRC32C,
 * crash recovery, and segment management.
 */

#include "timeflux.h"
#include "tf_wal.h"
#include "tf_writer.h"
#include "tf_catalog.h"
#include "tf_partition.h"
#include "tf_tsv.h"

#include "executor/spi.h"
#include "access/htup.h"
#include "access/tupdesc.h"
#include "catalog/pg_type.h"
#include "port/pg_crc32c.h"
#include "utils/builtins.h"
#include "utils/elog.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/timestamp.h"
#include "utils/guc.h"
#include "knl/knl_thread.h"
#include "port.h"

#include <fcntl.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

/* ========================================================================
 * WAL state
 * ======================================================================== */
static char     wal_dir[1024];         /* $DATADIR/timeflux_wal */
static int      wal_fd      = -1;     /* current WAL segment fd */
static int64    wal_offset  = 0;      /* write position in current segment */
static int64    wal_flushed = 0;      /* offset up to which WAL has been flushed to tables */
static int      wal_flushed_segno = 0; /* segment containing wal_flushed */
static int      wal_segno   = 0;      /* current segment number */
static pthread_mutex_t wal_mutex = PTHREAD_MUTEX_INITIALIZER;
static TfWalStats wal_stats;

#define WAL_SEGMENT_SIZE  (64 * 1024 * 1024)   /* 64 MB */
#define WAL_CHECKPOINT_FILE  "tfwal.checkpoint"
#define WAL_STATS_FILE       "tfwal.stats"

/* ---------- forward decls ---------- */
static void wal_write_file_header(int fd);
static void wal_write_checkpoint_unlocked(void);
static void wal_persist_stats_unlocked(void);
static void wal_load_stats_unlocked(void);
static bool wal_append_entry_unlocked(Oid ht_oid, TimestampTz ts, int32 dev_hash,
                                      const char *tuple_data, int tuple_len);
static char *wal_heap_tuple_to_tsv(HeapTuple tuple, TupleDesc tupdesc, int *tuple_len);

static char *wal_heap_tuple_to_tsv(HeapTuple tuple, TupleDesc tupdesc, int *tuple_len)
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
        bool isnull = false;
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

/* ---------- internal helpers ---------- */

/* Build the full path for a WAL segment: wal_dir/tfwal_<segno>.wal */
static void wal_segment_path(int segno, char *out, size_t out_sz)
{
    snprintf(out, out_sz, "%s/tfwal_%d.wal", wal_dir, segno);
}

/* Build the checkpoint file path */
static void wal_ckpt_path(char *out, size_t out_sz)
{
    snprintf(out, out_sz, "%s/" WAL_CHECKPOINT_FILE, wal_dir);
}

static void wal_stats_path(char *out, size_t out_sz)
{
    snprintf(out, out_sz, "%s/" WAL_STATS_FILE, wal_dir);
}

static bool tf_wal_valid_base_dir(const char *path)
{
    return path != NULL &&
           path[0] != '\0' &&
           strcmp(path, "/") != 0 &&
           is_absolute_path(path);
}

bool tf_wal_resolve_directory(char *out, size_t out_sz)
{
    const char *base = GetConfigOption("data_directory", true, false);

    if (!tf_wal_valid_base_dir(base) &&
        tf_wal_valid_base_dir(t_thrd.proc_cxt.DataDir)) {
        base = t_thrd.proc_cxt.DataDir;
    }

    if (!tf_wal_valid_base_dir(base)) {
        base = ".";
    }

    if (snprintf(out, out_sz, "%s/timeflux_wal", base) >= (int)out_sz) {
        elog(WARNING, "timeflux: WAL directory path is too long");
        return false;
    }
    return true;
}

bool tf_wal_ensure_directory(void)
{
    struct stat st;

    if (!tf_wal_resolve_directory(wal_dir, sizeof(wal_dir))) {
        return false;
    }

    if (stat(wal_dir, &st) == 0) {
        if (!S_ISDIR(st.st_mode)) {
            elog(WARNING, "timeflux: WAL path exists but is not a directory: %s", wal_dir);
            return false;
        }
        return true;
    }

    if (mkdir(wal_dir, 0700) != 0) {
        elog(WARNING, "timeflux: cannot create WAL directory %s", wal_dir);
        return false;
    }

    elog(LOG, "timeflux: created WAL directory %s", wal_dir);
    return true;
}

/* ========================================================================
 * Public API
 * ======================================================================== */

bool tf_wal_init(void)
{
    if (!tf_wal_ensure_directory()) {
        return false;
    }

    /* Read checkpoint to know where to start */
    char ckpt_path[1056];
    wal_ckpt_path(ckpt_path, sizeof(ckpt_path));

    FILE *ckpt_f = fopen(ckpt_path, "r");
    if (ckpt_f) {
        if (fscanf(ckpt_f, "%d %ld", &wal_flushed_segno, &wal_flushed) != 2) {
            wal_segno = 0;
            wal_flushed_segno = 0;
            wal_flushed = 0;
        }
        fclose(ckpt_f);
    }

    wal_segno = wal_flushed_segno;
    for (;;) {
        char next_path[1088];
        wal_segment_path(wal_segno + 1, next_path, sizeof(next_path));
        if (access(next_path, F_OK) != 0) {
            break;
        }
        wal_segno++;
    }

    /* Open the current segment (append mode) */
    char path[1088];
    wal_segment_path(wal_segno, path, sizeof(path));
    wal_fd = open(path, O_CREAT | O_RDWR | O_APPEND, 0600);
    if (wal_fd < 0) {
        elog(WARNING, "timeflux: cannot open WAL segment %s", path);
        return false;
    }

    /* Seek to end to determine current offset */
    wal_offset = lseek(wal_fd, 0, SEEK_END);
    if (wal_offset < 0) wal_offset = 0;

    /* Write file header on fresh segment */
    if (wal_offset == 0) {
        wal_write_file_header(wal_fd);
        wal_offset = 8;
    }

    /* Initialise checkpoint for fresh WAL */
    if (wal_flushed == 0 && wal_offset >= 8)
        wal_flushed = 8;  /* skip file header */

    wal_load_stats_unlocked();

    elog(LOG, "timeflux: WAL subsystem ready — dir=%s seg=%d offset=%ld flushed=%d/%ld",
         wal_dir, wal_segno, wal_offset, wal_flushed_segno, wal_flushed);

    return true;
}

void tf_wal_close(void)
{
    pthread_mutex_lock(&wal_mutex);
    if (wal_fd >= 0) {
        fsync(wal_fd);
        close(wal_fd);
        wal_fd = -1;
    }
    pthread_mutex_unlock(&wal_mutex);
    elog(LOG, "timeflux: WAL subsystem closed");
}

/*
 * Write WAL file header (magic + version).
 * Called on first append to a new segment.
 */
static void wal_write_file_header(int fd)
{
    uint32 magic   = TF_WAL_MAGIC;
    uint32 version = TF_WAL_VERSION;
    write(fd, &magic, 4);
    write(fd, &version, 4);
}

static void wal_write_checkpoint_unlocked(void)
{
    char ckpt_path[1056];
    wal_ckpt_path(ckpt_path, sizeof(ckpt_path));
    FILE *ckpt_f = fopen(ckpt_path, "w");
    if (ckpt_f) {
        fprintf(ckpt_f, "%d %ld\n", wal_flushed_segno, wal_flushed);
        fclose(ckpt_f);
    } else {
        elog(WARNING, "timeflux: cannot write WAL checkpoint %s", ckpt_path);
    }
}

static void wal_persist_stats_unlocked(void)
{
    char path[1056];
    wal_stats_path(path, sizeof(path));
    FILE *stats_f = fopen(path, "w");
    if (stats_f) {
        fprintf(stats_f, "%llu %llu %llu %llu\n",
                (unsigned long long)wal_stats.entries_written,
                (unsigned long long)wal_stats.bytes_written,
                (unsigned long long)wal_stats.fsync_count,
                (unsigned long long)wal_stats.batch_count);
        fclose(stats_f);
    }
}

static void wal_load_stats_unlocked(void)
{
    char path[1056];
    wal_stats_path(path, sizeof(path));
    FILE *stats_f = fopen(path, "r");
    if (stats_f) {
        unsigned long long entries = 0;
        unsigned long long bytes = 0;
        unsigned long long fsyncs = 0;
        unsigned long long batches = 0;
        if (fscanf(stats_f, "%llu %llu %llu %llu",
                   &entries, &bytes, &fsyncs, &batches) == 4) {
            wal_stats.entries_written = entries;
            wal_stats.bytes_written = bytes;
            wal_stats.fsync_count = fsyncs;
            wal_stats.batch_count = batches;
        }
        fclose(stats_f);
    }
}

bool tf_wal_append(Oid ht_oid, TimestampTz ts, int32 dev_hash,
                   const char *tuple_data, int tuple_len)
{
    pthread_mutex_lock(&wal_mutex);
    bool ok = wal_append_entry_unlocked(ht_oid, ts, dev_hash, tuple_data, tuple_len);
    if (ok) {
        if (fsync(wal_fd) != 0) {
            ok = false;
            elog(WARNING, "timeflux: WAL fsync failed");
        } else {
            wal_stats.fsync_count++;
            wal_stats.batch_count++;
            wal_persist_stats_unlocked();
        }
    }
    pthread_mutex_unlock(&wal_mutex);
    return ok;
}

bool tf_wal_append_batch(Oid ht_oid, const TfBufferedRow *rows, int nrows)
{
    if (rows == NULL || nrows <= 0) {
        return true;
    }

    pthread_mutex_lock(&wal_mutex);
    bool ok = true;

    uint64 batch_len = 0;
    for (int i = 0; i < nrows; i++) {
        if (rows[i].tuple_text == NULL || rows[i].tuple_len < 0) {
            ok = false;
            break;
        }
        batch_len += sizeof(TfWalEntryHeader) + rows[i].tuple_len;
    }

    /*
     * Fast path: encode the whole batch into one contiguous WAL write when it
     * fits in the current segment. This removes per-row malloc/write overhead
     * from the flush path while preserving the existing on-disk entry format.
     */
    if (ok && batch_len > 0 && batch_len < WAL_SEGMENT_SIZE &&
        wal_fd >= 0 && wal_offset + (int64)batch_len < WAL_SEGMENT_SIZE) {
        uint8 *batch_buf = (uint8 *) malloc(batch_len);
        if (batch_buf == NULL) {
            ok = false;
        } else {
            uint8 *cursor = batch_buf;
            for (int i = 0; i < nrows; i++) {
                uint32 total_len = sizeof(TfWalEntryHeader) + rows[i].tuple_len;
                TfWalEntryHeader *hdr = (TfWalEntryHeader *) cursor;
                hdr->checksum = 0;
                hdr->total_len = total_len;
                hdr->hypertable_oid = ht_oid;
                hdr->ts = rows[i].ts;
                hdr->device_hash = rows[i].device_hash;
                hdr->tuple_len = rows[i].tuple_len;
                memcpy(cursor + sizeof(TfWalEntryHeader),
                       rows[i].tuple_text, rows[i].tuple_len);

                pg_crc32c crc;
                INIT_CRC32C(crc);
                COMP_CRC32C(crc, (char *)&hdr->total_len,
                            total_len - offsetof(TfWalEntryHeader, total_len));
                FIN_CRC32C(crc);
                hdr->checksum = crc;
                cursor += total_len;
            }

            ssize_t written = write(wal_fd, batch_buf, batch_len);
            free(batch_buf);
            if (written != (ssize_t)batch_len) {
                ok = false;
                elog(WARNING, "timeflux: WAL batch write failed: wrote %zd of %llu bytes",
                     written, (unsigned long long)batch_len);
            } else {
                wal_offset += batch_len;
                wal_stats.entries_written += nrows;
                wal_stats.bytes_written += batch_len;
                wal_stats.batch_count++;
                wal_persist_stats_unlocked();
            }
        }
    } else if (ok) {
        for (int i = 0; i < nrows; i++) {
            if (!wal_append_entry_unlocked(ht_oid, rows[i].ts, rows[i].device_hash,
                                           rows[i].tuple_text, rows[i].tuple_len)) {
                ok = false;
                break;
            }
        }
    }

    pthread_mutex_unlock(&wal_mutex);
    return ok;
}

bool tf_wal_append_heap_batch(Oid ht_oid, HeapTuple *tuples,
                              const int32 *device_hashes, int nrows)
{
    if (tuples == NULL || device_hashes == NULL || nrows <= 0) {
        return true;
    }

    pthread_mutex_lock(&wal_mutex);
    bool ok = true;
    uint64 batch_len = 0;
    for (int i = 0; i < nrows; i++) {
        if (tuples[i] == NULL || tuples[i]->t_data == NULL || tuples[i]->t_len <= 0) {
            ok = false;
            break;
        }
        batch_len += sizeof(TfWalEntryHeader) + tuples[i]->t_len;
    }

    if (ok && batch_len > 0 && batch_len < WAL_SEGMENT_SIZE &&
        wal_fd >= 0 && wal_offset + (int64)batch_len >= WAL_SEGMENT_SIZE) {
        if (fsync(wal_fd) == 0) {
            wal_stats.fsync_count++;
        }
        wal_persist_stats_unlocked();
        close(wal_fd);
        wal_segno++;
        wal_offset = 0;
        char path[1088];
        wal_segment_path(wal_segno, path, sizeof(path));
        wal_fd = open(path, O_CREAT | O_RDWR | O_TRUNC, 0600);
        if (wal_fd < 0) {
            ok = false;
            elog(WARNING, "timeflux: cannot create WAL segment %s", path);
        } else {
            wal_write_file_header(wal_fd);
            wal_offset = 8;
        }
    }

    if (ok && batch_len > 0 && batch_len < WAL_SEGMENT_SIZE &&
        wal_fd >= 0 && wal_offset + (int64)batch_len < WAL_SEGMENT_SIZE) {
        uint8 *batch_buf = (uint8 *) malloc(batch_len);
        if (batch_buf == NULL) {
            ok = false;
        } else {
            uint8 *cursor = batch_buf;
            for (int i = 0; i < nrows; i++) {
                uint32 total_len = sizeof(TfWalEntryHeader) + tuples[i]->t_len;
                TfWalEntryHeader *hdr = (TfWalEntryHeader *) cursor;
                hdr->checksum = 0;
                hdr->total_len = total_len;
                hdr->hypertable_oid = ht_oid;
                hdr->ts = 0;
                hdr->device_hash = device_hashes[i];
                hdr->tuple_len = -((int32)tuples[i]->t_len);
                memcpy(cursor + sizeof(TfWalEntryHeader), tuples[i]->t_data, tuples[i]->t_len);

                pg_crc32c crc;
                INIT_CRC32C(crc);
                COMP_CRC32C(crc, (char *)&hdr->total_len,
                            total_len - offsetof(TfWalEntryHeader, total_len));
                FIN_CRC32C(crc);
                hdr->checksum = crc;
                cursor += total_len;
            }

            ssize_t written = write(wal_fd, batch_buf, batch_len);
            free(batch_buf);
            if (written != (ssize_t)batch_len) {
                ok = false;
                elog(WARNING, "timeflux: binary WAL batch write failed: wrote %zd of %llu bytes",
                     written, (unsigned long long)batch_len);
            } else {
                wal_offset += batch_len;
                wal_stats.entries_written += nrows;
                wal_stats.bytes_written += batch_len;
                wal_stats.batch_count++;
                wal_persist_stats_unlocked();
            }
        }
    } else if (ok) {
        ok = false;
        elog(WARNING, "timeflux: binary WAL batch does not fit current segment");
    }

    pthread_mutex_unlock(&wal_mutex);
    return ok;
}

bool tf_wal_append_marker_batch(Oid ht_oid, int nrows)
{
    if (nrows <= 0) {
        return true;
    }

    pthread_mutex_lock(&wal_mutex);
    bool ok = true;
    uint64 batch_len = (uint64)nrows * sizeof(TfWalEntryHeader);

    if (batch_len >= WAL_SEGMENT_SIZE) {
        ok = false;
    }

    if (ok && wal_fd >= 0 && wal_offset + (int64)batch_len >= WAL_SEGMENT_SIZE) {
        if (fsync(wal_fd) == 0) {
            wal_stats.fsync_count++;
        }
        wal_persist_stats_unlocked();
        close(wal_fd);
        wal_segno++;
        wal_offset = 0;
        char path[1088];
        wal_segment_path(wal_segno, path, sizeof(path));
        wal_fd = open(path, O_CREAT | O_RDWR | O_TRUNC, 0600);
        if (wal_fd < 0) {
            ok = false;
            elog(WARNING, "timeflux: cannot create WAL segment %s", path);
        } else {
            wal_write_file_header(wal_fd);
            wal_offset = 8;
        }
    }

    if (ok && wal_fd >= 0) {
        uint8 *batch_buf = (uint8 *) malloc(batch_len);
        if (batch_buf == NULL) {
            ok = false;
        } else {
            uint8 *cursor = batch_buf;
            for (int i = 0; i < nrows; i++) {
                TfWalEntryHeader *hdr = (TfWalEntryHeader *) cursor;
                hdr->checksum = 0;
                hdr->total_len = sizeof(TfWalEntryHeader);
                hdr->hypertable_oid = ht_oid;
                hdr->ts = 0;
                hdr->device_hash = 0;
                hdr->tuple_len = 0;

                pg_crc32c crc;
                INIT_CRC32C(crc);
                COMP_CRC32C(crc, (char *)&hdr->total_len,
                            sizeof(TfWalEntryHeader) - offsetof(TfWalEntryHeader, total_len));
                FIN_CRC32C(crc);
                hdr->checksum = crc;
                cursor += sizeof(TfWalEntryHeader);
            }

            ssize_t written = write(wal_fd, batch_buf, batch_len);
            free(batch_buf);
            if (written != (ssize_t)batch_len) {
                ok = false;
                elog(WARNING, "timeflux: marker WAL batch write failed: wrote %zd of %llu bytes",
                     written, (unsigned long long)batch_len);
            } else {
                wal_offset += batch_len;
                wal_stats.entries_written += nrows;
                wal_stats.bytes_written += batch_len;
                wal_stats.batch_count++;
                wal_persist_stats_unlocked();
            }
        }
    }

    pthread_mutex_unlock(&wal_mutex);
    return ok;
}

void tf_wal_get_stats(TfWalStats *stats)
{
    if (stats == NULL) {
        return;
    }
    pthread_mutex_lock(&wal_mutex);
    wal_load_stats_unlocked();
    *stats = wal_stats;
    pthread_mutex_unlock(&wal_mutex);
}

static bool wal_append_entry_unlocked(Oid ht_oid, TimestampTz ts, int32 dev_hash,
                                      const char *tuple_data, int tuple_len)
{
    /* Rotate segment if needed */
    if (wal_offset >= WAL_SEGMENT_SIZE || wal_fd < 0) {
        if (wal_fd >= 0) {
            fsync(wal_fd);
            wal_stats.fsync_count++;
            wal_persist_stats_unlocked();
            close(wal_fd);
        }
        wal_segno++;
        wal_offset = 0;
        char path[1088];
        wal_segment_path(wal_segno, path, sizeof(path));
        wal_fd = open(path, O_CREAT | O_RDWR | O_TRUNC, 0600);
        if (wal_fd < 0) {
            elog(WARNING, "timeflux: cannot create WAL segment %s", path);
            return false;
        }
        wal_write_file_header(wal_fd);
        wal_offset = 8;  /* after magic+version */
    }

    /* If this is a fresh segment, write file header */
    if (wal_offset == 0) {
        wal_write_file_header(wal_fd);
        wal_offset = 8;
    }

    /* Build WAL entry */
    uint32 total_len = sizeof(TfWalEntryHeader) + tuple_len;
    uint8 *entry_buf = (uint8 *) malloc(total_len);
    if (entry_buf == NULL) {
        return false;
    }

    TfWalEntryHeader *hdr = (TfWalEntryHeader *) entry_buf;
    hdr->checksum       = 0;  /* filled after */
    hdr->total_len      = total_len;
    hdr->hypertable_oid = ht_oid;
    hdr->ts             = ts;
    hdr->device_hash    = dev_hash;
    hdr->tuple_len      = tuple_len;
    memcpy(entry_buf + sizeof(TfWalEntryHeader), tuple_data, tuple_len);

    /* Compute CRC32C over (total_len + payload), store in checksum field */
    pg_crc32c crc;
    INIT_CRC32C(crc);
    COMP_CRC32C(crc, (char *)&hdr->total_len, total_len - offsetof(TfWalEntryHeader, total_len));
    FIN_CRC32C(crc);
    hdr->checksum = crc;

    /* Write to WAL file */
    ssize_t written = write(wal_fd, entry_buf, total_len);
    free(entry_buf);

    if (written != (ssize_t)total_len) {
        elog(WARNING, "timeflux: WAL write failed: wrote %zd of %u bytes",
             written, total_len);
        return false;
    }

    wal_offset += total_len;
    wal_stats.entries_written++;
    wal_stats.bytes_written += total_len;
    wal_persist_stats_unlocked();

    return true;
}

void tf_wal_checkpoint_current(void)
{
    pthread_mutex_lock(&wal_mutex);
    if (wal_fd >= 0 && fsync(wal_fd) == 0) {
        wal_stats.fsync_count++;
    }
    wal_flushed_segno = wal_segno;
    wal_flushed = wal_offset;
    wal_write_checkpoint_unlocked();
    wal_persist_stats_unlocked();
    pthread_mutex_unlock(&wal_mutex);
}

void tf_wal_checkpoint_current_nofsync(void)
{
    pthread_mutex_lock(&wal_mutex);
    wal_flushed_segno = wal_segno;
    wal_flushed = wal_offset;
    wal_write_checkpoint_unlocked();
    wal_persist_stats_unlocked();
    pthread_mutex_unlock(&wal_mutex);
}

int tf_wal_count_pending(void)
{
    pthread_mutex_lock(&wal_mutex);
    int64 pending = (wal_segno == wal_flushed_segno)
        ? (wal_offset - wal_flushed)
        : (wal_offset + WAL_SEGMENT_SIZE * (wal_segno - wal_flushed_segno));
    int count = 0;

    /* Quick scan: count entries between flushed and current offset */
    if (pending > 0 && wal_fd >= 0) {
        /* Estimate by average entry size (~200 bytes) */
        count = (int)(pending / 200);
        if (count < 0) count = 0;
    }

    pthread_mutex_unlock(&wal_mutex);
    return count;
}

/* ========================================================================
 * WAL recovery
 * ======================================================================== */

/*
 * Read one WAL entry at the given file offset.  Returns the entry length
 * on success (caller must free *out_data), or -1 on failure.
 */
static int wal_read_entry(int fd, int64 offset, TfWalEntryHeader *hdr_out,
                          char **out_data)
{
    if (lseek(fd, offset, SEEK_SET) != offset)
        return -1;

    /* Read header */
    ssize_t n = read(fd, hdr_out, sizeof(TfWalEntryHeader));
    if (n != sizeof(TfWalEntryHeader))
        return -1;

    /* Validate */
    if (hdr_out->total_len < sizeof(TfWalEntryHeader) ||
        hdr_out->total_len > 10 * 1024 * 1024)  /* sanity: 10 MB max */
        return -1;

    int data_len = hdr_out->total_len - sizeof(TfWalEntryHeader);
    int payload_len = hdr_out->tuple_len < 0 ? -hdr_out->tuple_len : hdr_out->tuple_len;
    if (data_len != payload_len)
        return -1;

    char *data = (char *) malloc(data_len);
    if (data == NULL) return -1;

    n = read(fd, data, data_len);
    if (n != data_len) {
        free(data);
        return -1;
    }

    /* Verify CRC32C */
    pg_crc32c crc;
    INIT_CRC32C(crc);
    COMP_CRC32C(crc, (char *)&hdr_out->total_len,
                hdr_out->total_len - offsetof(TfWalEntryHeader, total_len));
    FIN_CRC32C(crc);

    if (crc != hdr_out->checksum) {
        elog(WARNING, "timeflux: WAL CRC mismatch at offset %ld", offset);
        free(data);
        return -1;
    }

    *out_data = data;
    return data_len;
}

int tf_wal_recover(void)
{
    int recovered = 0;

    pthread_mutex_lock(&wal_mutex);

    /* Scan each WAL segment from checkpoint position. */
    for (int seg = wal_flushed_segno; seg <= wal_segno; seg++) {
        char path[1088];
        wal_segment_path(seg, path, sizeof(path));

        int fd = open(path, O_RDONLY);
        if (fd < 0) continue;

        struct stat st;
        if (fstat(fd, &st) != 0) { close(fd); continue; }

        int64 start_off = (seg == wal_flushed_segno) ? wal_flushed : 8;
        if (start_off < 8) {
            start_off = 8;
        }
        int64 end_off   = st.st_size;

        elog(LOG, "timeflux: WAL recovery scanning seg %d, offsets %ld → %ld",
             seg, start_off, end_off);

        int64 pos = start_off;
        while (pos < end_off) {
            TfWalEntryHeader hdr;
            char *data = NULL;
            int data_len = wal_read_entry(fd, pos, &hdr, &data);
            if (data_len < 0 || data == NULL) {
                /* Corrupt entry — stop here */
                elog(WARNING, "timeflux: WAL corrupt at seg %d offset %ld — stopping recovery",
                     seg, pos);
                break;
            }

            /* Flush to table via shared helper. Positive tuple_len is legacy TSV;
             * negative tuple_len is binary HeapTupleHeader payload. */
            {
                char *tabname = get_rel_name(hdr.hypertable_oid);
                char *schema  = NULL;
                if (tabname)
                    schema = get_namespace_name(
                        get_rel_namespace(hdr.hypertable_oid));
                if (schema && tabname) {
                    bool ok = false;
                    if (hdr.tuple_len == 0) {
                        ok = true;
                    } else if (hdr.tuple_len > 0) {
                        ok = tf_tsv_insert_row(schema, tabname, data, data_len);
                    } else {
                        Relation rel = heap_open(hdr.hypertable_oid, AccessShareLock);
                        HeapTupleData tuple;
                        memset(&tuple, 0, sizeof(tuple));
                        tuple.t_len = data_len;
                        tuple.t_data = (HeapTupleHeader)data;
                        int tsv_len = 0;
                        char *tsv = wal_heap_tuple_to_tsv(&tuple, RelationGetDescr(rel), &tsv_len);
                        heap_close(rel, AccessShareLock);
                        ok = tf_tsv_insert_row(schema, tabname, tsv, tsv_len);
                        pfree(tsv);
                    }
                    if (ok) {
                        recovered++;
                        elog(LOG, "timeflux: WAL recovered row to ht_oid=%u",
                             hdr.hypertable_oid);
                    }
                }
                if (schema) pfree(schema);
                if (tabname) pfree(tabname);
            }

            pos += hdr.total_len;
            free(data);
        }

        close(fd);
    }

    /* Update checkpoint only after replaying all valid pending records. */
    wal_flushed_segno = wal_segno;
    wal_flushed = wal_offset;
    wal_write_checkpoint_unlocked();

    pthread_mutex_unlock(&wal_mutex);

    elog(LOG, "timeflux: WAL recovery complete — recovered %d rows", recovered);
    return recovered;
}

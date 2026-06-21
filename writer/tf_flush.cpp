/*
 * tf_flush.cpp -- TimeFlux+ flush scheduler (component a, Phase 2-3).
 *
 * Phase 2: WAL→table batch INSERT (incremental flush from last checkpoint).
 * Phase 3: intelligent commit timing + adaptive batching + predictor interface.
 */
#include "timeflux.h"
#include "tf_flush.h"
#include "tf_wal.h"
#include "tf_tsv.h"

#include "executor/spi.h"
#include "port/pg_crc32c.h"
#include "utils/builtins.h"
#include "utils/elog.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"

#include <fcntl.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

/* Predictor callback (component c), or NULL. */
static TfPredictorFlushCallback predictor_cb = NULL;

void tf_register_predictor_callback(TfPredictorFlushCallback cb)
{
    predictor_cb = cb;
    elog(LOG, "timeflux: predictor callback %s",
         cb ? "registered" : "unregistered");
}

bool tf_predictor_should_flush(const TfFlushStats *stats)
{
    return predictor_cb != NULL && predictor_cb(stats);
}

/*
 * tf_flush_wal_to_tables — drain WAL → batch INSERT into row-store partitions.
 *
 * Reads WAL entries from the last checkpoint position, validates CRC32C,
 * resolves the target table name via the OID stored in each entry, and
 * executes SPI INSERT for each row using the shared tf_tsv_insert_row helper.
 *
 * The checkpoint is advanced after each successfully-flushed segment.
 * Returns the number of rows flushed.
 */
int tf_flush_wal_to_tables(void)
{
    char wal_dir[1024];
    if (!tf_wal_ensure_directory() ||
        !tf_wal_resolve_directory(wal_dir, sizeof(wal_dir))) {
        return 0;
    }

    /* ── Read checkpoint ── */
    char ckpt_path[1088];
    snprintf(ckpt_path, sizeof(ckpt_path), "%s/tfwal.checkpoint", wal_dir);

    int  flushed_segno  = 0;
    int64 flushed_offset = 0;
    FILE *ckpt_f = fopen(ckpt_path, "r");
    if (ckpt_f) {
        if (fscanf(ckpt_f, "%d %ld", &flushed_segno, &flushed_offset) != 2)
            flushed_segno = flushed_offset = 0;
        fclose(ckpt_f);
    }

    int total_flushed = 0;

    /* ── Scan WAL segments ── */
    for (int seg = flushed_segno; ; seg++) {
        char seg_path[1088];
        snprintf(seg_path, sizeof(seg_path), "%s/tfwal_%d.wal", wal_dir, seg);

        int fd = open(seg_path, O_RDONLY);
        if (fd < 0) break;                /* no more segments */

        struct stat st;
        if (fstat(fd, &st) != 0) { close(fd); break; }

        int64 start_off = (seg == flushed_segno) ? flushed_offset : 8;
        if (start_off < 8) start_off = 8; /* skip file header */
        int64 end_off = st.st_size;
        int64 pos = start_off;

        /* ── Read and flush each entry ── */
        while (pos + (int64)sizeof(TfWalEntryHeader) <= end_off) {
            if (lseek(fd, pos, SEEK_SET) != pos) break;

            TfWalEntryHeader hdr;
            if (read(fd, &hdr, sizeof(hdr)) != sizeof(hdr)) break;

            /* Basic sanity checks */
            if (hdr.total_len < sizeof(hdr) ||
                hdr.total_len > 10 * 1024 * 1024 ||
                hdr.tuple_len != (int)(hdr.total_len - sizeof(hdr)))
                break;

            char *tuple_data = (char *) malloc(hdr.tuple_len);
            if (tuple_data == NULL) break;

            if (read(fd, tuple_data, hdr.tuple_len) != hdr.tuple_len) {
                free(tuple_data);
                break;
            }

            /* ── CRC32C verification ── */
            pg_crc32c crc;
            INIT_CRC32C(crc);
            COMP_CRC32C(crc, (char *)&hdr.total_len,
                        hdr.total_len - offsetof(TfWalEntryHeader, total_len));
            FIN_CRC32C(crc);

            if (crc == hdr.checksum) {
                /* Resolve target table from OID */
                char *tabname = get_rel_name(hdr.hypertable_oid);
                char *schema  = NULL;
                if (tabname)
                    schema = get_namespace_name(
                        get_rel_namespace(hdr.hypertable_oid));

                if (schema && tabname)
                    if (tf_tsv_insert_row(schema, tabname,
                                          tuple_data, hdr.tuple_len))
                        total_flushed++;

                if (schema) pfree(schema);
                if (tabname) pfree(tabname);
            } else {
                elog(WARNING, "timeflux: WAL CRC mismatch at seg %d offset %ld",
                     seg, pos);
            }

            free(tuple_data);
            pos += hdr.total_len;
        }

        close(fd);

        /* ── Advance checkpoint ── */
        FILE *ckpt_out = fopen(ckpt_path, "w");
        if (ckpt_out) {
            fprintf(ckpt_out, "%d %ld\n", seg, pos);
            fclose(ckpt_out);
        }
    }

    if (total_flushed > 0)
        elog(LOG, "timeflux: flushed %d WAL entries to tables", total_flushed);

    return total_flushed;
}

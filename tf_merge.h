/*
 * tf_merge.h — Phase 5 hot-delta merge worker.
 *
 * Moves rows from the hot-delta heap table (_delta) to the partitioned
 * row-store backing table (_row).  This keeps the delta table small so
 * that writes stay fast, while historical data benefits from partition
 * pruning in the row-store.
 */
#ifndef TF_MERGE_H
#define TF_MERGE_H

#include "postgres.h"

/* One-shot merge: move rows from _delta to _row for one hypertable. */
extern int tf_delta_merge_one(Oid hypertable_relid);

/* Merge all hypertables that have delta tables.  Returns total rows moved. */
extern int tf_delta_merge_all(void);

#endif /* TF_MERGE_H */

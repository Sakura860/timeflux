#ifndef TF_STORAGE_H
#define TF_STORAGE_H

#include "postgres.h"

/*
 * tf_storage -- storage transitions (Phase 4/5).
 *
 * warm->cold row-to-column conversion, unified-view maintenance, and the MOT
 * mirror fallback live here.
 */

/*
 * Demote a chunk from warm (row-store) to cold (column-store).
 *
 *   1. Lazily create the column-store backing table if not yet present.
 *   2. Create the corresponding column-side partition.
 *   3. INSERT...SELECT the warm partition's rows into the cold partition.
 *   4. Verify row counts match.
 *   5. Drop the row-side range partition (the data has moved).
 *   6. Update the chunk to cold / column / read-only and record the codec.
 *   7. Register the column-side chunk in the catalog.
 *
 * Returns true on success.
 */
extern bool tf_demote_chunk_to_cold(int32 chunk_id, const char *codec);

/*
 * Create (or recreate) the unified view for a hypertable, adding the
 * column-store table to the UNION ALL when it exists.
 */
extern bool tf_refresh_unified_view(
    const char *schema_name,
    const char *view_name,
    Oid         row_relid,
    Oid         col_relid);

#endif /* TF_STORAGE_H */

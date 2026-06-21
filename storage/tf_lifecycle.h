#ifndef TF_LIFECYCLE_H
#define TF_LIFECYCLE_H

#include "postgres.h"

/*
 * tf_lifecycle -- background lifecycle daemon (Phase 3).
 *
 * Wakes every timeflux.lifecycle_interval, scans timeflux.chunk, recomputes
 * each chunk's tier from its age, writes the new tier back, and enqueues
 * warm->cold migrations (Phase 4).
 *
 * Tier rules:
 *   age = now() - chunk.range_end
 *   age <  hot_days                -> hot   (row + MOT mirror in Phase 5)
 *   age <  hot_days + warm_days     -> warm  (row, writable)
 *   else                            -> cold  (column, read-only) => demote
 */

/* Perform one lifecycle scan & classification pass. Returns number of
 * chunks whose tier was updated. */
extern int tf_lifecycle_tick(void);

/* SQL-callable wrapper */
extern "C" Datum timeflux_lifecycle_tick(PG_FUNCTION_ARGS);

/*
 * Background worker entry point. Registered in _PG_init (Phase 3).
 * Loops: sleep(lifecycle_interval), then call tf_lifecycle_tick().
 * The worker exits when the postmaster signals shutdown.
 */
extern void tf_lifecycle_worker_main(void);

#endif /* TF_LIFECYCLE_H */

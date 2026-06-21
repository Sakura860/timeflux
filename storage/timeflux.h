#ifndef TIMEFLUX_H
#define TIMEFLUX_H

#include "postgres.h"
#include "fmgr.h"

/*
 * TimeFlux+ : time-series-aware storage manager (component b).
 *
 * Orchestration-layer plugin (no kernel changes): a logical "hypertable" is
 * realised as a row-store backing table (hot+warm) + a column-store backing
 * table (cold) + a unifying view, all bookkept in the timeflux.* catalog and
 * driven by a background lifecycle worker. See contrib/timeflux/CLAUDE.md.
 */

#define TIMEFLUX_SCHEMA              "timeflux"
#define TIMEFLUX_EXTENSION_VERSION   "1.0"

/* Default lifecycle policy -- keep in sync with timeflux.hypertable defaults. */
#define TIMEFLUX_DEFAULT_HOT_DAYS    1
#define TIMEFLUX_DEFAULT_WARM_DAYS   6
#define TIMEFLUX_DEFAULT_COLD_DAYS   30
#define TIMEFLUX_DEFAULT_CODEC       "zstd"

#endif /* TIMEFLUX_H */

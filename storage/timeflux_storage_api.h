#ifndef TIMEFLUX_STORAGE_API_H
#define TIMEFLUX_STORAGE_API_H

#include "postgres.h"
#include "fmgr.h"

extern void timeflux_storage_init(void);
extern void timeflux_storage_fini(void);

extern "C" Datum timeflux_create_timeseries_table(PG_FUNCTION_ARGS);
extern "C" Datum timeflux_ensure_partitions(PG_FUNCTION_ARGS);

#endif /* TIMEFLUX_STORAGE_API_H */

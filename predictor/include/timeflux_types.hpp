// include/timeflux_types.hpp
// Public value types shared between timeflux_predictor worker and external
// consumers. Layout-stable; the byte-level size of each struct is part of the
// shmem ABI.
#pragma once

#include <cstdint>

namespace timeflux::predictor {

using oid_t   = uint32_t;
using ts_us   = int64_t;     // microsecond timestamp
using version_t = uint32_t;  // monotonic version counter (atomic)

enum class CompressionAlgo : uint8_t { NONE = 0, LZ4 = 1, ZSTD = 2 };
enum class DecisionFreshness : uint8_t { FRESH = 0, STALE = 1, DEAD = 2 };

// 1s frame written by Collector::tick() into MetricRing.
struct MetricFrame {
    ts_us   ts;
    double  rows_per_table[256];
    double  query_counts[3];   // 0=read 1=write 2=scan
    double  cpu_pct;
    double  io_pct;
    double  mem_pressure;
    double  hot_hit_ratio;
    uint64_t flags;            // bitwise OR of MetricFrameFlag values
};

// 5s frame written by Predictor::tick() into ForecastRing.
struct ForecastFrame {
    ts_us   ts;
    double  global_write_pred[60];
    double  global_query_pred[60];
    double  hot_write_pred[16][60];
    uint8_t peak_label;        // 0=idle 1=write_peak 2=query_peak
};

// 1s slot written by AdvisorBatch.
struct BatchDecision {
    version_t version;
    uint32_t  batch_size;
    uint32_t  commit_delay_ms;
    ts_us     valid_until_us;
    DecisionFreshness fresh;
};

// 60s slot written by AdvisorPartition.
struct PartitionDecision {
    struct OnePartition {
        oid_t            part_oid;
        CompressionAlgo  algo;
        uint8_t          level;
        bool             to_columnar;
    };
    version_t     version;
    OnePartition  items[256];
    uint16_t      n;
    ts_us         valid_until_us;
    DecisionFreshness fresh;
};

// 5min slot written by AdvisorTable.
struct TableDecision {
    struct OneTable {
        oid_t   table_oid;
        uint32_t hot_ttl_minutes;
        bool    migration_recommended;
    };
    version_t  version;
    OneTable   items[64];
    uint16_t   n;
    ts_us      valid_until_us;
    DecisionFreshness fresh;
};

// Worker exit code + tick wall-clock + stale flag. Updated by main loop
// and read by HealthRecovery (F016). F014 adds the `expired[3]` field
// for the staleness check's cached output (index 0=batch, 1=partition,
// 2=table). The cached `expired[3]` is updated by
// check_staleness_and_update_health() at the end of run_tick. F014's
// tfp.status() SQL function does NOT read the cache — it computes
// freshness on-the-fly from last_tick_us[] and GetCurrentTimestamp()
// (see ReadHealthSnapshotV2 in src/timeflux_sql.cpp) because the
// cache is zero-init on a fresh server and would otherwise report
// FRESH before any tick has run. The cached `expired[3]` is preserved
// for F016's potential use.
struct HealthFlags {
    ts_us     last_tick_us[5];     // collector_1s, batch_1s, predictor_5s, partition_60s, table_300s
    int32_t   exit_code;           // 0 while running; non-zero after worker exit
    ts_us     exit_ts;             // 0 while running
    bool      stale_mode;          // set by F016 after 30s post-exit with no relaunch
    bool      expired[3];          // F014: per-slot staleness cache.
                                   //   expired[0] = batch     (last_tick_us[1], period 1s)
                                   //   expired[1] = partition (last_tick_us[3], period 60s)
                                   //   expired[2] = table     (last_tick_us[4], period 300s)
                                   //   true if (now - tier_last_tick) > 3 * period
    uint8_t   _pad[4];             // trailing pad (was _pad[7] before F014 added expired[3])
};

// Cumulative per-table access heat. Written by Collector, read by AdvisorTable.
struct HeatMap {
    struct Entry {
        oid_t  table_oid;
        double heat;
    };
    Entry entries[256];
    uint16_t   n;
    version_t  version;
};

// ---- ABI size pins (shmem contract) --------------------------------------
// These pins are the shmem ABI. Changing any of these values without bumping
// the ABI version (F003 will wire the check) is a hard error.
static_assert(sizeof(MetricFrame)        == 2120, "MetricFrame ABI drift");
static_assert(sizeof(ForecastFrame)      == 8656, "ForecastFrame ABI drift");
static_assert(sizeof(BatchDecision)      ==   32, "BatchDecision ABI drift");
static_assert(sizeof(PartitionDecision)  == 2072, "PartitionDecision ABI drift");
static_assert(sizeof(TableDecision)      ==  792, "TableDecision ABI drift");
static_assert(sizeof(HealthFlags)        ==   64, "HealthFlags ABI drift");
static_assert(sizeof(HeatMap)            == 4104, "HeatMap ABI drift");

}  // namespace timeflux::predictor

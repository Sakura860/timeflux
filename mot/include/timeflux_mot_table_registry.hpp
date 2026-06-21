// include/timeflux_mot_table_registry.hpp
// Per-backend read-through cache for source-table → MirrorRecord lookup.
//
// Single by_source_ map; find_by_mirror does an O(n) reverse scan
// (harness F002 §step 3). The reverse scan is fine for the spec-capped
// 32 mirrors (kDefaultMaxMirrors); we explicitly avoid a second
// source_to_mirror_ map to keep the cache compact.
//
// lazy_load() is a pure-C++ no-op. The SPI catalog scan lives in
// src/timeflux_mot_table_registry_og.cpp::load_table_registry_from_catalog
// and is invoked by the tfp_mot.refresh_cache() SQL function. The guard
// `if (!loaded_) lazy_load();` is added inside find_by_source / find_by_mirror /
// all_sources at the point where it becomes necessary.
//
// Pure C++17; no postgres.h.
#pragma once

#include "timeflux_mot_types.hpp"

#include <cstddef>
#include <unordered_map>
#include <vector>

namespace timeflux::mot {

class TableRegistry {
public:
    TableRegistry();
    ~TableRegistry();

    // Refresh: DBA-invoked invalidation (tfp_mot.refresh_cache()).
    // In M0 this just clears the map and resets the loaded flag.
    void refresh();

    // Lookup: returns nullptr if no MirrorRecord matches.
    const MirrorRecord* find_by_source(oid_t source_oid) const;
    const MirrorRecord* find_by_mirror(oid_t mirror_oid) const;

    // Enumerate all source OIDs currently cached.
    std::vector<oid_t> all_sources() const;

    // Drop all entries (used by SchemaSyncer in F013).
    void clear();

    // Add or replace a record. Used by MirrorManager's transition() to
    // keep the persisted snapshot in sync with state_ (M1 spec §Public
    // interfaces: state_ is authoritative; TableRegistry is the snapshot).
    void add_or_replace_record(MirrorRecord rec);

    // Remove an entry. Used by unregister_source and by the F013 drop
    // hook path. No-op if the OID is unknown.
    void remove(oid_t source_oid);

    // Current entry count. Mirrors are spec-capped at
    // kDefaultMaxMirrors=32 (F014's prune_to_fit uses this).
    size_t size() const;

    // Lazily populate from pg_foreign_table. In the pure-C++ build this
    // is a no-op (the SPI scan lives in the _og TU); unit tests use it
    // to verify the laziness contract without spinning up SPI.
    void lazy_load();

private:
    std::unordered_map<oid_t, MirrorRecord> by_source_;
    bool loaded_ = false;
};

// SPI helper: scan pg_foreign_table + pg_class and populate `reg` with
// one MirrorRecord per row that has a tfp_mot_mirror_source option.
// Defined in src/timeflux_mot_table_registry_og.cpp. Returns the
// number of records loaded.
int load_table_registry_from_catalog(TableRegistry* reg);

}  // namespace timeflux::mot

// src/timeflux_mot_table_registry.cpp
// Pure-C++ method bodies for the per-backend cache. The SPI catalog scan
// lives in src/timeflux_mot_table_registry_og.cpp::load_table_registry_from_catalog
// (called by tfp_mot.refresh_cache()). The `if (!loaded_) lazy_load();`
// guard inside the lookups is added in a later feature. For now, the
// methods just operate on whatever is in by_source_ (seeded by
// add_or_replace_record in unit tests, populated by the SPI scan in
// production).
#include "timeflux_mot_table_registry.hpp"

namespace timeflux::mot {

TableRegistry::TableRegistry() = default;
TableRegistry::~TableRegistry() = default;

void TableRegistry::refresh() {
    // DBA-invoked invalidation. F007 will re-trigger lazy_load on the
    // next find_*. For M0 just drop everything.
    by_source_.clear();
    loaded_ = false;
}

const MirrorRecord* TableRegistry::find_by_source(oid_t source_oid) const {
    auto it = by_source_.find(source_oid);
    if (it == by_source_.end()) {
        return nullptr;
    }
    return &it->second;
}

const MirrorRecord* TableRegistry::find_by_mirror(oid_t mirror_oid) const {
    // O(n) reverse scan; the spec caps mirrors at kDefaultMaxMirrors=32,
    // so even worst-case this is 32 comparisons.
    for (const auto& kv : by_source_) {
        if (kv.second.mirror_oid == mirror_oid) {
            return &kv.second;
        }
    }
    return nullptr;
}

std::vector<oid_t> TableRegistry::all_sources() const {
    std::vector<oid_t> out;
    out.reserve(by_source_.size());
    for (const auto& kv : by_source_) {
        out.push_back(kv.first);
    }
    return out;
}

void TableRegistry::clear() {
    by_source_.clear();
    loaded_ = false;
}

void TableRegistry::add_or_replace_record(MirrorRecord rec) {
    by_source_[rec.source_oid] = rec;
}

void TableRegistry::remove(oid_t source_oid) {
    by_source_.erase(source_oid);
}

size_t TableRegistry::size() const {
    return by_source_.size();
}

void TableRegistry::lazy_load() {
    // F007: this method is a pure-C++ no-op. The SPI scan that
    // populates from pg_foreign_table lives in
    // src/timeflux_mot_table_registry_og.cpp::load_table_registry_from_catalog,
    // which the tfp_mot.refresh_cache() SQL function invokes. The
    // TableRegistry class itself stays pure C++ (no postgres.h) so
    // unit tests can instantiate it freely.
    //
    // Marking loaded_=true here means subsequent find_*/all_sources
    // calls return whatever was seeded by add_or_replace_record
    // (i.e. the unit-test path) without re-attempting a load.
    loaded_ = true;
}

}  // namespace timeflux::mot

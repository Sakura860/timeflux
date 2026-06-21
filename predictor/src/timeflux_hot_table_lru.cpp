// src/timeflux_hot_table_lru.cpp
// Hot-table LRU implementation. See header for the full admission
// rule. No postgres.h — the M2 boundary forbids openGauss headers.
#include "timeflux_hot_table_lru.hpp"

#include <cmath>
#include <cstdio>

namespace timeflux::predictor {

HotTableLRU::HotTableLRU(std::size_t capacity) {
    if (capacity == 0 || capacity > kCapacity) {
        // Defensive clamp. The M2 spec only documents the happy-path
        // ctor (capacity in [1, kCapacity]); the unit test does not
        // exercise the rejection path. We still guard so a future
        // caller passing 0 or UINT64_MAX doesn't silently corrupt
        // the LRU.
        std::fprintf(stderr,
                     "[WARN] HotTableLRU: capacity=%zu out of range "
                     "[1, %zu]; clamping to %zu.\n",
                     capacity, kCapacity, kCapacity);
        capacity_ = kCapacity;
    } else {
        capacity_ = capacity;
    }
    // current_tick_ stays at 0. entries_ stays default-constructed
    // (oid=0, heat=0.0, last_touched=-1, present=false).
}

void HotTableLRU::tick() {
    ++current_tick_;
}

void HotTableLRU::touch(oid_t table_oid, double heat) {
    // Branch 1: non-finite heat → WARNING + skip. Consistent with
    // F004's HoltWinters NaN/Inf guard (defensive at the algorithm
    // boundary; F008 may wrap the call site with ereport if needed).
    if (!std::isfinite(heat)) {
        std::fprintf(stderr,
                     "[WARN] HotTableLRU: non-finite heat (=%g) for "
                     "oid=%u; touch skipped.\n",
                     heat, table_oid);
        return;
    }

    // Branch 2: oid already present → update in place, mark MRU.
    for (std::size_t i = 0; i < kCapacity; ++i) {
        Entry& e = entries_[i];
        if (e.present && e.oid == table_oid) {
            e.heat = heat;
            e.last_touched = current_tick_;
            return;
        }
    }

    // Branch 3: heat below threshold → not hot enough, skip.
    if (heat < kHeatThreshold) {
        return;
    }

    // Branch 4: a slot within the active capacity is free → insert.
    for (std::size_t i = 0; i < capacity_; ++i) {
        Entry& e = entries_[i];
        if (!e.present) {
            e.oid = table_oid;
            e.heat = heat;
            e.last_touched = current_tick_;
            e.present = true;
            return;
        }
    }

    // Branch 5: LRU is full. Find the coldest (lowest heat; tie-break
    // by oldest last_touched, matching the LRU class name). If the
    // new heat beats the coldest, evict + insert (with WARNING).
    std::size_t coldest_idx = 0;
    for (std::size_t i = 1; i < capacity_; ++i) {
        const Entry& a = entries_[i];
        const Entry& b = entries_[coldest_idx];
        if (a.heat < b.heat ||
            (a.heat == b.heat && a.last_touched < b.last_touched)) {
            coldest_idx = i;
        }
    }
    const Entry& coldest = entries_[coldest_idx];
    if (heat > coldest.heat) {
        std::fprintf(stderr,
                     "[WARN] HotTableLRU: evicting cold table oid=%u "
                     "(heat=%g) to admit oid=%u (heat=%g).\n",
                     coldest.oid, coldest.heat, table_oid, heat);
        Entry& slot = entries_[coldest_idx];
        slot.oid = table_oid;
        slot.heat = heat;
        slot.last_touched = current_tick_;
        slot.present = true;
    }
    // else: new table is not hotter than the coldest; do not insert.
}

bool HotTableLRU::is_hot(oid_t table_oid) const {
    for (std::size_t i = 0; i < capacity_; ++i) {
        const Entry& e = entries_[i];
        if (e.present && e.oid == table_oid) {
            // Strict less-than: elapsed == kHotGraceTicks is cold.
            return (current_tick_ - e.last_touched) < kHotGraceTicks;
        }
    }
    return false;  // not present (or never touched)
}

std::array<oid_t, HotTableLRU::kCapacity> HotTableLRU::snapshot() const {
    std::array<oid_t, kCapacity> out{};
    for (std::size_t i = 0; i < kCapacity; ++i) {
        // Unused slots (present == false) emit 0, which never collides
        // with a real table oid in practice.
        out[i] = entries_[i].present ? entries_[i].oid : oid_t{0};
    }
    return out;
}

void HotTableLRU::remove(oid_t table_oid) {
    for (std::size_t i = 0; i < kCapacity; ++i) {
        Entry& e = entries_[i];
        if (e.present && e.oid == table_oid) {
            // Reset the slot to default. Same state as a never-touched
            // entry: present=false so a future touch(oid, ...) can
            // re-admit cleanly, oid=0 / heat=0 / last_touched=-1 so
            // any stale read of the slot returns "empty".
            e.oid           = 0;
            e.heat          = 0.0;
            e.last_touched  = -1;
            e.present       = false;
            return;
        }
    }
    // Not found: no-op. The method is idempotent — calling it on
    // an already-removed or never-touched oid is safe.
}

}  // namespace timeflux::predictor

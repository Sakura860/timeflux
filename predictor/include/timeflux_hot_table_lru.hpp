// include/timeflux_hot_table_lru.hpp
// Hot-table LRU keyed on oid_t. Pure C++ — no openGauss dependency,
// no globals, no thread-local state. Independently testable with
// bare g++.
//
// Capacity is fixed at kCapacity = 16 (the F002 GUC default +
// the M2 spec's hard-coded snapshot width). The ctor takes a
// capacity argument so tests can exercise eviction with a smaller
// N (e.g. 3) — but the ctor's capacity is validated to be <=
// kCapacity and the public `snapshot()` always returns 16-wide
// (zero-padded for unused slots).
//
// Admission rule (touch):
//   1. heat not finite → WARNING + skip (defensive; matches F004's
//      NaN/Inf guard policy).
//   2. oid already present → update heat + last_touched = current.
//   3. oid not present, heat < kHeatThreshold → skip (not hot enough).
//   4. oid not present, heat >= kHeatThreshold, LRU has free slot →
//      insert as new entry.
//   5. oid not present, heat >= kHeatThreshold, LRU is full:
//        - Find the coldest entry (lowest heat; tie-break by oldest
//          last_touched, matching the class's LRU name).
//        - If new heat > coldest heat → evict coldest, insert new
//          (WARNING logged once per eviction).
//        - Else → skip (new table is not hotter than the coldest).
//
// is_hot rule:
//   Present in the LRU AND (current_tick - last_touched) < kHotGraceTicks.
//   A never-touched oid (last_touched == -1) is never hot.
//
// Threshold values match the F002 GUC defaults:
//   guc_hot_table_lru_capacity  = 16
//   guc_hot_table_heat_threshold = 0.1
// The M2 boundary forbids GUC reads, so the values are compiled in
// (consistent with F005's CompressionChooser pattern). F006 stays
// purely a data structure; F008 will wire the GUC inline variables
// at the call site if a runtime override is ever needed.
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>

#include "timeflux_types.hpp"

namespace timeflux::predictor {

class HotTableLRU {
public:
    // Compile-time max. The ctor's `capacity` arg can be smaller
    // (for tests / future tuning) but the public snapshot() always
    // returns 16-wide. capacity is validated to be in [1, kCapacity].
    static constexpr std::size_t kCapacity = 16;

    // How many ticks of inactivity before an entry is no longer "hot".
    // 3 matches the F006 spec: "is_hot(oid)：连续 3 个 tick 未 touch
    // → 翻 false". Strict less-than semantics: elapsed == 3 is cold.
    static constexpr int kHotGraceTicks = 3;

    // Construct an empty LRU with the given capacity (default
    // kCapacity). Capacity must be in [1, kCapacity] — out-of-range
    // values are clamped to kCapacity with a stderr WARNING
    // (defensive; the M2 spec only documents the happy-path ctor).
    explicit HotTableLRU(std::size_t capacity = kCapacity);

    // Advance the internal tick counter. Called once per worker
    // main-loop iteration. Spec extension (see plan note): the M2
    // spec lists 4 public methods but requires "连续 3 个 tick 未
    // touch → 翻 false" — tick() exposes the loop-iteration boundary
    // so the unit test can drive the grace window deterministically.
    void tick();

    // Update the heat for table_oid. See file-header comment for the
    // full 5-branch admission rule.
    void touch(oid_t table_oid, double heat);

    // True iff table_oid is present in the LRU AND was touched
    // within the last kHotGraceTicks ticks. A never-touched oid is
    // not hot. An oid that was touched kHotGraceTicks or more ticks
    // ago is not hot (strict less-than).
    bool is_hot(oid_t table_oid) const;

    // Return a 16-wide array of the currently-held oids in backing-
    // store order (NOT recency order). Unused slots are 0. Callers
    // can iterate the array looking for non-zero oids.
    std::array<oid_t, kCapacity> snapshot() const;

    // Remove the entry for table_oid. After this call, is_hot(oid)
    // returns false, the oid does not appear in snapshot(), and the
    // backing-store slot is reset to default (present=false, oid=0,
    // heat=0, last_touched=-1) so a future touch(oid, ...) can
    // re-admit it. Idempotent: calling remove() on an oid that is
    // not present is a no-op. Used by F011 (AdvisorTable) to evict
    // tables that have been DROPped from pg_class.
    void remove(oid_t table_oid);

private:
    // Heat threshold for promotion. Matches the F002 GUC default
    // (guc_hot_table_heat_threshold = 0.1). Strict greater-than-or-
    // equal semantics: heat == threshold is admitted.
    static constexpr double kHeatThreshold = 0.1;

    // One slot in the fixed-size backing store. `present` is needed
    // to distinguish a slot holding oid 0 from an unused slot.
    struct Entry {
        oid_t   oid = 0;
        double  heat = 0.0;
        int64_t last_touched = -1;  // -1 = never touched
        bool    present = false;
    };

    std::array<Entry, kCapacity> entries_{};
    std::size_t capacity_ = kCapacity;
    int64_t     current_tick_ = 0;
};

}  // namespace timeflux::predictor

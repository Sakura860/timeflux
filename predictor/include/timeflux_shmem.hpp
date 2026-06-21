// include/timeflux_shmem.hpp
// Lock-free templates and ShmemStore singleton for timeflux_predictor.
//
//   Snapshot<T>        — versioned view for seqlock-style readers.
//                        Use the double-read pattern: caller reads version,
//                        reads data, reads version, constructs a Snapshot
//                        with the data and the second version, then calls
//                        is_consistent(second_version) to detect torn reads.
//
//   LockFreeRing<T,N>  — single-producer / multi-consumer ring with
//                        monotonic version counter. latest() derives the
//                        slot from the version (the source of truth), and
//                        does a v1/data/v2 double-read to detect torn writes.
//
//   DecisionSlot<T>    — single-producer / multi-consumer value holder.
//                        write() copies the value, then bumps a release
//                        version. read() does v1/data/v2 and returns false
//                        on torn or never-written.
//
//   ShmemStore         — singleton wrapping the three shmem regions
//                        (metrics ring, forecasts ring, 3 decision slots,
//                        plus HealthFlags and HeatMap). Concrete allocation
//                        lives in src/timeflux_shmem.cpp.
#pragma once

#include <atomic>
#include <array>
#include <cstddef>
#include <cstdint>
#include <vector>
#include "timeflux_types.hpp"

namespace timeflux::predictor {

// Versioned view of a producer-owned value. Readers do a double-read
// (`read version, read data, read version`); if the two version reads
// differ, the snapshot is being concurrently updated and must be discarded.
template <typename T>
struct Snapshot {
    T         data;
    version_t version;

    Snapshot() : data{}, version(0) {}
    Snapshot(const T& d, version_t v) : data(d), version(v) {}

    // Caller is expected to have already read `data` and `version` from the
    // shared location. This method verifies that the version seen twice
    // matches (i.e. no concurrent write happened between the two reads).
    bool is_consistent(version_t version_seen_twice) const {
        return version == version_seen_twice;
    }
};

// Single-producer / multi-consumer ring buffer with monotonic version counter.
// Producer increments `version` after writing the slot, so a reader that
// catches a mid-write slot sees a version mismatch on its second read.
template <typename T, size_t CAPACITY>
class LockFreeRing {
public:
    static_assert(CAPACITY > 0, "ring capacity must be > 0");

    void push(const T& frame) {
        // Slot index derived from the current version (post-increment gives the
        // slot the data will live in). No separate head_ counter needed.
        const size_t slot =
            static_cast<size_t>(version_.load(std::memory_order_relaxed)) % CAPACITY;
        slots_[slot] = frame;
        // Publish: bump version *after* the data write so a reader doing
        // double-read sees either (old_ver, old_data) or (new_ver, new_data).
        version_.fetch_add(1, std::memory_order_release);
    }

    // Read the latest frame. Returns false if the ring is empty.
    // On success, `out_version` holds the version the caller should re-read
    // to validate consistency (see M1 spec §is_consistent()).
    bool latest(T* out_frame, version_t* out_version) const {
        const version_t v1 = version_.load(std::memory_order_acquire);
        if (v1 == 0) {
            return false;  // nothing pushed yet
        }
        // Slot index is derived from the version (the source of truth), not
        // from head_. Reading head_ relaxed can race with the producer's
        // version_ bump and yield a stale slot.
        const size_t slot = (static_cast<size_t>(v1) - 1) % CAPACITY;
        *out_frame = slots_[slot];
        const version_t v2 = version_.load(std::memory_order_acquire);
        if (v1 != v2) {
            return false;  // writer updated mid-read; caller should retry
        }
        *out_version = v1;
        return true;
    }

    version_t current_version() const {
        return version_.load(std::memory_order_acquire);
    }

    // Copy the most-recent up to `max_n` frames into `out` in
    // chronological order (oldest first). On return, `*out_n` holds
    // the number of frames actually copied (min(max_n, current
    // ring fill count)). Returns true if a consistent snapshot was
    // read; false on a torn read (caller should retry). The caller-
    // supplied buffer must be at least `max_n` elements.
    //
    // This is the M4 (Predictor) read path: it needs the most recent
    // 600 metric frames to feed Holt-Winters online updates. M1
    // already ships `latest()` (single-frame) and `current_version()`
    // (version only); this method extends the read API without
    // changing the on-shmem layout.
    //
    // Cost: O(min(max_n, CAPACITY)) per call. Not lock-free on
    // shared `slots_`; relies on the v1/data/v2 double-read pattern
    // for torn-read detection. A producer that pushes between the
    // v1 and v2 reads causes us to return false; the caller retries.
    bool read_recent(T* out, std::size_t max_n, std::size_t* out_n) const {
        const version_t v1 = version_.load(std::memory_order_acquire);
        const std::size_t total = static_cast<std::size_t>(v1);  // push count
        // The ring holds CAPACITY distinct slots. After CAPACITY pushes,
        // the oldest is overwritten — so even if the caller asks for
        // more than CAPACITY frames, we can only return CAPACITY unique
        // ones. Clamp `fill` to CAPACITY first.
        const std::size_t fill = total < static_cast<std::size_t>(CAPACITY)
                                 ? total
                                 : static_cast<std::size_t>(CAPACITY);
        const std::size_t want = max_n < fill ? max_n : fill;
        if (want == 0) { *out_n = 0; return true; }
        // Chronological order: oldest first in `out`. v1-1 is the
        // newest push, v1-want is the oldest in the window. Map each
        // version to a slot via `% CAPACITY` and write to the
        // corresponding oldest-first position in `out`.
        for (std::size_t k = 0; k < want; ++k) {
            const version_t slot_v = v1 - 1 - static_cast<version_t>(k);
            const std::size_t slot_idx =
                static_cast<std::size_t>(slot_v) % CAPACITY;
            out[want - 1 - k] = slots_[slot_idx];
        }
        const version_t v2 = version_.load(std::memory_order_acquire);
        if (v1 != v2) {
            *out_n = 0;
            return false;  // writer updated mid-read
        }
        *out_n = want;
        return true;
    }

private:
    std::array<T, CAPACITY> slots_{};
    std::atomic<version_t>  version_{0};
};

// Concrete aliases. CAPACITY comes from PRD §2.1 (10min @ 1s = 600 frames for
// metrics; 1h @ 5s = 720 frames for forecasts).
using MetricRingT   = LockFreeRing<MetricFrame, 600>;
using ForecastRingT = LockFreeRing<ForecastFrame, 720>;

// Single-producer / multi-consumer decision slot. Producer writes the struct
// under cover of a version bump; consumers check the bool return of read()
// to detect torn reads.
template <typename T>
class DecisionSlot {
public:
    // Writer side: bump version *after* the data is fully written.
    void write(const T& value) {
        data_    = value;
        // Publish: release RMW makes the data write visible to any reader
        // that subsequently observes the new version via load(acquire).
        version_.fetch_add(1, std::memory_order_release);
    }

    // Reader side: returns true if `out` was populated from a consistent
    // (non-torn) view.
    bool read(T* out) const {
        const version_t v1 = version_.load(std::memory_order_acquire);
        if (v1 == 0) return false;       // never written
        T snapshot = data_;
        const version_t v2 = version_.load(std::memory_order_acquire);
        if (v1 != v2) return false;      // writer updated mid-read
        *out = snapshot;
        return true;
    }

    version_t current_version() const {
        return version_.load(std::memory_order_acquire);
    }

    // Read the raw data pointer for in-place inspection (used by
    // tfp.slot_inspect). The caller is responsible for its own double-read
    // version check (v1 = current_version(); copy = *raw(); v2 =
    // current_version(); if (v1 != v2) retry) to obtain a consistent
    // snapshot; this method accepts a possibly-torn read.
    const T* raw() const { return &data_; }

private:
    T                  data_{};
    std::atomic<version_t> version_{0};
};

// Forward declaration of openGauss's HeapTuple so we can use Snapshot<HeapTuple>
// in this header without dragging in <postgres.h> for every consumer.
struct HeapTupleData;
typedef struct HeapTupleData* HeapTuple;

// Singleton wrapping the three shmem regions. Concrete allocation lives in
// timeflux_shmem.cpp; this header is enough for the unit tests and for any
// other module that wants to read a slot (e.g. tfp.status SQL function).
class ShmemStore {
public:
    static ShmemStore& instance();

    // Called from _PG_init / shmem_request_hook. Reserves shmem size.
    void request_shmem();
    // Called from the worker's main_entry(). Idempotent: if shmem already
    // exists (re-attach after a crash), binds to it instead of reallocating.
    void init_or_attach();

    MetricRingT&           metrics();
    ForecastRingT& forecasts();
    DecisionSlot<BatchDecision>&     slot_batch();
    DecisionSlot<PartitionDecision>& slot_partition();
    DecisionSlot<TableDecision>&     slot_table();
    HealthFlags&           health();
    HeatMap&               heat_map();

    // Syscache snapshot for AdvisorPartition. F001's version bumps the
    // counter and returns an empty list — the real syscache scan is wired
    // in by F003 (worker startup) and F010 (advisor_partition tests).
    Snapshot<std::vector<HeapTuple>> pg_class_snap();
};

}  // namespace timeflux::predictor

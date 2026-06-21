// include/timeflux_compression_chooser.hpp
// Map (entropy, predicted query pressure) → compression algo and
// (algo, column data type) → compression level. Pure C++ — no
// openGauss dependency, no globals, no thread-local state.
// Independently testable with bare g++.
//
// Decision tree (pick_algo):
//   1. query_pressure > kHotPressureThreshold (0.8) → NONE
//      The segment is hot — skip compression to save CPU. This
//      short-circuit is independent of entropy (even highly-
//      compressible data is left uncompressed when the segment
//      is read-heavy enough that CPU is the bottleneck).
//   2. entropy < kEntropyThreshold (0.6) → ZSTD
//      Data is compressible enough that ZSTD's higher ratio is
//      worth the CPU. Strict less-than so entropy == threshold
//      falls through to LZ4.
//   3. else → LZ4
//      Data is already-incompressible — use the fast algo.
//
// Level mapping (pick_level):
//   LZ4 → kLz4DefaultLevel (1), data_type ignored.
//   ZSTD + numeric column → kZstdNumericLevel (3).
//   ZSTD + text / unknown column → kZstdTextLevel (5).
//   NONE → 0 (no compression, no level).
//
// Threshold values match the GUC defaults from F002:
//   guc_compression_entropy_threshold = 0.6
// (F010 may add a GUC-aware variant if it needs the runtime value;
//  M2's upstream dependency per the spec is the CompressionAlgo
//  enum only, not the GUC layer.)
#pragma once

#include <cstdint>

#include "timeflux_types.hpp"

namespace timeflux::predictor {

class CompressionChooser {
public:
    // Pick a compression algorithm for a column / segment based on
    // (entropy, predicted query pressure). See file-header comment
    // for the full decision tree.
    static CompressionAlgo pick_algo(double entropy,
                                      double predicted_query_pressure);

    // Pick a compression level for an algorithm + column data type.
    // LZ4 returns 1 (single level; data_type is ignored). ZSTD
    // returns 3 for numeric types, 5 for text / unknown. NONE
    // returns 0. nullptr data_type is treated as "no type info"
    // — for ZSTD this returns 0 (defensive), for LZ4 it returns 1
    // (data_type is ignored anyway).
    static uint8_t pick_level(CompressionAlgo algo, const char* data_type);

private:
    // Below this entropy the data is compressible enough that ZSTD's
    // higher ratio is worth the CPU. Matches the F002 GUC default
    // (guc_compression_entropy_threshold = 0.6).
    static constexpr double kEntropyThreshold = 0.6;

    // Above this predicted query pressure, the segment is "hot" and
    // compression is skipped to save CPU.
    static constexpr double kHotPressureThreshold = 0.8;

    // LZ4 has only one level worth using in practice.
    static constexpr uint8_t kLz4DefaultLevel  = 1;

    // ZSTD level for numeric columns (faster, lower ratio).
    static constexpr uint8_t kZstdNumericLevel = 3;

    // ZSTD level for text / unknown columns (slower, higher ratio).
    static constexpr uint8_t kZstdTextLevel    = 5;
};

}  // namespace timeflux::predictor

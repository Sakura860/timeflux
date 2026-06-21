// src/timeflux_compression_chooser.cpp
// (entropy, query_pressure) → algo and (algo, data_type) → level.
// No postgres.h — the M2 boundary forbids openGauss headers (F008/F010
// will add a GUC-aware variant on top of this if needed).
#include "timeflux_compression_chooser.hpp"

#include <cstring>

namespace timeflux::predictor {

namespace {

// True for column types that get ZSTD level 3 (fast numeric compression).
// Everything else gets level 5 (slower, higher ratio). Conservative: if
// pick_level is called with an unknown type name, we err toward better
// compression (level 5) rather than guessing wrong on numeric.
bool is_numeric_type(const char* dt) {
    if (dt == nullptr) return false;
    return std::strcmp(dt, "int2")    == 0 ||
           std::strcmp(dt, "int4")    == 0 ||
           std::strcmp(dt, "int8")    == 0 ||
           std::strcmp(dt, "float4")  == 0 ||
           std::strcmp(dt, "float8")  == 0 ||
           std::strcmp(dt, "numeric") == 0 ||
           std::strcmp(dt, "money")   == 0 ||
           std::strcmp(dt, "bool")    == 0;
}

}  // namespace

CompressionAlgo CompressionChooser::pick_algo(
    double entropy, double predicted_query_pressure) {
    // Hot segment: short-circuit. Even highly-compressible data is left
    // uncompressed when the segment is read-heavy enough that CPU is
    // the bottleneck (compression cost > I/O savings).
    if (predicted_query_pressure > kHotPressureThreshold) {
        return CompressionAlgo::NONE;
    }
    // Low entropy: ZSTD's higher ratio is worth the CPU. Strict less-
    // than so entropy == threshold falls through to LZ4.
    if (entropy < kEntropyThreshold) {
        return CompressionAlgo::ZSTD;
    }
    // High entropy: data is already incompressible — use the fast algo.
    return CompressionAlgo::LZ4;
}

uint8_t CompressionChooser::pick_level(CompressionAlgo algo,
                                       const char* data_type) {
    // LZ4 is a single-level algorithm; data_type is ignored (even when
    // nullptr — no information is needed).
    if (algo == CompressionAlgo::LZ4) {
        return kLz4DefaultLevel;
    }
    // No compression, no level.
    if (algo == CompressionAlgo::NONE) {
        return 0;
    }
    // algo == CompressionAlgo::ZSTD
    if (data_type == nullptr) {
        // Defensive: can't pick a sensible level without knowing the
        // type. Returning 0 signals "no opinion" — the caller can
        // fall back to a GUC default or to the text level.
        return 0;
    }
    return is_numeric_type(data_type) ? kZstdNumericLevel
                                      : kZstdTextLevel;
}

}  // namespace timeflux::predictor

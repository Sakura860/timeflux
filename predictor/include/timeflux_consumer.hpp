#pragma once

#include "timeflux_types.hpp"

namespace timeflux::predictor {

struct BatchAdvice {
    BatchDecision decision{};
    bool present = false;
    bool fresh = false;
    bool fallback = true;
};

struct PartitionAdvice {
    PartitionDecision decision{};
    bool present = false;
    bool fresh = false;
    bool fallback = true;
};

struct TableAdvice {
    TableDecision decision{};
    bool present = false;
    bool fresh = false;
    bool fallback = true;
};

BatchAdvice read_batch_advice();
PartitionAdvice read_partition_advice();
TableAdvice read_table_advice();

}  // namespace timeflux::predictor

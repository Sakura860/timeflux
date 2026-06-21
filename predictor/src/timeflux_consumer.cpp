#include "../include/timeflux_consumer.hpp"
#include "../include/timeflux_shmem.hpp"
#include "../include/timeflux_tick.hpp"

#include "postgres.h"
#include "utils/timestamp.h"

namespace timeflux::predictor {

namespace {

constexpr uint32_t kDefaultBatchSize = 1000;
constexpr uint32_t kDefaultCommitDelayMs = 0;

bool decision_is_fresh(DecisionFreshness fresh, ts_us valid_until_us, ts_us now_us)
{
    return fresh == DecisionFreshness::FRESH && valid_until_us > now_us;
}

BatchDecision default_batch_decision()
{
    BatchDecision d{};
    d.batch_size = kDefaultBatchSize;
    d.commit_delay_ms = kDefaultCommitDelayMs;
    d.fresh = DecisionFreshness::STALE;
    return d;
}

PartitionDecision default_partition_decision()
{
    PartitionDecision d{};
    d.fresh = DecisionFreshness::STALE;
    return d;
}

TableDecision default_table_decision()
{
    TableDecision d{};
    d.fresh = DecisionFreshness::STALE;
    return d;
}

}  // namespace

BatchAdvice read_batch_advice()
{
    TickEngine::attach_shmem();
    BatchAdvice advice{};
    advice.decision = default_batch_decision();

    BatchDecision d{};
    advice.present = ShmemStore::instance().slot_batch().read(&d);
    const ts_us now_us = static_cast<ts_us>(GetCurrentTimestamp());
    advice.fresh = advice.present && decision_is_fresh(d.fresh, d.valid_until_us, now_us);
    if (advice.fresh) {
        advice.decision = d;
        advice.fallback = false;
    }
    return advice;
}

PartitionAdvice read_partition_advice()
{
    TickEngine::attach_shmem();
    PartitionAdvice advice{};
    advice.decision = default_partition_decision();

    PartitionDecision d{};
    advice.present = ShmemStore::instance().slot_partition().read(&d);
    const ts_us now_us = static_cast<ts_us>(GetCurrentTimestamp());
    advice.fresh = advice.present && decision_is_fresh(d.fresh, d.valid_until_us, now_us);
    if (advice.fresh) {
        advice.decision = d;
        advice.fallback = false;
    }
    return advice;
}

TableAdvice read_table_advice()
{
    TickEngine::attach_shmem();
    TableAdvice advice{};
    advice.decision = default_table_decision();

    TableDecision d{};
    advice.present = ShmemStore::instance().slot_table().read(&d);
    const ts_us now_us = static_cast<ts_us>(GetCurrentTimestamp());
    advice.fresh = advice.present && decision_is_fresh(d.fresh, d.valid_until_us, now_us);
    if (advice.fresh) {
        advice.decision = d;
        advice.fallback = false;
    }
    return advice;
}

}  // namespace timeflux::predictor

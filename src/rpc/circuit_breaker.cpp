#include "nanorpc/rpc/circuit_breaker.hpp"

#include <algorithm>
#include <cmath>

namespace nanorpc::rpc {

namespace {

double sanitize_rate(double rate, double fallback) noexcept {
    if (!std::isfinite(rate) || rate <= 0.0 || rate > 1.0) {
        return fallback;
    }
    return rate;
}

}  // namespace

CircuitBreaker::CircuitBreaker(CircuitBreakerOptions opts) : opts_(opts) {
    opts_.window_ms = std::max<uint32_t>(opts_.window_ms, 10u);
    opts_.min_request_volume = std::max<uint32_t>(opts_.min_request_volume, 1u);
    opts_.failure_rate_threshold = sanitize_rate(opts_.failure_rate_threshold, 0.5);
    opts_.slow_call_rate_threshold = sanitize_rate(opts_.slow_call_rate_threshold, 0.5);
    opts_.open_duration_ms = std::max<uint32_t>(opts_.open_duration_ms, 1u);
    opts_.half_open_max_probes = std::max<uint32_t>(opts_.half_open_max_probes, 1u);
    opts_.half_open_success_threshold = std::max<uint32_t>(opts_.half_open_success_threshold, 1u);
    bucket_ms_ = std::max<int64_t>(1, static_cast<int64_t>(opts_.window_ms / kNumBuckets));
}

int64_t CircuitBreaker::bucket_id_for(TimePoint now) const noexcept {
    const int64_t now_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()).count();
    if (now_ms >= 0) {
        return now_ms / bucket_ms_;
    }
    return -((-now_ms + bucket_ms_ - 1) / bucket_ms_);
}

void CircuitBreaker::reset_buckets_locked() noexcept {
    for (auto& b : buckets_) {
        b = Bucket{};
    }
}

void CircuitBreaker::aggregate_window_locked(int64_t cur_bucket_id,
                                             uint64_t* total,
                                             uint64_t* failures,
                                             uint64_t* slow_calls) const noexcept {
    uint64_t t = 0;
    uint64_t f = 0;
    uint64_t s = 0;
    for (const auto& b : buckets_) {
        if (!b.initialized) {
            continue;
        }
        const int64_t age = cur_bucket_id - b.bucket_id;
        if (age >= 0 && age < static_cast<int64_t>(kNumBuckets)) {
            t += b.total;
            f += b.failures;
            s += b.slow_calls;
        }
    }
    *total = t;
    *failures = f;
    *slow_calls = s;
}

void CircuitBreaker::trip_open_locked(TimePoint now) noexcept {
    state_ = CircuitState::kOpen;
    opened_at_ = now;
    half_open_in_flight_ = 0;
    half_open_successes_ = 0;
    ++open_transitions_;
}

bool CircuitBreaker::allow_request(uint64_t* probe_epoch, TimePoint now) {
    if (probe_epoch) {
        *probe_epoch = 0;
    }
    std::lock_guard<std::mutex> lock(mtx_);
    if (state_ == CircuitState::kClosed) {
        return true;
    }
    if (state_ == CircuitState::kOpen) {
        const auto elapsed_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(now - opened_at_).count();
        if (elapsed_ms < static_cast<int64_t>(opts_.open_duration_ms)) {
            ++rejected_requests_;
            return false;
        }
        state_ = CircuitState::kHalfOpen;
        ++half_open_epoch_;
        if (half_open_epoch_ == 0) {
            ++half_open_epoch_;
        }
        half_open_in_flight_ = 1;
        half_open_successes_ = 0;
        if (probe_epoch) {
            *probe_epoch = half_open_epoch_;
        }
        return true;
    }

    // HalfOpen: admit up to half_open_max_probes concurrent probe requests.
    if (half_open_in_flight_ < opts_.half_open_max_probes) {
        ++half_open_in_flight_;
        if (probe_epoch) {
            *probe_epoch = half_open_epoch_;
        }
        return true;
    }
    ++rejected_requests_;
    return false;
}

CircuitState CircuitBreaker::record_result(bool success,
                                           uint64_t latency_us,
                                           uint64_t probe_epoch,
                                           TimePoint now) {
    const bool is_slow =
        (opts_.slow_call_threshold_ms > 0) &&
        (latency_us >= static_cast<uint64_t>(opts_.slow_call_threshold_ms) * 1000ULL);

    std::lock_guard<std::mutex> lock(mtx_);
    if (state_ == CircuitState::kHalfOpen) {
        // Ignore stale completions that were dispatched before this HalfOpen epoch.
        if (probe_epoch == 0 || probe_epoch != half_open_epoch_) {
            return state_;
        }
        if (half_open_in_flight_ > 0) {
            --half_open_in_flight_;
        }
        if (!success || is_slow) {
            trip_open_locked(now);
            return state_;
        }
        ++half_open_successes_;
        if (half_open_successes_ >= opts_.half_open_success_threshold) {
            state_ = CircuitState::kClosed;
            half_open_in_flight_ = 0;
            half_open_successes_ = 0;
            reset_buckets_locked();
        }
        return state_;
    }

    if (state_ == CircuitState::kOpen) {
        return state_;
    }

    // Closed state: update current ring bucket and evaluate sliding-window thresholds.
    const int64_t bid = bucket_id_for(now);
    const std::size_t idx =
        static_cast<std::size_t>(((bid % static_cast<int64_t>(kNumBuckets)) +
                                  static_cast<int64_t>(kNumBuckets)) %
                                 static_cast<int64_t>(kNumBuckets));
    Bucket& bucket = buckets_[idx];
    if (!bucket.initialized || bucket.bucket_id != bid) {
        bucket.bucket_id = bid;
        bucket.initialized = true;
        bucket.total = 0;
        bucket.failures = 0;
        bucket.slow_calls = 0;
    }
    ++bucket.total;
    if (!success) {
        ++bucket.failures;
    }
    if (is_slow) {
        ++bucket.slow_calls;
    }

    uint64_t total = 0;
    uint64_t failures = 0;
    uint64_t slow_calls = 0;
    aggregate_window_locked(bid, &total, &failures, &slow_calls);

    if (total >= opts_.min_request_volume) {
        const double fail_rate = static_cast<double>(failures) / static_cast<double>(total);
        const double slow_rate = static_cast<double>(slow_calls) / static_cast<double>(total);
        const bool fail_tripped = (fail_rate >= opts_.failure_rate_threshold);
        const bool slow_tripped =
            (opts_.slow_call_threshold_ms > 0) && (slow_rate >= opts_.slow_call_rate_threshold);
        if (fail_tripped || slow_tripped) {
            trip_open_locked(now);
        }
    }
    return state_;
}

void CircuitBreaker::release_probe(uint64_t probe_epoch) {
    if (probe_epoch == 0) {
        return;
    }
    std::lock_guard<std::mutex> lock(mtx_);
    if (state_ == CircuitState::kHalfOpen && probe_epoch == half_open_epoch_ &&
        half_open_in_flight_ > 0) {
        --half_open_in_flight_;
    }
}

bool CircuitBreaker::is_open_expired(TimePoint now) const {
    std::lock_guard<std::mutex> lock(mtx_);
    if (state_ != CircuitState::kOpen) {
        return false;
    }
    const auto elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(now - opened_at_).count();
    return elapsed_ms >= static_cast<int64_t>(opts_.open_duration_ms);
}

CircuitState CircuitBreaker::state(TimePoint now) const {
    std::lock_guard<std::mutex> lock(mtx_);
    if (state_ == CircuitState::kOpen) {
        const auto elapsed_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(now - opened_at_).count();
        if (elapsed_ms >= static_cast<int64_t>(opts_.open_duration_ms)) {
            return CircuitState::kHalfOpen;
        }
    }
    return state_;
}

CircuitBreakerMetrics CircuitBreaker::snapshot(TimePoint now) const {
    std::lock_guard<std::mutex> lock(mtx_);
    CircuitBreakerMetrics m;
    m.state = state_;
    if (state_ == CircuitState::kOpen) {
        const auto elapsed_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(now - opened_at_).count();
        if (elapsed_ms >= static_cast<int64_t>(opts_.open_duration_ms)) {
            m.state = CircuitState::kHalfOpen;
        }
    }
    aggregate_window_locked(bucket_id_for(now), &m.window_total, &m.window_failures,
                            &m.window_slow_calls);
    m.open_transitions = open_transitions_;
    m.rejected_requests = rejected_requests_;
    m.half_open_in_flight = half_open_in_flight_;
    m.half_open_successes = half_open_successes_;
    return m;
}

void CircuitBreaker::reset() {
    std::lock_guard<std::mutex> lock(mtx_);
    state_ = CircuitState::kClosed;
    opened_at_ = TimePoint{};
    ++half_open_epoch_;
    if (half_open_epoch_ == 0) {
        ++half_open_epoch_;
    }
    half_open_in_flight_ = 0;
    half_open_successes_ = 0;
    reset_buckets_locked();
}

}  // namespace nanorpc::rpc

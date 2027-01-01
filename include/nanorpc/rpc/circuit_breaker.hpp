#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <mutex>

namespace nanorpc::rpc {

enum class CircuitState : uint8_t {
    kClosed = 0,
    kOpen = 1,
    kHalfOpen = 2,
};

struct CircuitBreakerOptions {
    // Master toggle (primarily used when embedded in BalancedChannelOptions).
    bool enabled{false};
    // Sliding observation window length in milliseconds (split into fixed ring buckets).
    uint32_t window_ms{10000};
    // Minimum completed requests inside the active window before failure/slow ratios can trip.
    uint32_t min_request_volume{20};
    // Failure ratio in (0.0, 1.0] that trips Closed -> Open once min_request_volume is met.
    double failure_rate_threshold{0.5};
    // Optional slow-call latency threshold in ms (0 disables slow-call tripping).
    uint32_t slow_call_threshold_ms{0};
    // Slow-call ratio in (0.0, 1.0] that trips Closed -> Open once min_request_volume is met.
    double slow_call_rate_threshold{0.5};
    // Cooldown duration in Open state before transitioning to HalfOpen for probe traffic.
    uint32_t open_duration_ms{5000};
    // Maximum concurrent in-flight probe requests permitted in HalfOpen state.
    uint32_t half_open_max_probes{3};
    // Consecutive successful probes required in HalfOpen to recover back to Closed.
    uint32_t half_open_success_threshold{3};
};

struct CircuitBreakerMetrics {
    CircuitState state{CircuitState::kClosed};
    uint64_t window_total{0};
    uint64_t window_failures{0};
    uint64_t window_slow_calls{0};
    uint64_t open_transitions{0};
    uint64_t rejected_requests{0};
    uint32_t half_open_in_flight{0};
    uint32_t half_open_successes{0};
};

// Thread-safe three-state (Closed / Open / HalfOpen) circuit breaker backed by a
// zero-allocation fixed-ring time-bucket sliding window.
class CircuitBreaker {
public:
    using Clock = std::chrono::steady_clock;
    using TimePoint = Clock::time_point;

    static constexpr std::size_t kNumBuckets = 10;

    explicit CircuitBreaker(CircuitBreakerOptions opts = {});

    // Checks whether a request may proceed.
    // If admitted as a HalfOpen probe, writes a non-zero generation token into *probe_epoch;
    // callers must pass that token back to record_result() or release_probe().
    bool allow_request(uint64_t* probe_epoch = nullptr, TimePoint now = Clock::now());

    // Records a completed backend call outcome and returns the resulting circuit state.
    // Stale results from prior generations (probe_epoch != current HalfOpen epoch) never
    // corrupt HalfOpen probe accounting.
    CircuitState record_result(bool success,
                               uint64_t latency_us,
                               uint64_t probe_epoch = 0,
                               TimePoint now = Clock::now());

    // Releases a HalfOpen probe slot without counting the outcome as a backend success or
    // failure (e.g., client-side cancellation or hedged-loser cancellation).
    void release_probe(uint64_t probe_epoch);

    // Returns true if currently Open and open_duration_ms has elapsed (ready to probe).
    bool is_open_expired(TimePoint now = Clock::now()) const;

    CircuitState state(TimePoint now = Clock::now()) const;
    CircuitBreakerMetrics snapshot(TimePoint now = Clock::now()) const;

    // Resets back to Closed with empty counters.
    void reset();

    const CircuitBreakerOptions& options() const noexcept { return opts_; }

private:
    struct Bucket {
        int64_t bucket_id{0};
        bool initialized{false};
        uint64_t total{0};
        uint64_t failures{0};
        uint64_t slow_calls{0};
    };

    int64_t bucket_id_for(TimePoint now) const noexcept;
    void reset_buckets_locked() noexcept;
    void aggregate_window_locked(int64_t cur_bucket_id,
                                 uint64_t* total,
                                 uint64_t* failures,
                                 uint64_t* slow_calls) const noexcept;
    void trip_open_locked(TimePoint now) noexcept;

    CircuitBreakerOptions opts_;
    int64_t bucket_ms_{1000};

    mutable std::mutex mtx_;
    CircuitState state_{CircuitState::kClosed};
    TimePoint opened_at_{};
    uint64_t half_open_epoch_{0};
    uint32_t half_open_in_flight_{0};
    uint32_t half_open_successes_{0};
    uint64_t open_transitions_{0};
    uint64_t rejected_requests_{0};
    std::array<Bucket, kNumBuckets> buckets_{};
};

}  // namespace nanorpc::rpc

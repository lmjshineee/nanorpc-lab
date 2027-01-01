#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <mutex>

namespace nanorpc::rpc {

// Thread-safe token bucket rate limiter backed by steady_clock.
class TokenBucketLimiter {
public:
    TokenBucketLimiter(double rate_per_sec, double burst_capacity)
        : rate_per_sec_((std::isfinite(rate_per_sec) && rate_per_sec > 0.0) ? rate_per_sec : 0.0),
          burst_capacity_((std::isfinite(burst_capacity) && burst_capacity > 0.0)
                              ? burst_capacity
                              : 0.0),
          tokens_(burst_capacity_),
          last_refill_(Clock::now()) {}

    TokenBucketLimiter(const TokenBucketLimiter&) = delete;
    TokenBucketLimiter& operator=(const TokenBucketLimiter&) = delete;

    bool try_acquire(double tokens = 1.0) {
        std::lock_guard<std::mutex> lock(mu_);
        refill_locked(Clock::now());
        if (!std::isfinite(tokens) || tokens <= 0.0 || !std::isfinite(tokens_) ||
            tokens > tokens_) {
            rejected_.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        tokens_ -= tokens;
        accepted_.fetch_add(1, std::memory_order_relaxed);
        return true;
    }

    double available_tokens() {
        std::lock_guard<std::mutex> lock(mu_);
        refill_locked(Clock::now());
        return tokens_;
    }

    uint64_t accepted() const noexcept { return accepted_.load(std::memory_order_relaxed); }
    uint64_t rejected() const noexcept { return rejected_.load(std::memory_order_relaxed); }

private:
    using Clock = std::chrono::steady_clock;

    void refill_locked(Clock::time_point now) {
        if (rate_per_sec_ > 0.0 && burst_capacity_ > 0.0) {
            const double elapsed_sec = std::chrono::duration<double>(now - last_refill_).count();
            if (std::isfinite(elapsed_sec) && elapsed_sec > 0.0) {
                const double added = elapsed_sec * rate_per_sec_;
                if (std::isfinite(added)) {
                    tokens_ = std::min(burst_capacity_, tokens_ + added);
                } else {
                    tokens_ = burst_capacity_;
                }
            }
        }
        last_refill_ = now;
    }

    std::mutex mu_;
    double rate_per_sec_;
    double burst_capacity_;
    double tokens_;
    Clock::time_point last_refill_;
    std::atomic<uint64_t> accepted_{0};
    std::atomic<uint64_t> rejected_{0};
};

}  // namespace nanorpc::rpc

#pragma once

#include <chrono>
#include <cstdint>
#include <optional>

namespace nanorpc::rpc {

using Deadline = std::chrono::steady_clock::time_point;

// Returns the active thread-local RPC deadline, or std::nullopt if none is bound.
std::optional<Deadline> current_deadline() noexcept;

// Returns remaining milliseconds until the active thread-local deadline:
// - std::nullopt if no deadline is active
// - 0 if the active deadline has already expired
// - >= 1 if time remains (sub-millisecond positive remainders round up to 1 ms)
std::optional<uint64_t> current_remaining_deadline_ms() noexcept;

// Returns true iff an active thread-local deadline exists and has expired.
bool is_current_deadline_expired() noexcept;

// Computes remaining milliseconds for an explicit deadline (0 if expired, >= 1 if positive).
uint64_t remaining_ms_until(Deadline deadline,
                            Deadline now = std::chrono::steady_clock::now()) noexcept;

// Computes a saturating deadline `now + timeout_ms` without signed duration overflow.
Deadline deadline_after_ms(uint64_t timeout_ms,
                           Deadline now = std::chrono::steady_clock::now()) noexcept;

// Zero-allocation RAII guard binding an RPC deadline to the current thread.
// Enforces monotonic tightening: a nested ScopedDeadline never extends an
// earlier enclosing deadline (effective = min(enclosing, requested)).
class ScopedDeadline {
public:
    explicit ScopedDeadline(Deadline deadline) noexcept;
    static ScopedDeadline from_timeout_ms(uint64_t timeout_ms) noexcept;
    ~ScopedDeadline() noexcept;

    ScopedDeadline(const ScopedDeadline&) = delete;
    ScopedDeadline& operator=(const ScopedDeadline&) = delete;
    ScopedDeadline(ScopedDeadline&&) = delete;
    ScopedDeadline& operator=(ScopedDeadline&&) = delete;

    Deadline effective_deadline() const noexcept { return effective_; }

private:
    std::optional<Deadline> prev_;
    Deadline effective_;
};

}  // namespace nanorpc::rpc

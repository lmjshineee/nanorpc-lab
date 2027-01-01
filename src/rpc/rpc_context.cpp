#include "nanorpc/rpc/rpc_context.hpp"

#include <algorithm>
#include <limits>

namespace nanorpc::rpc {

namespace {

thread_local std::optional<Deadline> g_tls_deadline{};

}  // namespace

std::optional<Deadline> current_deadline() noexcept {
    return g_tls_deadline;
}

uint64_t remaining_ms_until(Deadline deadline, Deadline now) noexcept {
    if (now >= deadline) {
        return 0;
    }
    const auto diff = deadline - now;
    const auto whole_ms = std::chrono::duration_cast<std::chrono::milliseconds>(diff);
    if (whole_ms.count() <= 0) {
        // Sub-millisecond positive remainder rounds up to 1 ms so callers do not
        // prematurely treat an unexpired budget as expired.
        return 1;
    }
    return static_cast<uint64_t>(whole_ms.count());
}

Deadline deadline_after_ms(uint64_t timeout_ms, Deadline now) noexcept {
    if (timeout_ms == 0) {
        return now;
    }
    const auto remaining = Deadline::max() - now;
    const auto max_ms = std::chrono::duration_cast<std::chrono::milliseconds>(remaining).count();
    if (max_ms <= 0) {
        return Deadline::max();
    }
    const uint64_t capped = std::min<uint64_t>(timeout_ms, static_cast<uint64_t>(max_ms));
    return now + std::chrono::milliseconds(static_cast<int64_t>(capped));
}

std::optional<uint64_t> current_remaining_deadline_ms() noexcept {
    if (!g_tls_deadline.has_value()) {
        return std::nullopt;
    }
    return remaining_ms_until(*g_tls_deadline);
}

bool is_current_deadline_expired() noexcept {
    return g_tls_deadline.has_value() && std::chrono::steady_clock::now() >= *g_tls_deadline;
}

ScopedDeadline::ScopedDeadline(Deadline deadline) noexcept
    : prev_(g_tls_deadline),
      effective_(prev_.has_value() ? std::min(*prev_, deadline) : deadline) {
    g_tls_deadline = effective_;
}

ScopedDeadline ScopedDeadline::from_timeout_ms(uint64_t timeout_ms) noexcept {
    return ScopedDeadline(deadline_after_ms(timeout_ms));
}

ScopedDeadline::~ScopedDeadline() noexcept {
    g_tls_deadline = prev_;
}

}  // namespace nanorpc::rpc

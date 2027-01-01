#include "nanorpc/rpc/rpc_controller.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <random>
#include <utility>

namespace nanorpc::rpc {

namespace {

uint64_t splitmix64_next(uint64_t& state) noexcept {
    state += 0x9e3779b97f4a7c15ULL;
    uint64_t z = state;
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
    return z ^ (z >> 31);
}

uint64_t make_thread_seed() noexcept {
    static std::atomic<uint64_t> counter{1};
    uint64_t seed = static_cast<uint64_t>(
        std::chrono::high_resolution_clock::now().time_since_epoch().count());
    try {
        std::random_device rd;
        const uint64_t r = (static_cast<uint64_t>(rd()) << 32) ^
                           static_cast<uint64_t>(rd());
        seed ^= r;
    } catch (...) {
        // Fall back to clock + thread counter mix.
    }
    seed ^= counter.fetch_add(1, std::memory_order_relaxed) * 0x9e3779b97f4a7c15ULL;
    return seed;
}

}  // namespace

std::string NanoRpcController::generate_trace_id() {
    thread_local uint64_t state = make_thread_seed();
    uint64_t hi = splitmix64_next(state);
    uint64_t lo = splitmix64_next(state);
    if (hi == 0 && lo == 0) {
        lo = 1;
    }
    char buf[33];
    std::snprintf(buf, sizeof(buf), "%016llx%016llx",
                  static_cast<unsigned long long>(hi),
                  static_cast<unsigned long long>(lo));
    return std::string(buf, 32);
}

void NanoRpcController::Reset() {
    failed_ = false;
    canceled_.store(false, std::memory_order_release);
    drop_response_for_test_ = false;
    error_code_ = ERR_OK;
    error_text_.clear();
    request_id_ = 0;
    attempts_used_ = 0;
    latency_us_ = 0;
    trace_id_.clear();
    request_headers_.clear();
    response_headers_.clear();
}

void NanoRpcController::SetFailed(const std::string& reason) {
    failed_ = true;
    if (error_code_ == ERR_OK) {
        error_code_ = ERR_INTERNAL;
    }
    error_text_ = reason;
}

void NanoRpcController::set_error(ErrorCode code, std::string reason) {
    error_code_ = code;
    failed_ = (code != ERR_OK);
    error_text_ = std::move(reason);
}

std::optional<std::string> NanoRpcController::get_request_header(const std::string& key) const {
    auto it = request_headers_.find(key);
    if (it == request_headers_.end()) {
        return std::nullopt;
    }
    return it->second;
}

std::optional<std::string> NanoRpcController::get_response_header(const std::string& key) const {
    auto it = response_headers_.find(key);
    if (it == response_headers_.end()) {
        return std::nullopt;
    }
    return it->second;
}

}  // namespace nanorpc::rpc

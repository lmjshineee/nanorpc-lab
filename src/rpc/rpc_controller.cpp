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
    deadline_.reset();
    propagate_deadline_ = false;
    request_id_ = 0;
    attempts_used_ = 0;
    latency_us_ = 0;
    trace_id_.clear();
    request_headers_.clear();
    response_headers_.clear();
    if (has_cancel_hooks_.load(std::memory_order_acquire)) {
        std::lock_guard<std::mutex> lock(cancel_mtx_);
        cancel_target_.reset();
        cancel_callbacks_.clear();
        has_cancel_hooks_.store(false, std::memory_order_release);
    }
}

void NanoRpcController::StartCancel() {
    std::shared_ptr<CancelTarget> target;
    std::vector<google::protobuf::Closure*> callbacks;
    {
        std::lock_guard<std::mutex> lock(cancel_mtx_);
        canceled_.store(true, std::memory_order_release);
        if (has_cancel_hooks_.load(std::memory_order_acquire)) {
            target = cancel_target_.lock();
            cancel_target_.reset();
            callbacks.swap(cancel_callbacks_);
            has_cancel_hooks_.store(false, std::memory_order_release);
        }
    }
    // Run user NotifyOnCancel callbacks before target->on_cancel() so callbacks
    // complete before target->on_cancel() unblocks synchronous CallMethod() callers.
    for (google::protobuf::Closure* cb : callbacks) {
        if (cb) {
            cb->Run();
        }
    }
    if (target) {
        target->on_cancel();
    }
}

void NanoRpcController::NotifyOnCancel(google::protobuf::Closure* callback) {
    if (!callback) {
        return;
    }
    bool run_now = false;
    {
        std::lock_guard<std::mutex> lock(cancel_mtx_);
        if (canceled_.load(std::memory_order_acquire)) {
            run_now = true;
        } else {
            cancel_callbacks_.push_back(callback);
            has_cancel_hooks_.store(true, std::memory_order_release);
        }
    }
    if (run_now) {
        callback->Run();
    }
}

bool NanoRpcController::bind_cancel_target(std::weak_ptr<CancelTarget> target) {
    std::lock_guard<std::mutex> lock(cancel_mtx_);
    if (canceled_.load(std::memory_order_acquire)) {
        return false;
    }
    cancel_target_ = std::move(target);
    has_cancel_hooks_.store(true, std::memory_order_release);
    return true;
}

void NanoRpcController::clear_cancel_target() {
    if (!has_cancel_hooks_.load(std::memory_order_acquire)) {
        return;
    }
    std::lock_guard<std::mutex> lock(cancel_mtx_);
    cancel_target_.reset();
    if (cancel_callbacks_.empty()) {
        has_cancel_hooks_.store(false, std::memory_order_release);
    }
}

std::optional<uint64_t> NanoRpcController::remaining_deadline_ms() const noexcept {
    if (!deadline_.has_value()) {
        return std::nullopt;
    }
    return remaining_ms_until(*deadline_);
}

bool NanoRpcController::is_deadline_exceeded() const noexcept {
    return deadline_.has_value() && std::chrono::steady_clock::now() >= *deadline_;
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

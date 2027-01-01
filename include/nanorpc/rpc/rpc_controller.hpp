#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <google/protobuf/service.h>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "nanorpc/rpc/rpc_context.hpp"
#include "rpc_meta.pb.h"

namespace nanorpc::rpc {

// Per-RPC invocation configuration (timeout, deadline propagation, retries, backoff,
// idempotency), distributed trace/header metadata, active cancellation, and telemetry.
class NanoRpcController : public google::protobuf::RpcController {
public:
    using HeaderMap = std::unordered_map<std::string, std::string>;

    // Internal/channel hook invoked immediately when StartCancel() is called on an in-flight RPC.
    class CancelTarget {
    public:
        virtual ~CancelTarget() = default;
        virtual void on_cancel() = 0;
    };

    NanoRpcController() = default;
    ~NanoRpcController() override = default;

    void Reset() override;
    bool Failed() const override { return failed_; }
    std::string ErrorText() const override { return error_text_; }
    void StartCancel() override;
    void SetFailed(const std::string& reason) override;
    bool IsCanceled() const override { return canceled_.load(std::memory_order_acquire); }
    void NotifyOnCancel(google::protobuf::Closure* callback) override;

    // Policy configuration
    void set_timeout_ms(uint32_t ms) noexcept {
        timeout_ms_ = ms;
        timeout_ms_explicit_ = true;
    }
    uint32_t timeout_ms() const noexcept { return timeout_ms_; }
    bool has_explicit_timeout() const noexcept { return timeout_ms_explicit_; }

    // End-to-end deadline propagation:
    // - set_deadline(tp) binds an absolute steady_clock deadline and automatically propagates
    //   the remaining relative budget (`RpcMeta::timeout_ms`) across hops.
    // - set_propagate_deadline(true) derives and propagates a deadline from timeout_ms().
    void set_deadline(Deadline tp) noexcept {
        deadline_ = tp;
        propagate_deadline_ = true;
    }
    void clear_deadline() noexcept { deadline_.reset(); }
    bool has_deadline() const noexcept { return deadline_.has_value(); }
    std::optional<Deadline> deadline() const noexcept { return deadline_; }
    std::optional<uint64_t> remaining_deadline_ms() const noexcept;
    bool is_deadline_exceeded() const noexcept;

    void set_propagate_deadline(bool enable) noexcept { propagate_deadline_ = enable; }
    bool propagate_deadline() const noexcept { return propagate_deadline_; }

    void set_max_retries(uint32_t retries) noexcept { max_retries_ = retries; }
    uint32_t max_retries() const noexcept { return max_retries_; }

    void set_retry_backoff_ms(uint32_t base_ms) noexcept { retry_backoff_ms_ = base_ms; }
    uint32_t retry_backoff_ms() const noexcept { return retry_backoff_ms_; }

    void set_idempotent(bool val) noexcept { idempotent_ = val; }
    bool idempotent() const noexcept { return idempotent_; }

    // Opt-in hedged / backup request delay for BalancedRpcChannel (idempotent calls only).
    // When > 0, a backup request is fired to a distinct healthy backend if the primary leg
    // has not completed within this delay; the winning leg actively cancels the slower leg.
    void set_backup_request_ms(uint32_t ms) noexcept { backup_request_ms_ = ms; }
    uint32_t backup_request_ms() const noexcept { return backup_request_ms_; }

    // Distributed tracing and request/response metadata headers.
    static std::string generate_trace_id();

    void set_trace_id(std::string trace_id) { trace_id_ = std::move(trace_id); }
    const std::string& trace_id() const noexcept { return trace_id_; }

    void set_request_header(std::string key, std::string value) {
        request_headers_[std::move(key)] = std::move(value);
    }
    std::optional<std::string> get_request_header(const std::string& key) const;
    const HeaderMap& request_headers() const noexcept { return request_headers_; }
    void clear_request_headers() { request_headers_.clear(); }

    void set_response_header(std::string key, std::string value) {
        response_headers_[std::move(key)] = std::move(value);
    }
    std::optional<std::string> get_response_header(const std::string& key) const;
    const HeaderMap& response_headers() const noexcept { return response_headers_; }
    void clear_response_headers() { response_headers_.clear(); }

    // Channel-managed active cancellation target binding (non-owning weak_ptr).
    // Returns false if StartCancel() was already called on this controller.
    bool bind_cancel_target(std::weak_ptr<CancelTarget> target);
    void clear_cancel_target();

    // Telemetry & extended status populated by NanoRpcChannel / RpcServer
    void set_error(ErrorCode code, std::string reason);
    ErrorCode error_code() const noexcept { return error_code_; }

    void set_request_id(uint64_t id) noexcept { request_id_ = id; }
    uint64_t request_id() const noexcept { return request_id_; }

    void set_attempts_used(uint32_t attempts) noexcept { attempts_used_ = attempts; }
    uint32_t attempts_used() const noexcept { return attempts_used_; }

    void set_latency_us(uint64_t us) noexcept { latency_us_ = us; }
    uint64_t latency_us() const noexcept { return latency_us_; }

    // Fault-injection hook for testing timeout-driven client retransmission on packet drop
    void set_drop_response_for_test(bool drop) noexcept { drop_response_for_test_ = drop; }
    bool drop_response_for_test() const noexcept { return drop_response_for_test_; }

private:
    bool failed_{false};
    std::atomic<bool> canceled_{false};
    std::atomic<bool> has_cancel_hooks_{false};
    bool drop_response_for_test_{false};
    ErrorCode error_code_{ERR_OK};
    std::string error_text_;

    uint32_t timeout_ms_{1000};
    bool timeout_ms_explicit_{false};
    std::optional<Deadline> deadline_;
    bool propagate_deadline_{false};
    uint32_t max_retries_{0};
    uint32_t retry_backoff_ms_{30};
    bool idempotent_{true};
    uint32_t backup_request_ms_{0};

    uint64_t request_id_{0};
    uint32_t attempts_used_{0};
    uint64_t latency_us_{0};

    std::string trace_id_;
    HeaderMap request_headers_;
    HeaderMap response_headers_;

    std::mutex cancel_mtx_;
    std::weak_ptr<CancelTarget> cancel_target_;
    std::vector<google::protobuf::Closure*> cancel_callbacks_;
};

}  // namespace nanorpc::rpc

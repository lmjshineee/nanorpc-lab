#pragma once

#include <cstdint>
#include <google/protobuf/service.h>
#include <string>

#include "rpc_meta.pb.h"

namespace nanorpc::rpc {

// Per-RPC invocation configuration (timeout, retries, backoff, idempotency) and result telemetry.
class NanoRpcController : public google::protobuf::RpcController {
public:
    NanoRpcController() = default;
    ~NanoRpcController() override = default;

    void Reset() override;
    bool Failed() const override { return failed_; }
    std::string ErrorText() const override { return error_text_; }
    void StartCancel() override { canceled_ = true; }
    void SetFailed(const std::string& reason) override;
    bool IsCanceled() const override { return canceled_; }
    void NotifyOnCancel(google::protobuf::Closure* callback) override { (void)callback; }

    // Policy configuration
    void set_timeout_ms(uint32_t ms) noexcept { timeout_ms_ = ms; }
    uint32_t timeout_ms() const noexcept { return timeout_ms_; }

    void set_max_retries(uint32_t retries) noexcept { max_retries_ = retries; }
    uint32_t max_retries() const noexcept { return max_retries_; }

    void set_retry_backoff_ms(uint32_t base_ms) noexcept { retry_backoff_ms_ = base_ms; }
    uint32_t retry_backoff_ms() const noexcept { return retry_backoff_ms_; }

    void set_idempotent(bool val) noexcept { idempotent_ = val; }
    bool idempotent() const noexcept { return idempotent_; }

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
    bool canceled_{false};
    bool drop_response_for_test_{false};
    ErrorCode error_code_{ERR_OK};
    std::string error_text_;

    uint32_t timeout_ms_{1000};
    uint32_t max_retries_{0};
    uint32_t retry_backoff_ms_{30};
    bool idempotent_{true};

    uint64_t request_id_{0};
    uint32_t attempts_used_{0};
    uint64_t latency_us_{0};
};

}  // namespace nanorpc::rpc

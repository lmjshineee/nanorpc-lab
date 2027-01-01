#pragma once

#include <atomic>
#include <cstdint>
#include <google/protobuf/service.h>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "nanorpc/rpc/circuit_breaker.hpp"
#include "nanorpc/rpc/conn_pool.hpp"
#include "nanorpc/rpc/interceptor.hpp"
#include "nanorpc/rpc/load_balancer.hpp"
#include "nanorpc/rpc/rpc_context.hpp"
#include "nanorpc/rpc/rpc_controller.hpp"

namespace nanorpc::rpc {

struct BalancedChannelOptions {
    ConnPoolOptions pool_opts{};
    // Legacy consecutive transport/timeout failures before passively ejecting an endpoint.
    // 0 disables passive ejection. Ignored when circuit_breaker.enabled == true.
    uint32_t unhealthy_failure_threshold{3};
    // Cooldown after which a passively ejected endpoint is marked healthy again for probing.
    uint32_t unhealthy_cooldown_ms{5000};
    // Retry idempotent requests (max_retries > 0) across a different healthy backend
    // on ERR_NETWORK / ERR_TIMEOUT instead of hammering the same dead node.
    bool enable_failover{true};

    // Opt-in per-endpoint three-state sliding-window circuit breaker.
    // When enabled, replaces simple consecutive-failure ejection with failure-rate /
    // slow-call-rate tripping and bounded HalfOpen probe recovery.
    CircuitBreakerOptions circuit_breaker{};

    // Anti-storm token bucket governing hedged / backup requests (enabled per-call via
    // NanoRpcController::set_backup_request_ms). Each primary RPC mints `hedge_budget_ratio`
    // tokens (capped at `hedge_budget_max_tokens`), and each hedged leg consumes 1.0 token.
    // Set hedge_budget_max_tokens <= 0.0 to disable hedge rate throttling.
    double hedge_budget_ratio{0.10};
    double hedge_budget_max_tokens{10.0};
    // Maximum extra concurrent backup legs per RPC (1 => primary + 1 backup leg).
    uint32_t max_hedged_attempts{1};
};

// Multi-backend Protobuf RpcChannel integrating LoadBalancer with per-endpoint
// NanoRpcChannel instances, circuit breaking / passive ejection, failover retries,
// and tail-latency hedged (backup) requests with active loser cancellation.
class BalancedRpcChannel : public google::protobuf::RpcChannel {
public:
    BalancedRpcChannel(std::shared_ptr<LoadBalancer> balancer,
                       std::vector<EndpointConfig> endpoints,
                       BalancedChannelOptions opts = {});
    ~BalancedRpcChannel() override;

    BalancedRpcChannel(const BalancedRpcChannel&) = delete;
    BalancedRpcChannel& operator=(const BalancedRpcChannel&) = delete;

    void CallMethod(const google::protobuf::MethodDescriptor* method,
                    google::protobuf::RpcController* controller,
                    const google::protobuf::Message* request,
                    google::protobuf::Message* response,
                    google::protobuf::Closure* done) override;

    // Appends a client-side interceptor executed around balanced RPC dispatch.
    void add_interceptor(std::shared_ptr<ClientInterceptor> interceptor);

    void update_endpoints(const std::vector<EndpointConfig>& configs);
    void shutdown();

    bool is_shutdown() const noexcept { return stopped_.load(std::memory_order_acquire); }
    const std::shared_ptr<LoadBalancer>& balancer() const noexcept { return lb_; }

    // Per-endpoint circuit breaker inspection (returns nullopt if endpoint not found or CB off).
    std::optional<CircuitState> circuit_state(const std::string& endpoint_id) const;
    std::optional<CircuitBreakerMetrics> circuit_metrics(const std::string& endpoint_id) const;

    // Hedged / backup request telemetry.
    uint64_t hedged_requests_sent() const noexcept {
        return hedged_requests_sent_.load(std::memory_order_relaxed);
    }
    uint64_t hedged_requests_won() const noexcept {
        return hedged_requests_won_.load(std::memory_order_relaxed);
    }
    uint64_t hedged_requests_throttled() const noexcept {
        return hedged_requests_throttled_.load(std::memory_order_relaxed);
    }

private:
    struct EndpointState;
    struct BalancedCall;
    struct AttemptInfo;
    struct SchedulerState;

    void invoke_client_interceptors(
        const std::vector<std::shared_ptr<ClientInterceptor>>& interceptors,
        std::size_t idx,
        ClientInterceptorContext& ictx,
        google::protobuf::Closure* done,
        const ClientNext& terminal);
    void start_balanced_call(const google::protobuf::MethodDescriptor* method,
                             google::protobuf::RpcController* raw_ctrl,
                             NanoRpcController* nano_ctrl,
                             const google::protobuf::Message* request,
                             google::protobuf::Message* response,
                             google::protobuf::Closure* done);
    bool select_endpoint(const std::vector<std::string>& avoid_ids,
                         const std::string& prefer_id,
                         bool strict_avoid,
                         std::shared_ptr<EndpointState>* out_ep,
                         uint64_t* out_probe_epoch);
    void recover_ejected_endpoints();
    static void shutdown_endpoint(const std::shared_ptr<EndpointState>& ep);
    void dispatch_attempt(const std::shared_ptr<BalancedCall>& call,
                          bool is_hedge = false,
                          uint32_t expected_primary_gen = 0);
    void on_attempt_done(const std::shared_ptr<BalancedCall>& call,
                         const std::shared_ptr<AttemptInfo>& attempt);
    static void complete_call_unlocked(const std::shared_ptr<BalancedCall>& call,
                                       ErrorCode code,
                                       const std::string& text,
                                       uint32_t attempts,
                                       uint64_t first_req_id,
                                       std::string response_trace_id,
                                       NanoRpcController::HeaderMap response_headers);
    static void finalize_call(const std::shared_ptr<BalancedCall>& call,
                              ErrorCode code,
                              const std::string& text);
    void record_failure(const std::shared_ptr<EndpointState>& ep);
    bool schedule_retry(const std::shared_ptr<BalancedCall>& call, uint32_t delay_ms);
    bool schedule_hedge(const std::shared_ptr<BalancedCall>& call,
                        uint32_t delay_ms,
                        uint32_t primary_gen);
    void credit_hedge_budget();
    bool consume_hedge_budget();
    void refund_hedge_budget();
    static void scheduler_loop(std::shared_ptr<SchedulerState> state);

    BalancedChannelOptions opts_;
    std::shared_ptr<LoadBalancer> lb_;
    mutable std::mutex map_mtx_;
    std::mutex shutdown_mtx_;
    std::unordered_map<std::string, std::shared_ptr<EndpointState>> channels_;
    std::atomic<bool> stopped_{false};
    std::atomic<bool> shutdown_done_{false};

    std::shared_ptr<SchedulerState> scheduler_;
    std::thread scheduler_thread_;
    std::atomic<bool> scheduler_thread_started_{false};
    std::thread::id scheduler_tid_{};

    std::atomic<bool> has_interceptors_{false};
    std::mutex interceptors_mtx_;
    std::vector<std::shared_ptr<ClientInterceptor>> interceptors_;

    std::mutex hedge_budget_mtx_;
    double hedge_tokens_{0.0};
    std::atomic<uint64_t> hedged_requests_sent_{0};
    std::atomic<uint64_t> hedged_requests_won_{0};
    std::atomic<uint64_t> hedged_requests_throttled_{0};
};

}  // namespace nanorpc::rpc

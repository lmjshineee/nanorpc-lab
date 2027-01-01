#pragma once

#include <atomic>
#include <cstdint>
#include <google/protobuf/service.h>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "nanorpc/rpc/conn_pool.hpp"
#include "nanorpc/rpc/interceptor.hpp"
#include "nanorpc/rpc/load_balancer.hpp"
#include "nanorpc/rpc/rpc_context.hpp"
#include "nanorpc/rpc/rpc_controller.hpp"

namespace nanorpc::rpc {

struct BalancedChannelOptions {
    ConnPoolOptions pool_opts{};
    // Consecutive transport/timeout failures before passively ejecting an endpoint.
    // 0 disables passive ejection.
    uint32_t unhealthy_failure_threshold{3};
    // Cooldown after which an ejected endpoint is marked healthy again for probing.
    uint32_t unhealthy_cooldown_ms{5000};
    // Retry idempotent requests (max_retries > 0) across a different healthy backend
    // on ERR_NETWORK / ERR_TIMEOUT instead of hammering the same dead node.
    bool enable_failover{true};
};

// Multi-backend Protobuf RpcChannel integrating LoadBalancer with per-endpoint
// NanoRpcChannel instances, passive health ejection, cooldown recovery, and
// failover retries.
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
    std::shared_ptr<Endpoint> pick_endpoint(const std::vector<std::string>& avoid_ids,
                                            const std::string& prefer_id);
    void recover_ejected_endpoints();
    static void shutdown_endpoint(const std::shared_ptr<EndpointState>& ep);
    void dispatch_attempt(const std::shared_ptr<BalancedCall>& call);
    void on_attempt_done(const std::shared_ptr<BalancedCall>& call,
                         const std::shared_ptr<AttemptInfo>& attempt);
    static void finalize_call(const std::shared_ptr<BalancedCall>& call,
                              ErrorCode code,
                              const std::string& text);
    void record_failure(const std::shared_ptr<EndpointState>& ep);
    bool schedule_retry(const std::shared_ptr<BalancedCall>& call, uint32_t delay_ms);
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
};

}  // namespace nanorpc::rpc

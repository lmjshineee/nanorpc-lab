#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>
#include <google/protobuf/service.h>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "nanorpc/rpc/conn_pool.hpp"
#include "nanorpc/rpc/interceptor.hpp"
#include "nanorpc/rpc/rpc_context.hpp"
#include "nanorpc/rpc/rpc_controller.hpp"

namespace nanorpc::rpc {

// Thread-safe multiplexed Protobuf RpcChannel supporting both sync and async calls,
// per-request min-heap timeout timers, and exponential-backoff automatic retries.
class NanoRpcChannel : public google::protobuf::RpcChannel {
public:
    NanoRpcChannel(std::string server_ip,
                   uint16_t server_port,
                   ConnPoolOptions pool_opts = {});
    explicit NanoRpcChannel(std::shared_ptr<ConnPool> pool);
    ~NanoRpcChannel() override;

    NanoRpcChannel(const NanoRpcChannel&) = delete;
    NanoRpcChannel& operator=(const NanoRpcChannel&) = delete;

    void CallMethod(const google::protobuf::MethodDescriptor* method,
                    google::protobuf::RpcController* controller,
                    const google::protobuf::Message* request,
                    google::protobuf::Message* response,
                    google::protobuf::Closure* done) override;

    // Appends a client-side interceptor (FIFO registration -> onion execution order).
    void add_interceptor(std::shared_ptr<ClientInterceptor> interceptor);

    void shutdown();

    ConnPool* pool() const noexcept { return pool_.get(); }
    uint64_t client_id() const noexcept { return client_id_; }
    uint64_t total_calls() const noexcept { return total_calls_.load(std::memory_order_relaxed); }
    uint64_t total_retries() const noexcept { return total_retries_.load(std::memory_order_relaxed); }
    uint64_t total_timeouts() const noexcept { return total_timeouts_.load(std::memory_order_relaxed); }

private:
    struct CallbackGate;
    struct GateGuard;

    struct CallContext final : public NanoRpcController::CancelTarget {
        NanoRpcChannel* channel{nullptr};
        std::shared_ptr<CallbackGate> gate;
        uint64_t req_id{0};
        std::chrono::steady_clock::time_point start_tp;
        std::string service_name;
        std::string method_name;
        std::string req_body;
        std::string trace_id;
        NanoRpcController::HeaderMap request_headers;

        google::protobuf::Message* response{nullptr};
        google::protobuf::RpcController* raw_ctrl{nullptr};
        NanoRpcController* ctrl{nullptr};
        google::protobuf::Closure* done{nullptr};

        uint32_t timeout_ms{1000};
        bool has_explicit_timeout{false};
        std::optional<Deadline> deadline;
        uint32_t max_retries{0};
        uint32_t backoff_ms{30};
        bool idempotent{true};

        net::EventLoop* timer_loop{nullptr};

        std::mutex mtx;
        uint32_t attempt{0};
        net::TimerId timer_id{0};
        bool completed{false};
        std::atomic<bool> finished_fast{false};

        void on_cancel() override;
    };

    static constexpr std::size_t kNumShards = 16;
    struct Shard {
        std::mutex mtx;
        std::unordered_map<uint64_t, std::shared_ptr<CallContext>> map;
    };

    Shard& shard_for(uint64_t req_id) noexcept {
        return shards_[static_cast<std::size_t>(req_id & (kNumShards - 1))];
    }

    void invoke_client_interceptors(
        const std::vector<std::shared_ptr<ClientInterceptor>>& interceptors,
        std::size_t idx,
        ClientInterceptorContext& ictx,
        google::protobuf::Closure* done,
        const ClientNext& terminal);

    void start_async_call(const google::protobuf::MethodDescriptor* method,
                          google::protobuf::RpcController* raw_ctrl,
                          NanoRpcController* ctrl,
                          const google::protobuf::Message* request,
                          google::protobuf::Message* response,
                          google::protobuf::Closure* done);

    void dispatch_attempt(const std::shared_ptr<CallContext>& ctx,
                          GateGuard* active_guard = nullptr);
    void on_inbound_frame(DecodedFrame&& frame);
    void handle_timeout(uint64_t req_id, uint32_t expected_attempt);
    void cancel_in_flight(uint64_t req_id);
    static void fail_call(const std::shared_ptr<CallContext>& ctx,
                          ErrorCode code,
                          const std::string& reason,
                          GateGuard* active_guard = nullptr);

    const uint64_t client_id_;
    std::shared_ptr<ConnPool> pool_;
    std::string endpoint_;
    bool owns_pool_{false};
    std::mutex shutdown_mtx_;
    std::atomic<bool> stopped_{false};
    std::shared_ptr<CallbackGate> gate_;

    std::atomic<bool> has_interceptors_{false};
    std::mutex interceptors_mtx_;
    std::vector<std::shared_ptr<ClientInterceptor>> interceptors_;

    std::array<Shard, kNumShards> shards_;
    std::atomic<uint64_t> next_req_id_{1};

    std::atomic<uint64_t> total_calls_{0};
    std::atomic<uint64_t> total_retries_{0};
    std::atomic<uint64_t> total_timeouts_{0};
};

}  // namespace nanorpc::rpc

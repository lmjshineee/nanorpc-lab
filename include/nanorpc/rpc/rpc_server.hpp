#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>
#include <google/protobuf/service.h>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "nanorpc/concurrent/thread_pool.hpp"
#include "nanorpc/concurrent/work_stealing_pool.hpp"
#include "nanorpc/net/event_loop.hpp"
#include "nanorpc/net/tcp_server.hpp"
#include "nanorpc/rpc/frame_codec.hpp"
#include "nanorpc/rpc/idempotency_cache.hpp"
#include "nanorpc/rpc/interceptor.hpp"
#include "nanorpc/rpc/rate_limiter.hpp"
#include "nanorpc/rpc/rpc_context.hpp"
#include "nanorpc/rpc/rpc_controller.hpp"

namespace nanorpc::rpc {

enum class WorkerPoolType : uint8_t {
    kThreadPool = 0,        // Default: BlockingQueue-backed ThreadPool
    kWorkStealingPool = 1,  // Per-worker deque WorkStealingPool
};

struct RpcServerOptions {
    std::string listen_ip{"0.0.0.0"};
    uint16_t listen_port{0};
    std::size_t io_threads{2};
    std::size_t worker_threads{4};  // 0 = run inline on Sub-Reactor I/O thread
    std::size_t max_worker_queue{65536};
    WorkerPoolType worker_pool_type{WorkerPoolType::kThreadPool};
    bool enable_crc{true};

    // Opt-in server-side reliability controls (disabled by default for zero overhead).
    double rate_limit_qps{0.0};        // <= 0.0 disables token-bucket rate limiting
    double rate_limit_burst{0.0};      // <= 0.0 defaults to max(1.0, rate_limit_qps)
    bool enable_idempotency_cache{false};
    std::size_t idempotency_max_entries_per_shard{1024};
    uint32_t idempotency_ttl_ms{60000};
};

// High-performance Reactor + ThreadPool Protobuf RPC Server.
// Main loop accepts sockets -> Sub-Reactor loops decode frames -> Worker ThreadPool executes Service methods.
class RpcServer {
public:
    RpcServer(net::EventLoop* base_loop, RpcServerOptions opts = {});
    ~RpcServer();

    RpcServer(const RpcServer&) = delete;
    RpcServer& operator=(const RpcServer&) = delete;

    // Registers a Protobuf service implementation (caller retains ownership of service).
    void register_service(google::protobuf::Service* service);

    // Appends a server-side interceptor (FIFO registration -> onion execution order).
    // Must be called before start().
    void add_interceptor(std::shared_ptr<ServerInterceptor> interceptor);

    void start();
    void stop();

    uint16_t port() const noexcept { return tcp_server_.port(); }
    const std::string& listen_endpoint() const noexcept { return tcp_server_.listen_endpoint(); }
    uint64_t handled_requests() const noexcept {
        return handled_requests_.load(std::memory_order_relaxed);
    }
    uint64_t rate_limited_requests() const noexcept {
        return rate_limited_requests_.load(std::memory_order_relaxed);
    }
    uint64_t deadline_exceeded_requests() const noexcept {
        return deadline_exceeded_requests_.load(std::memory_order_relaxed);
    }
    uint64_t idempotency_cache_hits() const noexcept {
        return idempotency_cache_hits_.load(std::memory_order_relaxed);
    }
    uint64_t idempotency_cache_misses() const noexcept {
        return idempotency_cache_misses_.load(std::memory_order_relaxed);
    }
    uint64_t worker_steal_count() const noexcept {
        return work_stealing_pool_ ? work_stealing_pool_->steal_count() : 0;
    }

private:
    struct ServiceEntry {
        google::protobuf::Service* service{nullptr};
        std::unordered_map<std::string, const google::protobuf::MethodDescriptor*> methods;
    };

    void on_message(const net::TcpConnectionPtr& conn, net::Buffer* buf);
    void execute_rpc_request(const net::TcpConnectionPtr& conn,
                             DecodedFrame&& frame,
                             Deadline received_at);
    void invoke_interceptor_chain(std::size_t idx,
                                  ServerInterceptorContext& ctx,
                                  const ServerNext& terminal) const;
    void send_error_response(const net::TcpConnectionPtr& conn,
                             uint64_t req_id,
                             ErrorCode code,
                             const std::string& msg,
                             const std::string& trace_id = "",
                             const NanoRpcController::HeaderMap* headers = nullptr);
    void send_cached_response(const net::TcpConnectionPtr& conn,
                              uint64_t req_id,
                              const CachedRpcResult& cached,
                              uint32_t attempt,
                              const std::string& fallback_trace_id);

    RpcServerOptions opts_;
    net::TcpServer tcp_server_;
    std::unique_ptr<concurrent::ThreadPool> worker_pool_;
    std::unique_ptr<concurrent::WorkStealingPool> work_stealing_pool_;
    std::unordered_map<std::string, ServiceEntry> services_;
    std::vector<std::shared_ptr<ServerInterceptor>> interceptors_;
    std::unique_ptr<TokenBucketLimiter> rate_limiter_;
    std::unique_ptr<IdempotencyCache> idempotency_cache_;
    std::atomic<uint64_t> handled_requests_{0};
    std::atomic<uint64_t> rate_limited_requests_{0};
    std::atomic<uint64_t> deadline_exceeded_requests_{0};
    std::atomic<uint64_t> idempotency_cache_hits_{0};
    std::atomic<uint64_t> idempotency_cache_misses_{0};
};

}  // namespace nanorpc::rpc

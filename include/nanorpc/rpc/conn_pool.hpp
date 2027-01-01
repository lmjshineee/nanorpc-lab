#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "nanorpc/net/event_loop.hpp"
#include "nanorpc/net/tcp_client.hpp"
#include "nanorpc/rpc/frame_codec.hpp"

namespace nanorpc::rpc {

struct ConnPoolOptions {
    std::size_t pool_size{4};
    std::size_t io_threads{1};
    uint32_t connect_timeout_ms{2000};
    uint32_t heartbeat_interval_ms{5000};
    bool enable_crc{true};
};

// Persistent multiplexed TCP connection pool with round-robin dispatch,
// background auto-reconnect, and periodic Ping/Pong heartbeats.
class ConnPool {
public:
    using FrameCallback = std::function<void(DecodedFrame&&)>;

    ConnPool(std::string server_ip,
             uint16_t server_port,
             ConnPoolOptions opts = {});
    ~ConnPool();

    ConnPool(const ConnPool&) = delete;
    ConnPool& operator=(const ConnPool&) = delete;

    void set_frame_callback(FrameCallback cb) {
        std::lock_guard<std::mutex> lock(cb_mtx_);
        frame_cb_ = std::move(cb);
    }

    void start();
    void stop();

    // Acquires a healthy connected TcpConnection round-robin, waiting up to wait_ms if connecting.
    net::TcpConnectionPtr acquire_connection(uint32_t wait_ms = 200);

    // Returns a live client EventLoop* for arming RPC timeout/retry timers.
    net::EventLoop* timer_loop(uint64_t seed = 0) const noexcept;

    const ConnPoolOptions& options() const noexcept { return opts_; }
    std::string target_endpoint() const {
        return server_port_ == 0 ? server_ip_ : (server_ip_ + ":" + std::to_string(server_port_));
    }
    std::size_t active_connections() const noexcept {
        return active_count_.load(std::memory_order_acquire);
    }
    uint64_t heartbeat_pongs() const noexcept {
        return heartbeat_pongs_.load(std::memory_order_relaxed);
    }

private:
    static constexpr uint64_t kAccessStopBit = uint64_t{1} << 63;

    bool enter_access() const noexcept;
    void exit_access() const noexcept;
    net::TcpConnectionPtr try_pick_healthy() noexcept;
    void on_connection(const net::TcpConnectionPtr& conn);
    void on_message(const net::TcpConnectionPtr& conn, net::Buffer* buf);
    void send_heartbeats();

    const std::string server_ip_;
    const uint16_t server_port_;
    ConnPoolOptions opts_;

    mutable std::mutex cb_mtx_;
    FrameCallback frame_cb_;

    std::mutex lifecycle_mtx_;
    std::atomic<bool> started_{false};
    std::atomic<bool> stopped_{false};
    mutable std::atomic<uint64_t> access_gate_{0};

    std::vector<net::EventLoop*> loops_;
    std::vector<std::thread> io_threads_;
    std::vector<std::unique_ptr<net::TcpClient>> clients_;
    net::TimerId heartbeat_timer_{0};

    std::atomic<std::size_t> rr_idx_{0};
    std::atomic<std::size_t> active_count_{0};
    std::atomic<uint64_t> heartbeat_pongs_{0};

    std::mutex ready_mtx_;
    std::condition_variable ready_cv_;
};

}  // namespace nanorpc::rpc

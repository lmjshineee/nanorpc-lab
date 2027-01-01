#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "nanorpc/net/socket_address.hpp"
#include "nanorpc/net/tcp_connection.hpp"
#include "nanorpc/net/timer_queue.hpp"

namespace nanorpc::net {

class Channel;
class EventLoop;

// Non-blocking TCP Client supporting async connect and automatic exponential backoff reconnect.
class TcpClient {
public:
    TcpClient(EventLoop* loop,
              std::string server_ip,
              uint16_t server_port,
              std::string name = "NanoTcpClient");
    ~TcpClient();

    TcpClient(const TcpClient&) = delete;
    TcpClient& operator=(const TcpClient&) = delete;

    void connect();
    void disconnect();
    void stop();

    void enable_retry(bool enabled = true) noexcept {
        retry_.store(enabled, std::memory_order_relaxed);
    }

    TcpConnectionPtr connection() const {
        std::lock_guard<std::mutex> lock(mtx_);
        return connection_;
    }

    bool is_connected() const {
        auto conn = connection();
        return conn && conn->connected();
    }

    EventLoop* get_loop() const noexcept { return loop_; }
    const std::string& name() const noexcept { return name_; }

    void set_connection_callback(ConnectionCallback cb) { connection_cb_ = std::move(cb); }
    void set_message_callback(MessageCallback cb) { message_cb_ = std::move(cb); }
    void set_write_complete_callback(WriteCompleteCallback cb) { write_complete_cb_ = std::move(cb); }

private:
    struct LifetimeToken {
        std::mutex loop_mtx;
        EventLoop* loop{nullptr};
        std::atomic<bool> alive{true};
    };

    void start_connect_in_loop();
    void on_dns_resolved_in_loop(uint64_t gen,
                                 std::vector<SocketAddress> addrs,
                                 std::string err);
    void try_connect_next_in_loop();
    void handle_connect_writable(int sockfd, uint64_t attempt_id);
    void handle_connect_error(int sockfd, uint64_t attempt_id);
    void finish_connect_success(int sockfd);
    void schedule_reconnect();
    void cancel_retry_timer_in_loop();
    void cancel_connecting_in_loop();
    void cleanup_connecting_channel();
    void remove_connection(const TcpConnectionPtr& conn);

    EventLoop* loop_;
    const std::string server_ip_;
    const uint16_t server_port_;
    const std::string name_;
    std::shared_ptr<LifetimeToken> token_;

    std::atomic<bool> connect_requested_{false};
    std::atomic<bool> retry_{false};
    bool connecting_{false};
    bool resolving_{false};
    int connecting_fd_{-1};
    uint64_t connect_attempt_id_{0};
    uint64_t resolve_gen_{0};
    std::unique_ptr<Channel> connecting_channel_;
    std::vector<SocketAddress> resolved_addrs_;
    std::size_t addr_idx_{0};
    std::string active_peer_;
    TimerId retry_timer_id_{0};
    int retry_delay_ms_{100};
    uint64_t next_conn_id_{1};

    mutable std::mutex mtx_;
    TcpConnectionPtr connection_;

    ConnectionCallback connection_cb_;
    MessageCallback message_cb_;
    WriteCompleteCallback write_complete_cb_;
};

}  // namespace nanorpc::net

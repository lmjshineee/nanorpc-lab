#pragma once

#include <any>
#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

#include "nanorpc/net/buffer.hpp"

namespace nanorpc::net {

class Channel;
class EventLoop;
class TcpConnection;

using TcpConnectionPtr = std::shared_ptr<TcpConnection>;
using ConnectionCallback = std::function<void(const TcpConnectionPtr&)>;
using MessageCallback = std::function<void(const TcpConnectionPtr&, Buffer*)>;
using WriteCompleteCallback = std::function<void(const TcpConnectionPtr&)>;
using CloseCallback = std::function<void(const TcpConnectionPtr&)>;

class TcpConnection : public std::enable_shared_from_this<TcpConnection> {
public:
    TcpConnection(EventLoop* loop,
                  std::string name,
                  int sockfd,
                  std::string peer_addr);
    ~TcpConnection();

    TcpConnection(const TcpConnection&) = delete;
    TcpConnection& operator=(const TcpConnection&) = delete;

    EventLoop* get_loop() const noexcept { return loop_; }
    const std::string& name() const noexcept { return name_; }
    const std::string& peer_addr() const noexcept { return peer_addr_; }
    int fd() const noexcept { return sockfd_; }

    bool connected() const noexcept {
        return state_.load(std::memory_order_acquire) == State::kConnected;
    }

    void send(std::string_view data);
    void send(std::string&& data);
    void shutdown();
    void force_close();

    void set_connection_callback(ConnectionCallback cb) { connection_cb_ = std::move(cb); }
    void set_message_callback(MessageCallback cb) { message_cb_ = std::move(cb); }
    void set_write_complete_callback(WriteCompleteCallback cb) { write_complete_cb_ = std::move(cb); }
    void set_close_callback(CloseCallback cb) { close_cb_ = std::move(cb); }

    void set_context(std::any ctx) { context_ = std::move(ctx); }
    std::any& mutable_context() noexcept { return context_; }
    const std::any& context() const noexcept { return context_; }

    // Bounded per-connection buffer caps (0 disables the cap). Default: 64 MiB.
    void set_max_input_bytes(std::size_t bytes) noexcept { max_input_bytes_ = bytes; }
    void set_max_output_bytes(std::size_t bytes) noexcept { max_output_bytes_ = bytes; }

    // Internal hooks invoked by TcpServer / TcpClient on owner EventLoop
    void connect_established();
    void connect_destroyed();
    void flush_output_in_loop();

private:
    enum class State : uint8_t {
        kConnecting = 0,
        kConnected = 1,
        kDisconnecting = 2,
        kDisconnected = 3,
    };

    void handle_read();
    void handle_write();
    void handle_close();
    void handle_error();

    void send_in_loop(const void* data, std::size_t len);
    void shutdown_in_loop();

    EventLoop* loop_;
    const std::string name_;
    const int sockfd_;
    const std::string peer_addr_;

    std::atomic<State> state_{State::kConnecting};
    std::unique_ptr<Channel> channel_;

    Buffer input_buffer_;
    Buffer output_buffer_;
    std::any context_;

    ConnectionCallback connection_cb_;
    MessageCallback message_cb_;
    WriteCompleteCallback write_complete_cb_;
    CloseCallback close_cb_;

    bool flush_queued_{false};
    std::size_t max_input_bytes_{64 * 1024 * 1024};
    std::size_t max_output_bytes_{64 * 1024 * 1024};
};

}  // namespace nanorpc::net

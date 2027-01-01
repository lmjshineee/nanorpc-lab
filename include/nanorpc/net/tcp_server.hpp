#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <sys/types.h>
#include <thread>
#include <unordered_map>
#include <vector>

#include "nanorpc/net/tcp_connection.hpp"

namespace nanorpc::net {

class Channel;
class EventLoop;

// Main-Sub Reactor TCP Server:
// - base_loop accepts incoming sockets
// - N sub-reactor I/O threads handle non-blocking read/write events round-robin
class TcpServer {
public:
    TcpServer(EventLoop* base_loop,
              const std::string& listen_ip,
              uint16_t listen_port,
              std::string name = "NanoTcpServer");
    ~TcpServer();

    TcpServer(const TcpServer&) = delete;
    TcpServer& operator=(const TcpServer&) = delete;

    void set_thread_num(std::size_t num_threads) noexcept { num_threads_ = num_threads; }
    void set_connection_callback(ConnectionCallback cb) { connection_cb_ = std::move(cb); }
    void set_message_callback(MessageCallback cb) { message_cb_ = std::move(cb); }
    void set_write_complete_callback(WriteCompleteCallback cb) { write_complete_cb_ = std::move(cb); }

    void start();
    // Stops accepting new connections and closes the listening socket while keeping
    // established connections and I/O loops alive so in-flight RPCs can drain cleanly.
    void stop_accepting();
    // Waits until all active I/O loops finish flushing already-queued outbound writes.
    void drain_io_loops();
    void stop();

    uint16_t port() const noexcept { return bound_port_; }
    const std::string& listen_endpoint() const noexcept { return listen_endpoint_; }
    const std::string& name() const noexcept { return name_; }

private:
    void handle_accept();
    void teardown_in_base_loop();
    void remove_connection(const TcpConnectionPtr& conn);
    void remove_connection_in_loop(const TcpConnectionPtr& conn);
    EventLoop* get_next_loop();

    EventLoop* base_loop_;
    const std::string name_;
    int listen_fd_{-1};
    int idle_fd_{-1};
    int listen_family_{0};
    uint16_t bound_port_{0};
    std::string unix_path_;
    dev_t unix_dev_{0};
    ino_t unix_ino_{0};
    bool has_unix_stat_{false};
    std::string listen_endpoint_;
    std::unique_ptr<Channel> accept_channel_;
    std::shared_ptr<std::atomic<bool>> alive_{std::make_shared<std::atomic<bool>>(true)};

    std::size_t num_threads_{0};
    std::size_t next_loop_idx_{0};
    std::vector<std::unique_ptr<EventLoop>> sub_loops_storage_;
    std::vector<EventLoop*> sub_loops_;
    std::vector<std::thread> io_threads_;

    std::atomic<bool> started_{false};
    std::atomic<bool> accepting_stopped_{false};
    std::atomic<bool> stopped_{false};
    std::mutex accept_stop_mtx_;
    uint64_t next_conn_id_{1};
    std::unordered_map<std::string, TcpConnectionPtr> connections_;

    ConnectionCallback connection_cb_;
    MessageCallback message_cb_;
    WriteCompleteCallback write_complete_cb_;
};

}  // namespace nanorpc::net

#include "nanorpc/net/tcp_server.hpp"
#include "nanorpc/net/channel.hpp"
#include "nanorpc/net/event_loop.hpp"
#include "nanorpc/log/async_logger.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <future>
#include <netinet/in.h>
#include <stdexcept>
#include <sys/socket.h>
#include <unistd.h>

namespace nanorpc::net {

namespace {

void make_nonblock_cloexec(int fd) {
    int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags >= 0) {
        ::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    }
    int fd_flags = ::fcntl(fd, F_GETFD, 0);
    if (fd_flags >= 0) {
        ::fcntl(fd, F_SETFD, fd_flags | FD_CLOEXEC);
    }
}

}  // namespace

TcpServer::TcpServer(EventLoop* base_loop,
                     const std::string& listen_ip,
                     uint16_t listen_port,
                     std::string name)
    : base_loop_(base_loop),
      name_(std::move(name)) {
    listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0) {
        throw std::runtime_error("TcpServer::socket() failed");
    }
    make_nonblock_cloexec(listen_fd_);

    int opt = 1;
    ::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
#if defined(SO_REUSEPORT)
    ::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt));
#endif

    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(listen_port);
    if (listen_ip.empty() || listen_ip == "0.0.0.0") {
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
    } else if (::inet_pton(AF_INET, listen_ip.c_str(), &addr.sin_addr) <= 0) {
        ::close(listen_fd_);
        throw std::runtime_error("TcpServer invalid listen IP: " + listen_ip);
    }

    if (::bind(listen_fd_, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) < 0) {
        const std::string err = std::strerror(errno);
        ::close(listen_fd_);
        throw std::runtime_error("TcpServer::bind() failed: " + err);
    }

    struct sockaddr_in bound{};
    socklen_t bound_len = sizeof(bound);
    if (::getsockname(listen_fd_, reinterpret_cast<struct sockaddr*>(&bound), &bound_len) == 0) {
        bound_port_ = ntohs(bound.sin_port);
    } else {
        bound_port_ = listen_port;
    }

    accept_channel_ = std::make_unique<Channel>(base_loop_, listen_fd_);
    accept_channel_->set_read_callback([this] { handle_accept(); });
}

TcpServer::~TcpServer() {
    stop();
}

void TcpServer::start() {
    if (started_.exchange(true, std::memory_order_acq_rel)) {
        return;
    }

    if (num_threads_ > 0) {
        sub_loops_.resize(num_threads_, nullptr);
        io_threads_.reserve(num_threads_);
        for (std::size_t i = 0; i < num_threads_; ++i) {
            std::promise<EventLoop*> ready;
            std::future<EventLoop*> fut = ready.get_future();
            io_threads_.emplace_back([p = std::move(ready)]() mutable {
                EventLoop sub_loop;
                p.set_value(&sub_loop);
                sub_loop.loop();
            });
            sub_loops_[i] = fut.get();
        }
    }

    if (::listen(listen_fd_, SOMAXCONN) < 0) {
        throw std::runtime_error("TcpServer::listen() failed");
    }

    base_loop_->run_in_loop([this] { accept_channel_->enable_reading(); });
}

void TcpServer::stop() {
    if (stopped_.exchange(true, std::memory_order_acq_rel)) {
        return;
    }

    if (started_.load(std::memory_order_acquire)) {
        auto teardown = [this] {
            if (accept_channel_) {
                accept_channel_->disable_all();
                accept_channel_->remove();
            }
            for (auto& kv : connections_) {
                TcpConnectionPtr conn = kv.second;
                conn->get_loop()->run_in_loop([conn] { conn->connect_destroyed(); });
            }
            connections_.clear();
        };

        if (base_loop_->is_in_loop_thread()) {
            teardown();
        } else {
            std::promise<void> done;
            auto fut = done.get_future();
            base_loop_->run_in_loop([&teardown, &done] {
                teardown();
                done.set_value();
            });
            // Only block if base_loop is actively running; otherwise run directly is unsafe
            // so give a short bounded wait in case base_loop already exited.
            fut.wait_for(std::chrono::milliseconds(200));
        }
    }

    for (EventLoop* sub : sub_loops_) {
        if (sub) {
            sub->quit();
        }
    }
    for (auto& t : io_threads_) {
        if (t.joinable()) {
            t.join();
        }
    }
    sub_loops_.clear();
    io_threads_.clear();

    if (listen_fd_ >= 0) {
        ::close(listen_fd_);
        listen_fd_ = -1;
    }
}

EventLoop* TcpServer::get_next_loop() {
    if (sub_loops_.empty()) {
        return base_loop_;
    }
    EventLoop* loop = sub_loops_[next_loop_idx_ % sub_loops_.size()];
    ++next_loop_idx_;
    return loop;
}

void TcpServer::handle_accept() {
    while (true) {
        struct sockaddr_in peer{};
        socklen_t peer_len = sizeof(peer);
        int conn_fd = ::accept(listen_fd_, reinterpret_cast<struct sockaddr*>(&peer), &peer_len);
        if (conn_fd < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            if (errno == EINTR) {
                continue;
            }
            LOG_ERROR("TcpServer::accept() error: %s", std::strerror(errno));
            break;
        }
        make_nonblock_cloexec(conn_fd);

        char ip_buf[INET_ADDRSTRLEN] = {0};
        ::inet_ntop(AF_INET, &peer.sin_addr, ip_buf, sizeof(ip_buf));
        std::string peer_str = std::string(ip_buf) + ":" + std::to_string(ntohs(peer.sin_port));

        std::string conn_name = name_ + "-" + std::to_string(next_conn_id_++);
        EventLoop* io_loop = get_next_loop();

        auto conn = std::make_shared<TcpConnection>(io_loop, conn_name, conn_fd, peer_str);
        connections_[conn_name] = conn;
        conn->set_connection_callback(connection_cb_);
        conn->set_message_callback(message_cb_);
        conn->set_write_complete_callback(write_complete_cb_);
        conn->set_close_callback([this](const TcpConnectionPtr& c) { remove_connection(c); });

        io_loop->run_in_loop([conn] { conn->connect_established(); });
    }
}

void TcpServer::remove_connection(const TcpConnectionPtr& conn) {
    base_loop_->run_in_loop([this, conn] { remove_connection_in_loop(conn); });
}

void TcpServer::remove_connection_in_loop(const TcpConnectionPtr& conn) {
    connections_.erase(conn->name());
    EventLoop* io_loop = conn->get_loop();
    io_loop->queue_in_loop([conn] { conn->connect_destroyed(); });
}

}  // namespace nanorpc::net

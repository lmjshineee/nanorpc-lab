#include "nanorpc/net/tcp_server.hpp"
#include "nanorpc/net/channel.hpp"
#include "nanorpc/net/event_loop.hpp"
#include "nanorpc/net/socket_address.hpp"
#include "nanorpc/log/async_logger.hpp"

#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <future>
#include <netinet/in.h>
#include <stdexcept>
#include <sys/socket.h>
#include <sys/stat.h>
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
    std::string resolve_err;
    const std::vector<SocketAddress> candidates =
        SocketAddress::resolve(listen_ip, listen_port, /*passive=*/true, &resolve_err);
    if (candidates.empty()) {
        throw std::runtime_error("TcpServer invalid listen address (" + listen_ip + "): " +
                                 resolve_err);
    }

    std::string last_err;
    for (const SocketAddress& bind_addr : candidates) {
        int fd = ::socket(bind_addr.family(), SOCK_STREAM, 0);
        if (fd < 0) {
            last_err = std::string("socket() failed: ") + std::strerror(errno);
            continue;
        }
        make_nonblock_cloexec(fd);

        if (bind_addr.is_unix()) {
            const std::string& path = bind_addr.unix_path();
            struct stat st{};
            if (::lstat(path.c_str(), &st) == 0) {
                if (!S_ISSOCK(st.st_mode)) {
                    ::close(fd);
                    throw std::runtime_error(
                        "TcpServer UDS path exists and is not a socket: " + path);
                }
                if (::unlink(path.c_str()) < 0) {
                    const std::string err = std::strerror(errno);
                    ::close(fd);
                    throw std::runtime_error("TcpServer unlink stale UDS failed: " + err);
                }
            }
        } else {
            int opt = 1;
            ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
#if defined(SO_REUSEPORT)
            ::setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt));
#endif
            if (bind_addr.is_ipv6() && (listen_ip == "::" || listen_ip == "[::]")) {
                int v6only = 0;
                ::setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &v6only, sizeof(v6only));
            }
        }

        if (::bind(fd, bind_addr.sockaddr(), bind_addr.socklen()) < 0) {
            last_err = std::string("bind() failed: ") + std::strerror(errno);
            ::close(fd);
            continue;
        }

        listen_fd_ = fd;
        listen_family_ = bind_addr.family();
        if (bind_addr.is_unix()) {
            unix_path_ = bind_addr.unix_path();
            bound_port_ = 0;
            listen_endpoint_ = bind_addr.to_string();
        } else {
            struct sockaddr_storage bound{};
            socklen_t bound_len = sizeof(bound);
            if (::getsockname(listen_fd_, reinterpret_cast<struct sockaddr*>(&bound),
                              &bound_len) == 0) {
                const SocketAddress actual = SocketAddress::from_sockaddr(
                    reinterpret_cast<const struct sockaddr*>(&bound), bound_len);
                bound_port_ = actual.port();
                listen_endpoint_ = actual.to_string();
            } else {
                bound_port_ = listen_port;
                listen_endpoint_ = bind_addr.to_string();
            }
        }
        break;
    }

    if (listen_fd_ < 0) {
        throw std::runtime_error("TcpServer::" + last_err);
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
    if (!unix_path_.empty()) {
        ::unlink(unix_path_.c_str());
        unix_path_.clear();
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
        struct sockaddr_storage peer{};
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

        std::string peer_str;
        if (listen_family_ == AF_UNIX) {
            peer_str = listen_endpoint_;
        } else {
            peer_str = SocketAddress::from_sockaddr(
                           reinterpret_cast<const struct sockaddr*>(&peer), peer_len)
                           .to_string();
        }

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

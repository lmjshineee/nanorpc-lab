#include "nanorpc/net/tcp_server.hpp"
#include "nanorpc/net/channel.hpp"
#include "nanorpc/net/event_loop.hpp"
#include "nanorpc/net/socket_address.hpp"
#include "nanorpc/log/async_logger.hpp"

#include <cerrno>
#include <chrono>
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

bool is_live_unix_socket(const SocketAddress& addr) noexcept {
    int probe = ::socket(AF_UNIX, SOCK_STREAM, 0);
    if (probe < 0) {
        return true;  // Fail closed: refuse to unlink if probe cannot be created.
    }
    make_nonblock_cloexec(probe);
    const int rc = ::connect(probe, addr.sockaddr(), addr.socklen());
    const int err = (rc == 0) ? 0 : errno;
    ::close(probe);
    if (rc == 0) {
        return true;
    }
    // ECONNREFUSED / ENOENT indicates no live listener is bound to the socket file.
    return !(err == ECONNREFUSED || err == ENOENT);
}

}  // namespace

TcpServer::TcpServer(EventLoop* base_loop,
                     const std::string& listen_ip,
                     uint16_t listen_port,
                     std::string name)
    : base_loop_(base_loop),
      name_(std::move(name)),
      idle_fd_(::open("/dev/null", O_RDONLY | O_CLOEXEC)) {
    std::string resolve_err;
    const std::vector<SocketAddress> candidates =
        SocketAddress::resolve(listen_ip, listen_port, /*passive=*/true, &resolve_err);
    if (candidates.empty()) {
        if (idle_fd_ >= 0) {
            ::close(idle_fd_);
            idle_fd_ = -1;
        }
        throw std::runtime_error("TcpServer invalid listen address (" + listen_ip + "): " +
                                 resolve_err);
    }

    std::string last_err;
    try {
        for (const SocketAddress& bind_addr : candidates) {
            int fd = ::socket(bind_addr.family(), SOCK_STREAM, 0);
            if (fd < 0) {
                last_err = std::string("socket() failed: ") + std::strerror(errno);
                continue;
            }
            make_nonblock_cloexec(fd);

            if (!bind_addr.is_unix()) {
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
                const int bind_err = errno;
                if (bind_addr.is_unix() && bind_err == EADDRINUSE) {
                    const std::string& path = bind_addr.unix_path();
                    struct stat st{};
                    if (::lstat(path.c_str(), &st) == 0) {
                        if (!S_ISSOCK(st.st_mode)) {
                            ::close(fd);
                            throw std::runtime_error(
                                "TcpServer UDS path exists and is not a socket: " + path);
                        }
                        if (is_live_unix_socket(bind_addr)) {
                            ::close(fd);
                            throw std::runtime_error(
                                "TcpServer UDS path already has a live listener: " + path);
                        }
                        if (::unlink(path.c_str()) < 0 && errno != ENOENT) {
                            const std::string err = std::strerror(errno);
                            ::close(fd);
                            throw std::runtime_error("TcpServer unlink stale UDS failed: " + err);
                        }
                        if (::bind(fd, bind_addr.sockaddr(), bind_addr.socklen()) < 0) {
                            last_err = std::string("bind() failed: ") + std::strerror(errno);
                            ::close(fd);
                            continue;
                        }
                    } else {
                        last_err = std::string("bind() failed: ") + std::strerror(bind_err);
                        ::close(fd);
                        continue;
                    }
                } else {
                    last_err = std::string("bind() failed: ") + std::strerror(bind_err);
                    ::close(fd);
                    continue;
                }
            }

            listen_fd_ = fd;
            listen_family_ = bind_addr.family();
            if (bind_addr.is_unix()) {
                unix_path_ = bind_addr.unix_path();
                struct stat st{};
                if (::lstat(unix_path_.c_str(), &st) == 0 && S_ISSOCK(st.st_mode)) {
                    unix_dev_ = st.st_dev;
                    unix_ino_ = st.st_ino;
                    has_unix_stat_ = true;
                }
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
    } catch (...) {
        if (listen_fd_ >= 0) {
            ::close(listen_fd_);
            listen_fd_ = -1;
        }
        if (!unix_path_.empty()) {
            ::unlink(unix_path_.c_str());
            unix_path_.clear();
        }
        if (idle_fd_ >= 0) {
            ::close(idle_fd_);
            idle_fd_ = -1;
        }
        throw;
    }
}

TcpServer::~TcpServer() {
    stop();
}

void TcpServer::start() {
    if (started_.exchange(true, std::memory_order_acq_rel)) {
        return;
    }

    if (::listen(listen_fd_, SOMAXCONN) < 0) {
        started_.store(false, std::memory_order_release);
        throw std::runtime_error(std::string("TcpServer::listen() failed: ") +
                                 std::strerror(errno));
    }

    if (num_threads_ > 0) {
        sub_loops_.resize(num_threads_, nullptr);
        io_threads_.reserve(num_threads_);
        try {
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
        } catch (...) {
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
            started_.store(false, std::memory_order_release);
            throw;
        }
    }

    auto alive = alive_;
    base_loop_->run_in_loop([this, alive] {
        if (!alive->load(std::memory_order_acquire)) {
            return;
        }
        if (accept_channel_) {
            accept_channel_->enable_reading();
        }
    });
}

void TcpServer::stop_accepting() {
    std::lock_guard<std::mutex> lock(accept_stop_mtx_);
    if (accepting_stopped_.exchange(true, std::memory_order_acq_rel)) {
        return;
    }

    if (started_.load(std::memory_order_acquire)) {
        if (base_loop_->is_in_loop_thread()) {
            if (accept_channel_) {
                accept_channel_->disable_all();
                accept_channel_->remove();
            }
        } else if (base_loop_->is_looping()) {
            auto done = std::make_shared<std::promise<void>>();
            auto fut = done->get_future();
            auto alive = alive_;
            base_loop_->run_in_loop([this, alive, done] {
                if (alive->load(std::memory_order_acquire) && accept_channel_) {
                    accept_channel_->disable_all();
                    accept_channel_->remove();
                }
                done->set_value();
            });
            while (fut.wait_for(std::chrono::milliseconds(5)) != std::future_status::ready &&
                   base_loop_->is_looping()) {
            }
        }
    }

    if (listen_fd_ >= 0) {
        ::close(listen_fd_);
        listen_fd_ = -1;
    }
    if (!unix_path_.empty()) {
        struct stat st{};
        if (::lstat(unix_path_.c_str(), &st) == 0 && S_ISSOCK(st.st_mode) &&
            (!has_unix_stat_ || (st.st_dev == unix_dev_ && st.st_ino == unix_ino_))) {
            ::unlink(unix_path_.c_str());
        }
        unix_path_.clear();
        has_unix_stat_ = false;
    }
}

void TcpServer::drain_io_loops() {
    if (!started_.load(std::memory_order_acquire) || stopped_.load(std::memory_order_acquire)) {
        return;
    }

    std::vector<EventLoop*> loops;
    if (!sub_loops_.empty()) {
        loops = sub_loops_;
    } else if (base_loop_ && !base_loop_->is_in_loop_thread()) {
        loops.push_back(base_loop_);
    }

    auto alive = alive_;
    for (EventLoop* loop : loops) {
        if (!loop || !loop->is_looping() || loop->is_in_loop_thread()) {
            continue;
        }
        auto done = std::make_shared<std::promise<void>>();
        auto fut = done->get_future();
        loop->queue_in_loop([loop, alive, done] {
            if (!alive->load(std::memory_order_acquire)) {
                done->set_value();
                return;
            }
            // Second hop executes strictly after EventLoop::do_pending_functors()
            // completes flush_pending_conns() for all previously queued sends.
            loop->queue_in_loop([done] { done->set_value(); });
        });
        while (fut.wait_for(std::chrono::milliseconds(5)) != std::future_status::ready &&
               loop->is_looping()) {
        }
    }
}

void TcpServer::teardown_in_base_loop() {
    if (accept_channel_) {
        accept_channel_->disable_all();
        accept_channel_->remove();
    }
    auto conns = std::move(connections_);
    connections_.clear();
    for (auto& kv : conns) {
        TcpConnectionPtr conn = std::move(kv.second);
        if (conn) {
            conn->get_loop()->run_in_loop([conn] { conn->connect_destroyed(); });
        }
    }
}

void TcpServer::stop() {
    if (stopped_.exchange(true, std::memory_order_acq_rel)) {
        return;
    }

    stop_accepting();

    if (started_.load(std::memory_order_acquire)) {
        if (base_loop_->is_in_loop_thread()) {
            teardown_in_base_loop();
        } else if (base_loop_->is_looping()) {
            auto done = std::make_shared<std::promise<void>>();
            auto fut = done->get_future();
            auto alive = alive_;
            base_loop_->run_in_loop([this, alive, done] {
                if (alive->load(std::memory_order_acquire)) {
                    teardown_in_base_loop();
                }
                done->set_value();
            });
            while (fut.wait_for(std::chrono::milliseconds(5)) != std::future_status::ready &&
                   base_loop_->is_looping()) {
            }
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

    // Invalidate all queued callbacks targeting this TcpServer or destroyed sub_loops_.
    alive_->store(false, std::memory_order_release);

    sub_loops_.clear();
    io_threads_.clear();
    if (!base_loop_->is_looping()) {
        connections_.clear();
    }

    if (idle_fd_ >= 0) {
        ::close(idle_fd_);
        idle_fd_ = -1;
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
            if ((errno == EMFILE || errno == ENFILE) && idle_fd_ >= 0) {
                // Drain one queued connection via reserved idle fd to prevent LT 100% CPU spin.
                ::close(idle_fd_);
                idle_fd_ = ::accept(listen_fd_, nullptr, nullptr);
                if (idle_fd_ >= 0) {
                    ::close(idle_fd_);
                }
                idle_fd_ = ::open("/dev/null", O_RDONLY | O_CLOEXEC);
                LOG_WARN("TcpServer [%s] accept rejected connection due to FD limit (EMFILE)",
                         name_.c_str());
                break;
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

        std::shared_ptr<TcpConnection> conn;
        try {
            conn = std::make_shared<TcpConnection>(io_loop, conn_name, conn_fd, peer_str);
        } catch (...) {
            ::close(conn_fd);
            throw;
        }
        connections_[conn_name] = conn;
        conn->set_connection_callback(connection_cb_);
        conn->set_message_callback(message_cb_);
        conn->set_write_complete_callback(write_complete_cb_);
        auto alive = alive_;
        conn->set_close_callback([this, alive](const TcpConnectionPtr& c) {
            if (alive->load(std::memory_order_acquire)) {
                remove_connection(c);
            }
        });

        io_loop->run_in_loop([conn] { conn->connect_established(); });
    }
}

void TcpServer::remove_connection(const TcpConnectionPtr& conn) {
    auto alive = alive_;
    base_loop_->run_in_loop([this, alive, conn] {
        if (!alive->load(std::memory_order_acquire)) {
            return;
        }
        remove_connection_in_loop(conn);
    });
}

void TcpServer::remove_connection_in_loop(const TcpConnectionPtr& conn) {
    if (connections_.erase(conn->name()) == 0) {
        return;
    }
    EventLoop* io_loop = conn->get_loop();
    io_loop->queue_in_loop([conn] { conn->connect_destroyed(); });
}

}  // namespace nanorpc::net

#include "nanorpc/net/tcp_client.hpp"
#include "nanorpc/concurrent/thread_pool.hpp"
#include "nanorpc/log/async_logger.hpp"
#include "nanorpc/net/channel.hpp"
#include "nanorpc/net/event_loop.hpp"
#include "nanorpc/net/socket_address.hpp"

#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <future>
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

// Background DNS resolver pool so hostname getaddrinfo() never blocks Reactor EventLoops.
concurrent::ThreadPool& dns_resolver_pool() {
    static concurrent::ThreadPool* const pool = [] {
        auto* p = new concurrent::ThreadPool(2, 1024);
        std::atexit([] { dns_resolver_pool().shutdown(); });
        return p;
    }();
    return *pool;
}

}  // namespace

TcpClient::TcpClient(EventLoop* loop,
                     std::string server_ip,
                     uint16_t server_port,
                     std::string name)
    : loop_(loop),
      server_ip_(std::move(server_ip)),
      server_port_(server_port),
      name_(std::move(name)),
      token_(std::make_shared<LifetimeToken>()) {
    token_->loop = loop_;
}

TcpClient::~TcpClient() {
    connect_requested_.store(false, std::memory_order_release);

    auto teardown_on_loop = [this] {
        cancel_connecting_in_loop();
        TcpConnectionPtr conn;
        {
            std::lock_guard<std::mutex> lock(mtx_);
            conn = std::move(connection_);
        }
        if (conn) {
            conn->set_close_callback({});
            loop_->queue_in_loop([conn] { conn->connect_destroyed(); });
        }
    };

    if (loop_->is_in_loop_thread()) {
        teardown_on_loop();
    } else if (loop_->is_looping()) {
        auto done = std::make_shared<std::promise<void>>();
        auto fut = done->get_future();
        auto token = token_;
        loop_->run_in_loop([token, done, teardown_on_loop] {
            if (token->alive.load(std::memory_order_acquire)) {
                teardown_on_loop();
            }
            done->set_value();
        });
        while (fut.wait_for(std::chrono::milliseconds(5)) != std::future_status::ready &&
               loop_->is_looping()) {
        }
    }

    // Invalidate token and detach loop pointer under loop_mtx so no background DNS
    // completion can invoke queue_in_loop on a potentially destroyed EventLoop.
    {
        std::lock_guard<std::mutex> lk(token_->loop_mtx);
        token_->alive.store(false, std::memory_order_release);
        token_->loop = nullptr;
    }

    if (connecting_fd_ >= 0) {
        ::close(connecting_fd_);
        connecting_fd_ = -1;
    }
    if (!loop_->is_looping()) {
        std::lock_guard<std::mutex> lock(mtx_);
        connection_.reset();
    }
}

void TcpClient::connect() {
    connect_requested_.store(true, std::memory_order_release);
    auto token = token_;
    loop_->run_in_loop([this, token] {
        if (!token->alive.load(std::memory_order_acquire)) {
            return;
        }
        start_connect_in_loop();
    });
}

void TcpClient::disconnect() {
    connect_requested_.store(false, std::memory_order_release);
    auto token = token_;
    loop_->run_in_loop([this, token] {
        if (!token->alive.load(std::memory_order_acquire)) {
            return;
        }
        cancel_connecting_in_loop();
        TcpConnectionPtr conn = connection();
        if (conn) {
            conn->shutdown();
        }
    });
}

void TcpClient::stop() {
    connect_requested_.store(false, std::memory_order_release);
    auto token = token_;
    loop_->run_in_loop([this, token] {
        if (!token->alive.load(std::memory_order_acquire)) {
            return;
        }
        cancel_connecting_in_loop();
    });
}

void TcpClient::cancel_retry_timer_in_loop() {
    if (retry_timer_id_ != 0) {
        loop_->cancel_timer(retry_timer_id_);
        retry_timer_id_ = 0;
    }
}

void TcpClient::cancel_connecting_in_loop() {
    cancel_retry_timer_in_loop();
    ++connect_attempt_id_;
    ++resolve_gen_;
    resolving_ = false;
    cleanup_connecting_channel();
    if (connecting_fd_ >= 0) {
        ::close(connecting_fd_);
        connecting_fd_ = -1;
    }
    connecting_ = false;
}

void TcpClient::cleanup_connecting_channel() {
    if (connecting_channel_) {
        connecting_channel_->disable_all();
        connecting_channel_->remove();
        // Defer unique_ptr destruction until next loop tick so we never destroy Channel inside its callback
        std::shared_ptr<Channel> keep_alive(std::move(connecting_channel_));
        loop_->queue_in_loop([keep_alive] {});
    }
}

void TcpClient::start_connect_in_loop() {
    cancel_retry_timer_in_loop();
    if (!connect_requested_.load(std::memory_order_acquire) || connecting_ || resolving_ ||
        is_connected()) {
        return;
    }

    std::string resolve_err;
    if (SocketAddress::try_resolve_immediate(
            server_ip_, server_port_, /*passive=*/false, &resolved_addrs_, &resolve_err)) {
        addr_idx_ = 0;
        if (resolved_addrs_.empty()) {
            LOG_ERROR("TcpClient [%s] failed to resolve %s:%u: %s",
                      name_.c_str(), server_ip_.c_str(), static_cast<unsigned>(server_port_),
                      resolve_err.c_str());
            schedule_reconnect();
            return;
        }
        try_connect_next_in_loop();
        return;
    }

    // Hostname requires DNS lookup: offload off the Reactor EventLoop.
    resolving_ = true;
    const uint64_t gen = ++resolve_gen_;
    auto token = token_;
    std::string host = server_ip_;
    const uint16_t port = server_port_;
    const bool posted = dns_resolver_pool().try_post(
        [this, token, gen, host = std::move(host), port]() mutable {
            std::string err;
            std::vector<SocketAddress> addrs =
                SocketAddress::resolve(host, port, /*passive=*/false, &err);
            std::lock_guard<std::mutex> lk(token->loop_mtx);
            if (!token->alive.load(std::memory_order_acquire) || !token->loop) {
                return;
            }
            token->loop->queue_in_loop(
                [this, token, gen, addrs = std::move(addrs), err = std::move(err)]() mutable {
                    if (!token->alive.load(std::memory_order_acquire)) {
                        return;
                    }
                    on_dns_resolved_in_loop(gen, std::move(addrs), std::move(err));
                });
        });
    if (!posted) {
        // Fallback if resolver pool is full/stopped: resolve inline rather than hanging.
        resolving_ = false;
        resolved_addrs_ =
            SocketAddress::resolve(server_ip_, server_port_, /*passive=*/false, &resolve_err);
        addr_idx_ = 0;
        if (resolved_addrs_.empty()) {
            LOG_ERROR("TcpClient [%s] failed to resolve %s:%u: %s",
                      name_.c_str(), server_ip_.c_str(), static_cast<unsigned>(server_port_),
                      resolve_err.c_str());
            schedule_reconnect();
            return;
        }
        try_connect_next_in_loop();
    }
}

void TcpClient::on_dns_resolved_in_loop(uint64_t gen,
                                        std::vector<SocketAddress> addrs,
                                        std::string err) {
    if (gen != resolve_gen_) {
        return;
    }
    resolving_ = false;
    if (!connect_requested_.load(std::memory_order_acquire) || connecting_ || is_connected()) {
        return;
    }
    resolved_addrs_ = std::move(addrs);
    addr_idx_ = 0;
    if (resolved_addrs_.empty()) {
        LOG_ERROR("TcpClient [%s] failed to resolve %s:%u: %s",
                  name_.c_str(), server_ip_.c_str(), static_cast<unsigned>(server_port_),
                  err.c_str());
        schedule_reconnect();
        return;
    }
    try_connect_next_in_loop();
}

void TcpClient::try_connect_next_in_loop() {
    while (addr_idx_ < resolved_addrs_.size()) {
        if (!connect_requested_.load(std::memory_order_acquire) || connecting_ || is_connected()) {
            return;
        }

        const SocketAddress& addr = resolved_addrs_[addr_idx_++];
        int sockfd = ::socket(addr.family(), SOCK_STREAM, 0);
        if (sockfd < 0) {
            continue;
        }
        make_nonblock_cloexec(sockfd);

        const int rc = ::connect(sockfd, addr.sockaddr(), addr.socklen());
        const int saved_errno = (rc == 0) ? 0 : errno;

        if (rc == 0) {
            active_peer_ = addr.to_string();
            finish_connect_success(sockfd);
            return;
        }
        if (saved_errno == EINPROGRESS || saved_errno == EINTR || saved_errno == EISCONN) {
            const uint64_t attempt_id = ++connect_attempt_id_;
            auto token = token_;
            try {
                auto ch = std::make_unique<Channel>(loop_, sockfd);
                ch->tie(token);
                ch->set_write_callback([this, token, sockfd, attempt_id] {
                    if (token->alive.load(std::memory_order_acquire)) {
                        handle_connect_writable(sockfd, attempt_id);
                    }
                });
                ch->set_error_callback([this, token, sockfd, attempt_id] {
                    if (token->alive.load(std::memory_order_acquire)) {
                        handle_connect_error(sockfd, attempt_id);
                    }
                });
                connecting_ = true;
                connecting_fd_ = sockfd;
                active_peer_ = addr.to_string();
                connecting_channel_ = std::move(ch);
                connecting_channel_->enable_writing();
            } catch (...) {
                connecting_ = false;
                connecting_fd_ = -1;
                connecting_channel_.reset();
                ::close(sockfd);
                throw;
            }
            return;
        }
        ::close(sockfd);
    }

    schedule_reconnect();
}

void TcpClient::handle_connect_writable(int sockfd, uint64_t attempt_id) {
    if (!connecting_ || sockfd != connecting_fd_ || attempt_id != connect_attempt_id_) {
        return;
    }
    cleanup_connecting_channel();
    connecting_ = false;
    connecting_fd_ = -1;

    int err = 0;
    socklen_t err_len = sizeof(err);
    if (::getsockopt(sockfd, SOL_SOCKET, SO_ERROR, &err, &err_len) < 0) {
        err = errno;
    }

    if (err != 0) {
        ::close(sockfd);
        try_connect_next_in_loop();
        return;
    }

    finish_connect_success(sockfd);
}

void TcpClient::handle_connect_error(int sockfd, uint64_t attempt_id) {
    if (!connecting_ || sockfd != connecting_fd_ || attempt_id != connect_attempt_id_) {
        return;
    }
    cleanup_connecting_channel();
    connecting_ = false;
    connecting_fd_ = -1;
    ::close(sockfd);
    try_connect_next_in_loop();
}

void TcpClient::finish_connect_success(int sockfd) {
    if (!connect_requested_.load(std::memory_order_acquire)) {
        ::close(sockfd);
        return;
    }
    retry_delay_ms_ = 100;

    std::string peer = active_peer_.empty()
                           ? (server_ip_ + ":" + std::to_string(server_port_))
                           : active_peer_;
    std::string conn_name = name_ + "#" + std::to_string(next_conn_id_++);
    std::shared_ptr<TcpConnection> conn;
    try {
        conn = std::make_shared<TcpConnection>(loop_, conn_name, sockfd, peer);
    } catch (...) {
        ::close(sockfd);
        throw;
    }
    conn->set_connection_callback(connection_cb_);
    conn->set_message_callback(message_cb_);
    conn->set_write_complete_callback(write_complete_cb_);
    auto token = token_;
    conn->set_close_callback([this, token](const TcpConnectionPtr& c) {
        if (token->alive.load(std::memory_order_acquire)) {
            remove_connection(c);
        }
    });

    {
        std::lock_guard<std::mutex> lock(mtx_);
        connection_ = conn;
    }
    conn->connect_established();
}

void TcpClient::schedule_reconnect() {
    if (!retry_.load(std::memory_order_relaxed) ||
        !connect_requested_.load(std::memory_order_acquire)) {
        return;
    }
    cancel_retry_timer_in_loop();
    const int delay = retry_delay_ms_;
    retry_delay_ms_ = std::min(retry_delay_ms_ * 2, 3000);
    auto token = token_;
    retry_timer_id_ = loop_->run_after(std::chrono::milliseconds(delay), [this, token] {
        if (!token->alive.load(std::memory_order_acquire)) {
            return;
        }
        retry_timer_id_ = 0;
        start_connect_in_loop();
    });
}

void TcpClient::remove_connection(const TcpConnectionPtr& conn) {
    {
        std::lock_guard<std::mutex> lock(mtx_);
        if (connection_ == conn) {
            connection_.reset();
        }
    }
    loop_->queue_in_loop([conn] { conn->connect_destroyed(); });
    if (retry_.load(std::memory_order_relaxed) &&
        connect_requested_.load(std::memory_order_acquire)) {
        schedule_reconnect();
    }
}

}  // namespace nanorpc::net

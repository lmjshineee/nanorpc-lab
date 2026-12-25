#include "nanorpc/net/tcp_client.hpp"
#include "nanorpc/net/channel.hpp"
#include "nanorpc/net/event_loop.hpp"
#include "nanorpc/net/socket_address.hpp"
#include "nanorpc/log/async_logger.hpp"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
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

TcpClient::TcpClient(EventLoop* loop,
                     std::string server_ip,
                     uint16_t server_port,
                     std::string name)
    : loop_(loop),
      server_ip_(std::move(server_ip)),
      server_port_(server_port),
      name_(std::move(name)) {}

TcpClient::~TcpClient() {
    stop();
    TcpConnectionPtr conn;
    {
        std::lock_guard<std::mutex> lock(mtx_);
        conn = std::move(connection_);
    }
    if (conn) {
        EventLoop* loop = loop_;
        loop->run_in_loop([conn] {
            conn->set_close_callback({});
            conn->connect_destroyed();
        });
    }
}

void TcpClient::connect() {
    connect_requested_.store(true, std::memory_order_release);
    loop_->run_in_loop([this] { start_connect_in_loop(); });
}

void TcpClient::disconnect() {
    connect_requested_.store(false, std::memory_order_release);
    loop_->run_in_loop([this] {
        if (retry_timer_id_ != 0) {
            loop_->cancel_timer(retry_timer_id_);
            retry_timer_id_ = 0;
        }
        cleanup_connecting_channel();
        if (connecting_fd_ >= 0) {
            ::close(connecting_fd_);
            connecting_fd_ = -1;
        }
        connecting_ = false;
    });

    TcpConnectionPtr conn = connection();
    if (conn) {
        conn->shutdown();
    }
}

void TcpClient::stop() {
    connect_requested_.store(false, std::memory_order_release);
    loop_->run_in_loop([this] {
        if (retry_timer_id_ != 0) {
            loop_->cancel_timer(retry_timer_id_);
            retry_timer_id_ = 0;
        }
        cleanup_connecting_channel();
        if (connecting_fd_ >= 0) {
            ::close(connecting_fd_);
            connecting_fd_ = -1;
        }
        connecting_ = false;
    });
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
    if (!connect_requested_.load(std::memory_order_acquire) || connecting_ || is_connected()) {
        return;
    }

    std::string resolve_err;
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
            connecting_ = true;
            connecting_fd_ = sockfd;
            active_peer_ = addr.to_string();
            connecting_channel_ = std::make_unique<Channel>(loop_, sockfd);
            connecting_channel_->set_write_callback(
                [this, sockfd] { handle_connect_writable(sockfd); });
            connecting_channel_->set_error_callback(
                [this, sockfd] { handle_connect_error(sockfd); });
            connecting_channel_->enable_writing();
            return;
        }
        ::close(sockfd);
    }

    schedule_reconnect();
}

void TcpClient::handle_connect_writable(int sockfd) {
    if (!connecting_ || sockfd != connecting_fd_) {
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

void TcpClient::handle_connect_error(int sockfd) {
    if (!connecting_ || sockfd != connecting_fd_) {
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
    auto conn = std::make_shared<TcpConnection>(loop_, conn_name, sockfd, peer);
    conn->set_connection_callback(connection_cb_);
    conn->set_message_callback(message_cb_);
    conn->set_write_complete_callback(write_complete_cb_);
    conn->set_close_callback([this](const TcpConnectionPtr& c) { remove_connection(c); });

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
    const int delay = retry_delay_ms_;
    retry_delay_ms_ = std::min(retry_delay_ms_ * 2, 3000);
    retry_timer_id_ = loop_->run_after(std::chrono::milliseconds(delay), [this] {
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

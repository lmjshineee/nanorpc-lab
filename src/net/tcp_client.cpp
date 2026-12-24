#include "nanorpc/net/tcp_client.hpp"
#include "nanorpc/net/channel.hpp"
#include "nanorpc/net/event_loop.hpp"
#include "nanorpc/log/async_logger.hpp"

#include <algorithm>
#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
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

    int sockfd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (sockfd < 0) {
        schedule_reconnect();
        return;
    }
    make_nonblock_cloexec(sockfd);

    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(server_port_);
    if (::inet_pton(AF_INET, server_ip_.c_str(), &addr.sin_addr) <= 0) {
        ::close(sockfd);
        LOG_ERROR("TcpClient [%s] invalid IP: %s", name_.c_str(), server_ip_.c_str());
        return;
    }

    const int rc = ::connect(sockfd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr));
    const int saved_errno = (rc == 0) ? 0 : errno;

    if (rc == 0) {
        finish_connect_success(sockfd);
    } else if (saved_errno == EINPROGRESS || saved_errno == EINTR || saved_errno == EISCONN) {
        connecting_ = true;
        connecting_fd_ = sockfd;
        connecting_channel_ = std::make_unique<Channel>(loop_, sockfd);
        connecting_channel_->set_write_callback([this, sockfd] { handle_connect_writable(sockfd); });
        connecting_channel_->set_error_callback([this, sockfd] { handle_connect_error(sockfd); });
        connecting_channel_->enable_writing();
    } else {
        ::close(sockfd);
        schedule_reconnect();
    }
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
        schedule_reconnect();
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
    schedule_reconnect();
}

void TcpClient::finish_connect_success(int sockfd) {
    if (!connect_requested_.load(std::memory_order_acquire)) {
        ::close(sockfd);
        return;
    }
    retry_delay_ms_ = 100;

    std::string peer = server_ip_ + ":" + std::to_string(server_port_);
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

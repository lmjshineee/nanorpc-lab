#include "nanorpc/net/tcp_connection.hpp"
#include "nanorpc/net/channel.hpp"
#include "nanorpc/net/event_loop.hpp"
#include "nanorpc/log/async_logger.hpp"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

namespace nanorpc::net {

namespace {

// Clamp per-syscall write/send size well below INT_MAX (required on macOS/Darwin).
constexpr std::size_t kMaxSingleWrite = 64 * 1024 * 1024;

void configure_tcp_socket(int fd) {
    int opt = 1;
    struct sockaddr_storage local{};
    socklen_t local_len = sizeof(local);
    const bool is_ip =
        ::getsockname(fd, reinterpret_cast<struct sockaddr*>(&local), &local_len) == 0 &&
        (local.ss_family == AF_INET || local.ss_family == AF_INET6);
    if (is_ip) {
        ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(opt));
        ::setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &opt, sizeof(opt));
    }
#if defined(SO_NOSIGPIPE)
    ::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &opt, sizeof(opt));
#endif
}

}  // namespace

TcpConnection::TcpConnection(EventLoop* loop,
                             std::string name,
                             int sockfd,
                             std::string peer_addr)
    : loop_(loop),
      name_(std::move(name)),
      sockfd_(sockfd),
      peer_addr_(std::move(peer_addr)),
      channel_(std::make_unique<Channel>(loop, sockfd)) {
    configure_tcp_socket(sockfd_);
    channel_->set_read_callback([this] { handle_read(); });
    channel_->set_write_callback([this] { handle_write(); });
    channel_->set_close_callback([this] { handle_close(); });
    channel_->set_error_callback([this] { handle_error(); });
}

TcpConnection::~TcpConnection() {
    if (sockfd_ >= 0) {
        ::close(sockfd_);
    }
}

void TcpConnection::connect_established() {
    state_.store(State::kConnected, std::memory_order_release);
    channel_->tie(shared_from_this());
    channel_->enable_reading();
    if (connection_cb_) {
        connection_cb_(shared_from_this());
    }
}

void TcpConnection::connect_destroyed() {
    flush_queued_ = false;
    const State prev = state_.exchange(State::kDisconnected, std::memory_order_acq_rel);
    channel_->disable_all();
    if (prev == State::kConnected || prev == State::kDisconnecting) {
        if (connection_cb_) {
            connection_cb_(shared_from_this());
        }
    }
    channel_->remove();
}

void TcpConnection::send(std::string_view data) {
    if (data.empty() || state_.load(std::memory_order_acquire) != State::kConnected) {
        return;
    }
    if (loop_->is_in_loop_thread()) {
        send_in_loop(data.data(), data.size());
    } else {
        std::string copy(data);
        loop_->queue_in_loop([self = shared_from_this(), buf = std::move(copy)] {
            self->send_in_loop(buf.data(), buf.size());
        });
    }
}

void TcpConnection::send(std::string&& data) {
    if (data.empty() || state_.load(std::memory_order_acquire) != State::kConnected) {
        return;
    }
    if (loop_->is_in_loop_thread()) {
        send_in_loop(data.data(), data.size());
    } else {
        loop_->queue_in_loop([self = shared_from_this(), buf = std::move(data)] {
            self->send_in_loop(buf.data(), buf.size());
        });
    }
}

void TcpConnection::send_in_loop(const void* data, std::size_t len) {
    if (len == 0 || state_.load(std::memory_order_acquire) == State::kDisconnected) {
        return;
    }

    // Coalesce sends issued while the owner loop is dispatching events/functors.
    if (loop_->in_batch() && !channel_->is_writing()) {
        if (max_output_bytes_ > 0 &&
            (len > max_output_bytes_ || output_buffer_.readable_bytes() > max_output_bytes_ - len)) {
            LOG_WARN("TcpConnection [%s] output buffer exceeded cap (%zu bytes), closing",
                     name_.c_str(), max_output_bytes_);
            handle_close();
            return;
        }
        output_buffer_.append(data, len);
        if (output_buffer_.readable_bytes() >= 65536) {
            flush_output_in_loop();
        } else if (!flush_queued_) {
            flush_queued_ = true;
            loop_->queue_conn_flush(shared_from_this());
        }
        return;
    }

    ssize_t nwrote = 0;
    std::size_t remaining = len;
    bool fault_error = false;

    // Fast path: write directly to kernel socket buffer if output queue is currently empty
    if (!channel_->is_writing() && output_buffer_.readable_bytes() == 0) {
        const std::size_t to_write = std::min(len, kMaxSingleWrite);
#if defined(MSG_NOSIGNAL)
        nwrote = ::send(sockfd_, data, to_write, MSG_NOSIGNAL);
#else
        nwrote = ::write(sockfd_, data, to_write);
#endif
        if (nwrote >= 0) {
            remaining = len - static_cast<std::size_t>(nwrote);
            if (remaining == 0 && write_complete_cb_) {
                loop_->queue_in_loop([self = shared_from_this()] {
                    if (self->write_complete_cb_) {
                        self->write_complete_cb_(self);
                    }
                });
            }
        } else {
            nwrote = 0;
            if (errno != EWOULDBLOCK && errno != EAGAIN && errno != EINTR) {
                if (errno == EPIPE || errno == ECONNRESET) {
                    fault_error = true;
                }
            }
        }
    }

    if (fault_error) {
        handle_close();
        return;
    }

    if (remaining > 0) {
        if (max_output_bytes_ > 0 &&
            (remaining > max_output_bytes_ ||
             output_buffer_.readable_bytes() > max_output_bytes_ - remaining)) {
            LOG_WARN("TcpConnection [%s] output buffer exceeded cap (%zu bytes), closing",
                     name_.c_str(), max_output_bytes_);
            handle_close();
            return;
        }
        output_buffer_.append(static_cast<const char*>(data) + nwrote, remaining);
        if (!channel_->is_writing()) {
            channel_->enable_writing();
        }
    }
}

void TcpConnection::shutdown() {
    State expected = State::kConnected;
    if (state_.compare_exchange_strong(expected, State::kDisconnecting, std::memory_order_acq_rel)) {
        loop_->run_in_loop([self = shared_from_this()] { self->shutdown_in_loop(); });
    }
}

void TcpConnection::shutdown_in_loop() {
    if (!channel_->is_writing() && output_buffer_.readable_bytes() > 0) {
        flush_output_in_loop();
    }
    if (!channel_->is_writing() && output_buffer_.readable_bytes() == 0) {
        ::shutdown(sockfd_, SHUT_WR);
    }
}

void TcpConnection::flush_output_in_loop() {
    flush_queued_ = false;
    if (state_.load(std::memory_order_acquire) == State::kDisconnected ||
        channel_->is_writing() ||
        output_buffer_.readable_bytes() == 0) {
        return;
    }

    const std::size_t len = std::min(output_buffer_.readable_bytes(), kMaxSingleWrite);
#if defined(MSG_NOSIGNAL)
    const ssize_t nwrote = ::send(sockfd_, output_buffer_.peek(), len, MSG_NOSIGNAL);
#else
    const ssize_t nwrote = ::write(sockfd_, output_buffer_.peek(), len);
#endif
    bool fault_error = false;
    if (nwrote > 0) {
        output_buffer_.retrieve(static_cast<std::size_t>(nwrote));
    } else if (nwrote < 0) {
        if (errno != EWOULDBLOCK && errno != EAGAIN && errno != EINTR) {
            if (errno == EPIPE || errno == ECONNRESET) {
                fault_error = true;
                output_buffer_.retrieve_all();
            }
        }
    }

    if (fault_error) {
        handle_close();
        return;
    }

    if (output_buffer_.readable_bytes() > 0) {
        channel_->enable_writing();
    } else if (output_buffer_.readable_bytes() == 0) {
        if (write_complete_cb_) {
            loop_->queue_in_loop([self = shared_from_this()] {
                if (self->write_complete_cb_) {
                    self->write_complete_cb_(self);
                }
            });
        }
        if (state_.load(std::memory_order_acquire) == State::kDisconnecting) {
            shutdown_in_loop();
        }
    }
}

void TcpConnection::force_close() {
    State cur = state_.load(std::memory_order_acquire);
    while (cur == State::kConnected) {
        if (state_.compare_exchange_weak(
                cur, State::kDisconnecting, std::memory_order_acq_rel, std::memory_order_acquire)) {
            loop_->queue_in_loop([self = shared_from_this()] { self->handle_close(); });
            return;
        }
    }
    if (cur == State::kDisconnecting) {
        loop_->queue_in_loop([self = shared_from_this()] { self->handle_close(); });
    }
}

void TcpConnection::handle_read() {
    int saved_errno = 0;
    const ssize_t n = input_buffer_.read_fd(sockfd_, &saved_errno);
    if (n > 0) {
        if (max_input_bytes_ > 0 && input_buffer_.readable_bytes() > max_input_bytes_) {
            LOG_WARN("TcpConnection [%s] input buffer exceeded cap (%zu bytes), closing",
                     name_.c_str(), max_input_bytes_);
            handle_close();
            return;
        }
        if (message_cb_) {
            message_cb_(shared_from_this(), &input_buffer_);
        }
    } else if (n == 0) {
        handle_close();
    } else {
        if (saved_errno != EAGAIN && saved_errno != EWOULDBLOCK && saved_errno != EINTR) {
            if (saved_errno != ECONNRESET && saved_errno != EPIPE) {
                LOG_WARN("TcpConnection [%s] read error: %s",
                         name_.c_str(), std::strerror(saved_errno));
            }
            handle_close();
        }
    }
}

void TcpConnection::handle_write() {
    if (!channel_->is_writing()) {
        return;
    }
    const std::size_t to_write = std::min(output_buffer_.readable_bytes(), kMaxSingleWrite);
#if defined(MSG_NOSIGNAL)
    const ssize_t n = ::send(sockfd_, output_buffer_.peek(), to_write, MSG_NOSIGNAL);
#else
    const ssize_t n = ::write(sockfd_, output_buffer_.peek(), to_write);
#endif
    if (n > 0) {
        output_buffer_.retrieve(static_cast<std::size_t>(n));
        if (output_buffer_.readable_bytes() == 0) {
            channel_->disable_writing();
            if (write_complete_cb_) {
                loop_->queue_in_loop([self = shared_from_this()] {
                    if (self->write_complete_cb_) {
                        self->write_complete_cb_(self);
                    }
                });
            }
            if (state_.load(std::memory_order_acquire) == State::kDisconnecting) {
                shutdown_in_loop();
            }
        }
    } else if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
        handle_close();
    }
}

void TcpConnection::handle_close() {
    flush_queued_ = false;
    const State prev = state_.exchange(State::kDisconnected, std::memory_order_acq_rel);
    if (prev == State::kDisconnected) {
        return;
    }
    channel_->disable_all();

    TcpConnectionPtr guard_this(shared_from_this());
    if (connection_cb_) {
        connection_cb_(guard_this);
    }
    if (close_cb_) {
        close_cb_(guard_this);
    }
}

void TcpConnection::handle_error() {
    int optval = 0;
    socklen_t optlen = sizeof(optval);
    if (::getsockopt(sockfd_, SOL_SOCKET, SO_ERROR, &optval, &optlen) < 0) {
        optval = errno;
    }
    if (optval != 0) {
        if (optval != ECONNRESET && optval != EPIPE) {
            LOG_WARN("TcpConnection [%s] socket error: %s", name_.c_str(), std::strerror(optval));
        }
        handle_close();
    }
}

}  // namespace nanorpc::net

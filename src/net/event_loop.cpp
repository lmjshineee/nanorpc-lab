#include "nanorpc/net/event_loop.hpp"
#include "nanorpc/net/channel.hpp"
#include "nanorpc/net/poller.hpp"
#include "nanorpc/net/tcp_connection.hpp"
#include "nanorpc/log/async_logger.hpp"

#include <cerrno>
#include <csignal>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <stdexcept>
#include <unistd.h>

#if defined(__linux__)
#include <sys/eventfd.h>
#endif

namespace nanorpc::net {

namespace {

void ignore_sigpipe_once() {
    static std::once_flag flag;
    std::call_once(flag, [] { ::signal(SIGPIPE, SIG_IGN); });
}

#if !defined(__linux__)
void set_nonblock_cloexec(int fd) {
    int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags >= 0) {
        ::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    }
    int fd_flags = ::fcntl(fd, F_GETFD, 0);
    if (fd_flags >= 0) {
        ::fcntl(fd, F_SETFD, fd_flags | FD_CLOEXEC);
    }
}
#endif

}  // namespace

EventLoop::EventLoop()
    : thread_id_(std::this_thread::get_id()),
      poller_(Poller::new_default_poller(this)) {
    ignore_sigpipe_once();

#if defined(__linux__)
    wakeup_read_fd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (wakeup_read_fd_ < 0) {
        throw std::runtime_error("eventfd() failed in EventLoop");
    }
    wakeup_write_fd_ = wakeup_read_fd_;
#else
    int pipe_fds[2] = {-1, -1};
    if (::pipe(pipe_fds) < 0) {
        throw std::runtime_error("pipe() failed in EventLoop");
    }
    set_nonblock_cloexec(pipe_fds[0]);
    set_nonblock_cloexec(pipe_fds[1]);
    wakeup_read_fd_ = pipe_fds[0];
    wakeup_write_fd_ = pipe_fds[1];
#endif

    wakeup_channel_ = std::make_unique<Channel>(this, wakeup_read_fd_);
    wakeup_channel_->set_read_callback([this] { handle_wakeup(); });
    wakeup_channel_->enable_reading();
}

EventLoop::~EventLoop() {
    wakeup_channel_->disable_all();
    wakeup_channel_->remove();
    std::lock_guard<std::mutex> lock(wakeup_mtx_);
    if (wakeup_read_fd_ >= 0) {
        ::close(wakeup_read_fd_);
    }
    if (wakeup_write_fd_ >= 0 && wakeup_write_fd_ != wakeup_read_fd_) {
        ::close(wakeup_write_fd_);
    }
    wakeup_read_fd_ = -1;
    wakeup_write_fd_ = -1;
}

void EventLoop::loop() {
    looping_.store(true, std::memory_order_release);

    while (!quit_.load(std::memory_order_acquire)) {
        active_channels_.clear();
        const int timeout_ms = timer_queue_.next_timeout_ms(std::chrono::steady_clock::now(), 2000);
        poller_->poll(timeout_ms, &active_channels_);

        in_batch_ = true;
        for (Channel* channel : active_channels_) {
            channel->handle_event();
        }
        in_batch_ = false;
        flush_pending_conns();

        in_batch_ = true;
        timer_queue_.process_expired(std::chrono::steady_clock::now());
        in_batch_ = false;
        flush_pending_conns();
        do_pending_functors();
    }

    // Final drain on loop exit
    do_pending_functors();
    looping_.store(false, std::memory_order_release);
}

void EventLoop::quit() {
    std::lock_guard<std::mutex> lock(wakeup_mtx_);
    quit_.store(true, std::memory_order_release);
    if (!is_in_loop_thread() && wakeup_write_fd_ >= 0) {
        uint64_t one = 1;
        ssize_t n = 0;
        do {
            n = ::write(wakeup_write_fd_, &one, sizeof(one));
        } while (n < 0 && errno == EINTR);
        (void)n;
    }
}

void EventLoop::run_in_loop(Functor cb) {
    if (is_in_loop_thread()) {
        if (cb) {
            cb();
        }
    } else {
        queue_in_loop(std::move(cb));
    }
}

void EventLoop::queue_in_loop(Functor cb) {
    if (!cb) {
        return;
    }
    bool need_wakeup = false;
    {
        std::lock_guard<std::mutex> lock(mtx_);
        pending_functors_.push_back(std::move(cb));
        if (!is_in_loop_thread() || calling_pending_functors_.load(std::memory_order_acquire)) {
            if (!wakeup_pending_) {
                wakeup_pending_ = true;
                need_wakeup = true;
            }
        }
    }
    if (need_wakeup) {
        wakeup();
    }
}

void EventLoop::wakeup() {
    std::lock_guard<std::mutex> lock(wakeup_mtx_);
    if (wakeup_write_fd_ >= 0) {
        uint64_t one = 1;
        ssize_t n = 0;
        do {
            n = ::write(wakeup_write_fd_, &one, sizeof(one));
        } while (n < 0 && errno == EINTR);
        (void)n;
    }
}

void EventLoop::handle_wakeup() {
#if defined(__linux__)
    uint64_t one = 0;
    const ssize_t n = ::read(wakeup_read_fd_, &one, sizeof(one));
    (void)n;
#else
    uint64_t buf[8];
    while (::read(wakeup_read_fd_, buf, sizeof(buf)) > 0) {
    }
#endif
}

void EventLoop::do_pending_functors() {
    std::vector<Functor> functors;
    calling_pending_functors_.store(true, std::memory_order_release);
    {
        std::lock_guard<std::mutex> lock(mtx_);
        functors.swap(pending_functors_);
        wakeup_pending_ = false;
    }
    in_batch_ = true;
    for (auto& fn : functors) {
        fn();
    }
    in_batch_ = false;
    flush_pending_conns();
    calling_pending_functors_.store(false, std::memory_order_release);
}

void EventLoop::queue_conn_flush(std::shared_ptr<TcpConnection> conn) {
    if (conn) {
        pending_flush_conns_.push_back(std::move(conn));
    }
}

void EventLoop::flush_pending_conns() {
    std::vector<std::shared_ptr<TcpConnection>> conns;
    while (!pending_flush_conns_.empty()) {
        conns.swap(pending_flush_conns_);
        for (auto& conn : conns) {
            conn->flush_output_in_loop();
        }
        conns.clear();
    }
}

void EventLoop::update_channel(Channel* channel) {
    poller_->update_channel(channel);
}

void EventLoop::remove_channel(Channel* channel) {
    poller_->remove_channel(channel);
}

bool EventLoop::has_channel(Channel* channel) const {
    return poller_->has_channel(channel);
}

TimerId EventLoop::run_after(std::chrono::milliseconds delay, TimerCallback cb) {
    const TimerId id = TimerQueue::allocate_id();
    const Timestamp exp = TimerQueue::add_duration_clamped(std::chrono::steady_clock::now(), delay);
    if (is_in_loop_thread()) {
        timer_queue_.add_timer_in_loop(id, exp, std::chrono::milliseconds(0), std::move(cb));
    } else {
        queue_in_loop([this, id, exp, cb = std::move(cb)]() mutable {
            timer_queue_.add_timer_in_loop(id, exp, std::chrono::milliseconds(0), std::move(cb));
        });
    }
    return id;
}

TimerId EventLoop::run_every(std::chrono::milliseconds interval, TimerCallback cb) {
    const TimerId id = TimerQueue::allocate_id();
    const Timestamp exp =
        TimerQueue::add_duration_clamped(std::chrono::steady_clock::now(), interval);
    if (is_in_loop_thread()) {
        timer_queue_.add_timer_in_loop(id, exp, interval, std::move(cb));
    } else {
        queue_in_loop([this, id, exp, interval, cb = std::move(cb)]() mutable {
            timer_queue_.add_timer_in_loop(id, exp, interval, std::move(cb));
        });
    }
    return id;
}

void EventLoop::add_timer_with_id_in_loop(TimerId id, Timestamp expiration, TimerCallback cb) {
    timer_queue_.add_timer_in_loop(id, expiration, std::chrono::milliseconds(0), std::move(cb));
}

void EventLoop::cancel_timer(TimerId id) {
    if (id == 0) {
        return;
    }
    if (is_in_loop_thread()) {
        timer_queue_.cancel_in_loop(id);
    } else {
        queue_in_loop([this, id] { timer_queue_.cancel_in_loop(id); });
    }
}

}  // namespace nanorpc::net

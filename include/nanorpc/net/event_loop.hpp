#pragma once

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

#include "nanorpc/net/timer_queue.hpp"

namespace nanorpc::net {

class Channel;
class Poller;
class TcpConnection;

// One-Loop-Per-Thread Reactor core.
// Integrates Poller (epoll/kqueue), cross-thread wakeup (eventfd/pipe), and min-heap TimerQueue.
class EventLoop {
public:
    using Functor = std::function<void()>;

    EventLoop();
    ~EventLoop();

    EventLoop(const EventLoop&) = delete;
    EventLoop& operator=(const EventLoop&) = delete;

    void loop();
    void quit();

    bool is_in_loop_thread() const noexcept {
        return thread_id_ == std::this_thread::get_id();
    }
    bool is_looping() const noexcept {
        return looping_.load(std::memory_order_acquire);
    }

    void run_in_loop(Functor cb);
    void queue_in_loop(Functor cb);
    void wakeup();

    void update_channel(Channel* channel);
    void remove_channel(Channel* channel);
    bool has_channel(Channel* channel) const;

    TimerId run_after(std::chrono::milliseconds delay, TimerCallback cb);
    TimerId run_every(std::chrono::milliseconds interval, TimerCallback cb);
    void add_timer_with_id_in_loop(TimerId id, Timestamp expiration, TimerCallback cb);
    void cancel_timer(TimerId id);

    bool in_batch() const noexcept { return in_batch_; }
    void queue_conn_flush(std::shared_ptr<TcpConnection> conn);

private:
    void handle_wakeup();
    void do_pending_functors();
    void flush_pending_conns();

    std::atomic<bool> looping_{false};
    std::atomic<bool> quit_{false};
    std::atomic<bool> calling_pending_functors_{false};

    const std::thread::id thread_id_;
    std::unique_ptr<Poller> poller_;
    TimerQueue timer_queue_;

    std::mutex wakeup_mtx_;
    int wakeup_read_fd_{-1};
    int wakeup_write_fd_{-1};
    std::unique_ptr<Channel> wakeup_channel_;

    std::vector<Channel*> active_channels_;

    bool in_batch_{false};
    std::vector<std::shared_ptr<TcpConnection>> pending_flush_conns_;

    std::mutex mtx_;
    bool wakeup_pending_{false};
    std::vector<Functor> pending_functors_;
};

}  // namespace nanorpc::net

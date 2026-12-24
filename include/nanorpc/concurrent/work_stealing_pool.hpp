#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "nanorpc/concurrent/thread_pool.hpp"

namespace nanorpc::concurrent {

// Work-stealing thread pool with one mutex-protected deque per worker.
// Local pops are LIFO (back of the worker's own deque) for cache locality;
// steals are FIFO (front of a peer's deque) so older work migrates first.
// Idle workers sleep on a condition variable instead of busy-spinning.
class WorkStealingPool {
public:
    using Task = std::function<void()>;

private:
    struct WorkerQueue {
        std::mutex mtx;
        std::deque<Task> tasks;
    };

public:
    explicit WorkStealingPool(std::size_t num_threads = std::thread::hardware_concurrency()) {
        if (num_threads == 0) {
            num_threads = 1;
        }
        queues_.reserve(num_threads);
        for (std::size_t i = 0; i < num_threads; ++i) {
            queues_.push_back(std::make_unique<WorkerQueue>());
        }
        workers_.reserve(num_threads);
        for (std::size_t i = 0; i < num_threads; ++i) {
            workers_.emplace_back(std::thread([this, i] { worker_loop(i); }));
        }
    }

    ~WorkStealingPool() { shutdown(); }

    WorkStealingPool(const WorkStealingPool&) = delete;
    WorkStealingPool& operator=(const WorkStealingPool&) = delete;

    template <typename F, typename... Args>
    auto submit(F&& f, Args&&... args)
        -> std::future<std::invoke_result_t<std::decay_t<F>, std::decay_t<Args>...>> {
        using ReturnType = std::invoke_result_t<std::decay_t<F>, std::decay_t<Args>...>;

        auto bound = [fn = std::forward<F>(f),
                      tup = std::make_tuple(std::forward<Args>(args)...)]() mutable -> ReturnType {
            return std::apply(std::move(fn), std::move(tup));
        };

        auto task_ptr = std::make_shared<std::packaged_task<ReturnType()>>(std::move(bound));
        std::future<ReturnType> future = task_ptr->get_future();

        if (!post([task_ptr]() { (*task_ptr)(); })) {
            throw std::runtime_error("WorkStealingPool::submit on stopped pool");
        }
        return future;
    }

    // Fire-and-forget submission. When called from a worker thread of this
    // pool the task is placed on that worker's own deque (thread-local hint);
    // otherwise tasks are distributed round-robin. Returns false if stopped.
    bool post(Task task) {
        {
            std::lock_guard<std::mutex> lk(sleep_mtx_);
            if (stopping_.load(std::memory_order_relaxed)) {
                return false;
            }

            const std::size_t n = queues_.size();
            std::size_t target = 0;
            if (tls_pool_ == this && tls_index_ < n) {
                target = tls_index_;
            } else {
                target = next_.fetch_add(1, std::memory_order_relaxed) % n;
            }

            auto& q = *queues_[target];
            std::lock_guard<std::mutex> qlk(q.mtx);
            pending_.fetch_add(1, std::memory_order_acq_rel);
            q.tasks.push_back(std::move(task));
        }
        cv_.notify_one();
        return true;
    }

    // Idempotent graceful shutdown: stops new submissions, drains all queued
    // tasks across every worker, then joins the worker threads.
    void shutdown() {
        {
            std::lock_guard<std::mutex> lk(sleep_mtx_);
            stopping_.store(true, std::memory_order_release);
        }
        cv_.notify_all();

        std::lock_guard<std::mutex> jlk(join_mtx_);
        for (auto& worker : workers_) {
            worker.join();
        }
    }

    std::size_t worker_count() const noexcept { return workers_.size(); }
    std::size_t completed_tasks() const noexcept {
        return completed_.load(std::memory_order_relaxed);
    }
    uint64_t steal_count() const noexcept {
        return steal_count_.load(std::memory_order_relaxed);
    }

private:
    bool try_pop_task(std::size_t idx, Task& out) {
        // Local LIFO pop from the back for cache locality.
        {
            auto& q = *queues_[idx];
            std::lock_guard<std::mutex> lk(q.mtx);
            if (!q.tasks.empty()) {
                out = std::move(q.tasks.back());
                q.tasks.pop_back();
                pending_.fetch_sub(1, std::memory_order_acq_rel);
                return true;
            }
        }

        // Steal FIFO from the front of peer deques, scanning round-robin.
        const std::size_t n = queues_.size();
        for (std::size_t offset = 1; offset < n; ++offset) {
            const std::size_t peer = (idx + offset) % n;
            auto& q = *queues_[peer];
            std::lock_guard<std::mutex> lk(q.mtx);
            if (!q.tasks.empty()) {
                out = std::move(q.tasks.front());
                q.tasks.pop_front();
                pending_.fetch_sub(1, std::memory_order_acq_rel);
                steal_count_.fetch_add(1, std::memory_order_relaxed);
                return true;
            }
        }
        return false;
    }

    void worker_loop(std::size_t idx) {
        tls_pool_ = this;
        tls_index_ = idx;
        for (;;) {
            Task task;
            if (try_pop_task(idx, task)) {
                if (task) {
                    task();
                    completed_.fetch_add(1, std::memory_order_relaxed);
                }
                continue;
            }

            std::unique_lock<std::mutex> lk(sleep_mtx_);
            if (stopping_.load(std::memory_order_acquire) &&
                pending_.load(std::memory_order_acquire) == 0) {
                break;
            }
            cv_.wait(lk, [this] {
                return stopping_.load(std::memory_order_acquire) ||
                       pending_.load(std::memory_order_acquire) > 0;
            });
        }
        tls_pool_ = nullptr;
    }

    std::vector<std::unique_ptr<WorkerQueue>> queues_;
    std::vector<ScopedThread> workers_;
    std::mutex join_mtx_;
    std::mutex sleep_mtx_;
    std::condition_variable cv_;
    std::atomic<std::size_t> pending_{0};
    std::atomic<bool> stopping_{false};
    std::atomic<std::size_t> next_{0};
    std::atomic<std::size_t> completed_{0};
    std::atomic<uint64_t> steal_count_{0};

    inline static thread_local WorkStealingPool* tls_pool_ = nullptr;
    inline static thread_local std::size_t tls_index_ = 0;
};

}  // namespace nanorpc::concurrent

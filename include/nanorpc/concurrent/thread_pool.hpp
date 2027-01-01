#pragma once

#include <atomic>
#include <cstddef>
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

#include "nanorpc/concurrent/blocking_queue.hpp"

namespace nanorpc::concurrent {

// RAII wrapper around std::thread preventing std::terminate on scope exit.
class ScopedThread {
public:
    ScopedThread() noexcept = default;
    explicit ScopedThread(std::thread t) noexcept : thread_(std::move(t)) {}
    ~ScopedThread() { join(); }

    ScopedThread(const ScopedThread&) = delete;
    ScopedThread& operator=(const ScopedThread&) = delete;
    ScopedThread(ScopedThread&&) noexcept = default;
    ScopedThread& operator=(ScopedThread&& other) noexcept {
        if (this != &other) {
            join();
            thread_ = std::move(other.thread_);
        }
        return *this;
    }

    void join() {
        if (thread_.joinable() && thread_.get_id() != std::this_thread::get_id()) {
            thread_.join();
        }
    }

    std::thread::id get_id() const noexcept { return thread_.get_id(); }

private:
    std::thread thread_;
};

// Lightweight modern C++ ThreadPool (<= 200 lines) backed by BlockingQueue.
class ThreadPool {
public:
    using Task = std::function<void()>;

    explicit ThreadPool(std::size_t num_threads = std::thread::hardware_concurrency(),
                        std::size_t max_queue_size = 0)
        : tasks_(max_queue_size) {
        if (num_threads == 0) {
            num_threads = 1;
        }
        workers_.reserve(num_threads);
        try {
            for (std::size_t i = 0; i < num_threads; ++i) {
                workers_.emplace_back(std::thread([this] { worker_loop(); }));
            }
        } catch (...) {
            shutdown();
            throw;
        }
    }

    ~ThreadPool() { shutdown(); }

    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;

    // Submit any callable with arguments and obtain a std::future<R>.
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

        if (!tasks_.push([task_ptr]() { (*task_ptr)(); })) {
            throw std::runtime_error("ThreadPool::submit on stopped pool");
        }
        return future;
    }

    // Fast-path fire-and-forget submission without future/packaged_task allocation.
    bool post(Task task) { return tasks_.push(std::move(task)); }

    bool try_post(Task task) { return tasks_.try_push(std::move(task)); }

    std::size_t try_post_batch(std::vector<Task>& batch) {
        return tasks_.try_push_batch(batch.begin(), batch.end());
    }

    // Graceful idempotent shutdown: closes task queue, drains pending work, joins threads.
    void shutdown() {
        tasks_.close();
        std::lock_guard<std::mutex> lock(join_mtx_);
        for (auto& worker : workers_) {
            worker.join();
        }
    }

    std::size_t worker_count() const noexcept { return workers_.size(); }
    std::size_t pending_tasks() const { return tasks_.size(); }
    std::size_t completed_tasks() const noexcept {
        return completed_.load(std::memory_order_acquire);
    }

private:
    void worker_loop() {
        std::vector<Task> batch;
        batch.reserve(8);
        while (tasks_.pop_batch(batch, 8) > 0) {
            std::size_t executed = 0;
            for (auto& task : batch) {
                if (task) {
                    try {
                        task();
                    } catch (...) {
                        // Isolate bare fire-and-forget task exceptions from killing workers.
                    }
                    ++executed;
                }
            }
            if (executed > 0) {
                completed_.fetch_add(executed, std::memory_order_release);
            }
        }
    }

    BlockingQueue<Task> tasks_;
    std::mutex join_mtx_;
    std::atomic<std::size_t> completed_{0};
    // Declared last so all synchronization/state members outlive worker threads.
    std::vector<ScopedThread> workers_;
};

}  // namespace nanorpc::concurrent

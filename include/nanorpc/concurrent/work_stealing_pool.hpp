#pragma once

#include <algorithm>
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

// Work-stealing thread pool with one cache-line-aligned deque per worker.
// - Local pops are LIFO (back of the worker's own deque) with small adaptive batching
//   for cache locality while leaving older tasks at the front for idle peers.
// - Steals check per-queue approx_size and use non-blocking try_to_lock (FIFO front)
//   so scanning empty or busy peer queues never blocks.
// - Hot-path submissions avoid acquiring the global sleep mutex unless workers are parked.
// - Optional max_queue_size provides non-blocking backpressure via try_post / try_post_batch.
class WorkStealingPool {
public:
    using Task = std::function<void()>;

private:
    static constexpr uint64_t kStopBit = uint64_t{1} << 63;
    static constexpr std::size_t kMaxLocalBatch = 8;
    static constexpr std::size_t kMinBatchChunk = 4;

    struct alignas(64) WorkerQueue {
        std::mutex mtx;
        std::atomic<std::size_t> approx_size{0};
        std::deque<Task> tasks;
    };

public:
    explicit WorkStealingPool(std::size_t num_threads = std::thread::hardware_concurrency(),
                              std::size_t max_queue_size = 0)
        : max_queue_size_(max_queue_size) {
        if (num_threads == 0) {
            num_threads = 1;
        }
        queues_.reserve(num_threads);
        for (std::size_t i = 0; i < num_threads; ++i) {
            queues_.push_back(std::make_unique<WorkerQueue>());
        }
        workers_.reserve(num_threads);
        try {
            for (std::size_t i = 0; i < num_threads; ++i) {
                workers_.emplace_back(std::thread([this, i] { worker_loop(i); }));
            }
        } catch (...) {
            shutdown();
            throw;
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
            throw std::runtime_error("WorkStealingPool::submit rejected (stopped or full)");
        }
        return future;
    }

    // Fire-and-forget submission. When called from a worker thread of this pool the
    // task is placed on that worker's own deque (thread-local hint); otherwise tasks
    // are distributed round-robin. Returns false if stopped or max_queue_size reached.
    bool post(Task task) { return try_post(std::move(task)); }

    bool try_post(Task task) {
        if (!enter_producer()) {
            return false;
        }
        ProducerGuard producer_guard(*this);
        if (reserve_slots(1) == 0) {
            return false;
        }

        const std::size_t n = queues_.size();
        std::size_t target = 0;
        if (tls_pool_ == this && tls_index_ < n) {
            target = tls_index_;
        } else {
            target = next_.fetch_add(1, std::memory_order_relaxed) % n;
        }

        try {
            auto& q = *queues_[target];
            std::lock_guard<std::mutex> qlk(q.mtx);
            q.tasks.push_back(std::move(task));
            q.approx_size.store(q.tasks.size(), std::memory_order_relaxed);
            available_.fetch_add(1, std::memory_order_seq_cst);
        } catch (...) {
            queued_.fetch_sub(1, std::memory_order_release);
            throw;
        }

        notify_workers(1);
        return true;
    }

    // Non-blocking batch submission with optional max_queue_size admission control.
    // Returns the number of tasks accepted from the front of batch (0..batch.size()).
    std::size_t try_post_batch(std::vector<Task>& batch) {
        if (batch.empty() || !enter_producer()) {
            return 0;
        }
        ProducerGuard producer_guard(*this);

        const std::size_t accepted = reserve_slots(batch.size());
        if (accepted == 0) {
            return 0;
        }

        const std::size_t n = queues_.size();
        std::size_t committed = 0;
        std::size_t wake_count = std::min(accepted, n);

        try {
            if (accepted == 1 && tls_pool_ == this && tls_index_ < n) {
                auto& q = *queues_[tls_index_];
                std::lock_guard<std::mutex> qlk(q.mtx);
                q.tasks.push_back(std::move(batch[0]));
                q.approx_size.store(q.tasks.size(), std::memory_order_relaxed);
                available_.fetch_add(1, std::memory_order_seq_cst);
                committed = 1;
            } else {
                // Keep chunks >= kMinBatchChunk to avoid over-fragmenting small bursts
                // across many locks, while waking enough sleeping peers to steal.
                const std::size_t desired_shards =
                    (accepted + kMinBatchChunk - 1) / kMinBatchChunk;
                const std::size_t shards = std::min(desired_shards, n);
                const std::size_t start = next_.fetch_add(shards, std::memory_order_relaxed) % n;
                const std::size_t base = accepted / shards;
                const std::size_t rem = accepted % shards;

                std::size_t offset = 0;
                for (std::size_t s = 0; s < shards; ++s) {
                    const std::size_t count = base + (s < rem ? 1 : 0);
                    const auto order = (s + 1 == shards) ? std::memory_order_seq_cst
                                                         : std::memory_order_acq_rel;
                    auto& q = *queues_[(start + s) % n];
                    std::size_t shard_pushed = 0;
                    {
                        std::lock_guard<std::mutex> qlk(q.mtx);
                        try {
                            for (std::size_t i = 0; i < count; ++i) {
                                q.tasks.push_back(std::move(batch[offset + i]));
                                ++shard_pushed;
                            }
                        } catch (...) {
                            if (shard_pushed > 0) {
                                q.approx_size.store(q.tasks.size(), std::memory_order_relaxed);
                                available_.fetch_add(shard_pushed, std::memory_order_seq_cst);
                                committed += shard_pushed;
                            }
                            throw;
                        }
                        q.approx_size.store(q.tasks.size(), std::memory_order_relaxed);
                        available_.fetch_add(shard_pushed, order);
                    }
                    committed += shard_pushed;
                    offset += count;
                }
            }
        } catch (...) {
            if (committed < accepted) {
                queued_.fetch_sub(accepted - committed, std::memory_order_release);
            }
            if (committed > 0) {
                notify_workers(std::min(committed, n));
            }
            throw;
        }

        notify_workers(wake_count);
        return accepted;
    }

    // Idempotent graceful shutdown: stops new submissions, waits for in-flight
    // producers to finish enqueueing, drains all queued tasks, then joins workers.
    void shutdown() {
        gate_.fetch_or(kStopBit, std::memory_order_acq_rel);
        while ((gate_.load(std::memory_order_acquire) & ~kStopBit) != 0) {
            std::this_thread::yield();
        }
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
    std::size_t pending_tasks() const noexcept {
        return queued_.load(std::memory_order_relaxed);
    }
    std::size_t completed_tasks() const noexcept {
        return completed_.load(std::memory_order_acquire);
    }
    uint64_t steal_count() const noexcept {
        return steal_count_.load(std::memory_order_relaxed);
    }

private:
    struct ProducerGuard {
        WorkStealingPool& pool;
        explicit ProducerGuard(WorkStealingPool& p) noexcept : pool(p) {}
        ~ProducerGuard() noexcept { pool.exit_producer(); }
    };

    bool enter_producer() noexcept {
        uint64_t g = gate_.load(std::memory_order_acquire);
        while ((g & kStopBit) == 0) {
            if (gate_.compare_exchange_weak(
                    g, g + 1, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
        return false;
    }

    void exit_producer() noexcept {
        gate_.fetch_sub(1, std::memory_order_release);
    }

    std::size_t reserve_slots(std::size_t requested) noexcept {
        if (requested == 0) {
            return 0;
        }
        if (max_queue_size_ == 0) {
            queued_.fetch_add(requested, std::memory_order_relaxed);
            return requested;
        }
        std::size_t cur = queued_.load(std::memory_order_relaxed);
        while (cur < max_queue_size_) {
            const std::size_t room = max_queue_size_ - cur;
            const std::size_t take = requested < room ? requested : room;
            if (queued_.compare_exchange_weak(
                    cur, cur + take, std::memory_order_acq_rel, std::memory_order_relaxed)) {
                return take;
            }
        }
        return 0;
    }

    void notify_workers(std::size_t wake_count) {
        if (wake_count == 0) {
            return;
        }
        // Pairs with worker's seq_cst increment of sleepers_ before checking available_.
        const std::size_t sleeping = sleepers_.load(std::memory_order_seq_cst);
        if (sleeping > 0) {
            {
                std::lock_guard<std::mutex> lk(sleep_mtx_);
            }
            const std::size_t to_wake = std::min(wake_count, sleeping);
            if (to_wake >= queues_.size()) {
                cv_.notify_all();
            } else {
                for (std::size_t i = 0; i < to_wake; ++i) {
                    cv_.notify_one();
                }
            }
        }
    }

    std::size_t try_pop_local_batch(std::size_t idx, std::vector<Task>& out) {
        out.clear();
        auto& q = *queues_[idx];
        if (q.approx_size.load(std::memory_order_relaxed) == 0) {
            return 0;
        }
        std::lock_guard<std::mutex> lk(q.mtx);
        const std::size_t avail = q.tasks.size();
        if (avail == 0) {
            return 0;
        }
        // Pop up to half of local queue (capped at kMaxLocalBatch) LIFO so older
        // work remains at the front for idle peers to steal.
        const std::size_t take = std::min(kMaxLocalBatch, std::max<std::size_t>(1, avail / 2));
        for (std::size_t i = 0; i < take; ++i) {
            out.push_back(std::move(q.tasks.back()));
            q.tasks.pop_back();
        }
        q.approx_size.store(q.tasks.size(), std::memory_order_relaxed);
        available_.fetch_sub(take, std::memory_order_acq_rel);
        queued_.fetch_sub(take, std::memory_order_release);
        return take;
    }

    bool try_steal_task(std::size_t idx, Task& out) {
        const std::size_t n = queues_.size();
        for (std::size_t offset = 1; offset < n; ++offset) {
            const std::size_t peer = (idx + offset) % n;
            auto& q = *queues_[peer];
            if (q.approx_size.load(std::memory_order_relaxed) == 0) {
                continue;
            }
            std::unique_lock<std::mutex> lk(q.mtx, std::try_to_lock);
            if (!lk.owns_lock() || q.tasks.empty()) {
                continue;
            }
            out = std::move(q.tasks.front());
            q.tasks.pop_front();
            q.approx_size.store(q.tasks.size(), std::memory_order_relaxed);
            available_.fetch_sub(1, std::memory_order_acq_rel);
            queued_.fetch_sub(1, std::memory_order_release);
            steal_count_.fetch_add(1, std::memory_order_relaxed);
            return true;
        }
        return false;
    }

    void worker_loop(std::size_t idx) {
        tls_pool_ = this;
        tls_index_ = idx;
        struct TlsResetGuard {
            ~TlsResetGuard() noexcept {
                tls_pool_ = nullptr;
                tls_index_ = 0;
            }
        } tls_guard;

        std::vector<Task> local_batch;
        local_batch.reserve(kMaxLocalBatch);

        for (;;) {
            const std::size_t local_n = try_pop_local_batch(idx, local_batch);
            if (local_n > 0) {
                std::size_t executed = 0;
                for (auto& task : local_batch) {
                    if (task) {
                        try {
                            task();
                        } catch (...) {
                            // Isolate fire-and-forget task exceptions from killing workers.
                        }
                        ++executed;
                    }
                }
                if (executed > 0) {
                    completed_.fetch_add(executed, std::memory_order_release);
                }
                continue;
            }

            Task stolen;
            if (try_steal_task(idx, stolen)) {
                if (stolen) {
                    try {
                        stolen();
                    } catch (...) {
                        // Isolate fire-and-forget task exceptions from killing workers.
                    }
                    completed_.fetch_add(1, std::memory_order_release);
                }
                continue;
            }

            bool yielded = false;
            {
                std::unique_lock<std::mutex> lk(sleep_mtx_);
                sleepers_.fetch_add(1, std::memory_order_seq_cst);
                const bool has_work = available_.load(std::memory_order_seq_cst) > 0;
                const bool done = !has_work && stopping_.load(std::memory_order_acquire);
                if (done) {
                    sleepers_.fetch_sub(1, std::memory_order_relaxed);
                    break;
                }
                if (!has_work) {
                    cv_.wait(lk, [this] {
                        return available_.load(std::memory_order_acquire) > 0 ||
                               stopping_.load(std::memory_order_acquire);
                    });
                } else {
                    yielded = true;
                }
                sleepers_.fetch_sub(1, std::memory_order_relaxed);
            }
            if (yielded) {
                std::this_thread::yield();
            }
        }
    }

    const std::size_t max_queue_size_;
    std::vector<std::unique_ptr<WorkerQueue>> queues_;
    std::mutex join_mtx_;
    std::mutex sleep_mtx_;
    std::condition_variable cv_;

    std::atomic<uint64_t> gate_{0};
    std::atomic<std::size_t> queued_{0};
    std::atomic<std::size_t> available_{0};
    std::atomic<std::size_t> sleepers_{0};
    std::atomic<bool> stopping_{false};
    std::atomic<std::size_t> next_{0};
    std::atomic<std::size_t> completed_{0};
    std::atomic<uint64_t> steal_count_{0};
    // Declared last so queues/mutexes/atomics outlive worker threads on ctor unwind.
    std::vector<ScopedThread> workers_;

    inline static thread_local WorkStealingPool* tls_pool_ = nullptr;
    inline static thread_local std::size_t tls_index_ = 0;
};

}  // namespace nanorpc::concurrent

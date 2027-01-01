#include <atomic>
#include <cassert>
#include <chrono>
#include <future>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "nanorpc/concurrent/work_stealing_pool.hpp"

using namespace std::chrono_literals;
using nanorpc::concurrent::WorkStealingPool;

namespace {

void test_high_concurrency_submit_and_post() {
    WorkStealingPool pool(4);
    assert(pool.worker_count() == 4);

    constexpr std::size_t kProducers = 6;
    constexpr std::size_t kTasksPerProducer = 4000;
    constexpr std::size_t kTotalPerPath = kProducers * kTasksPerProducer;

    std::atomic<long long> submit_sum{0};
    std::atomic<long long> post_sum{0};
    std::atomic<std::size_t> post_count{0};
    std::atomic<bool> post_failed{false};

    std::vector<std::thread> producers;
    producers.reserve(kProducers);
    for (std::size_t p = 0; p < kProducers; ++p) {
        producers.emplace_back([&] {
            std::vector<std::future<long long>> futures;
            futures.reserve(kTasksPerProducer);
            for (std::size_t i = 0; i < kTasksPerProducer; ++i) {
                futures.push_back(pool.submit([i]() -> long long {
                    return static_cast<long long>(i);
                }));
                if (!pool.post([&post_sum, &post_count] {
                        post_sum.fetch_add(1, std::memory_order_relaxed);
                        post_count.fetch_add(1, std::memory_order_relaxed);
                    })) {
                    post_failed.store(true, std::memory_order_relaxed);
                }
            }
            long long local_sum = 0;
            for (auto& f : futures) {
                local_sum += f.get();
            }
            submit_sum.fetch_add(local_sum, std::memory_order_relaxed);
        });
    }

    const long long expected_submit_sum =
        static_cast<long long>(kProducers) *
        (static_cast<long long>(kTasksPerProducer - 1) *
         static_cast<long long>(kTasksPerProducer) / 2);

    for (auto& t : producers) {
        t.join();
    }

    assert(!post_failed.load());
    assert(submit_sum.load() == expected_submit_sum);
    assert(post_sum.load() == static_cast<long long>(kTotalPerPath));
    assert(post_count.load() == kTotalPerPath);

    pool.shutdown();
    assert(pool.completed_tasks() == kTotalPerPath * 2);

    std::cout << "[PASS] high-concurrency multi-producer submit + post exact sum/count\n";
}

void test_skewed_burst_work_stealing() {
    WorkStealingPool pool(4);
    assert(pool.worker_count() == 4);
    assert(pool.steal_count() == 0);

    constexpr std::size_t kBurst = 3000;
    std::atomic<std::size_t> executed{0};
    std::atomic<bool> post_failed{false};
    std::atomic<bool> burst_finished{false};

    // Occupy one worker; tasks it posts are routed to its own local deque.
    // Because it stays blocked waiting for those tasks, other workers must
    // steal every queued task from its deque.
    auto blocker = pool.submit([&] {
        for (std::size_t i = 0; i < kBurst; ++i) {
            if (!pool.post([&executed] {
                    executed.fetch_add(1, std::memory_order_relaxed);
                })) {
                post_failed.store(true, std::memory_order_relaxed);
            }
        }

        const auto deadline = std::chrono::steady_clock::now() + 5s;
        while (executed.load(std::memory_order_relaxed) < kBurst &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(1ms);
        }
        burst_finished.store(true, std::memory_order_release);
    });

    blocker.wait();

    assert(burst_finished.load(std::memory_order_acquire));
    assert(!post_failed.load());
    assert(executed.load() == kBurst);
    assert(pool.steal_count() > 0);

    pool.shutdown();
    assert(pool.completed_tasks() == kBurst + 1);

    std::cout << "[PASS] skewed burst work stealing (steals=" << pool.steal_count() << ")\n";
}

void test_move_only_and_exception_propagation() {
    WorkStealingPool pool(2);

    auto move_fut = pool.submit([](std::unique_ptr<int> p) { return *p * 3; },
                                std::make_unique<int>(14));
    assert(move_fut.get() == 42);

    auto err_fut = pool.submit([]() -> int { throw std::runtime_error("boom"); });
    bool caught = false;
    try {
        (void)err_fut.get();
    } catch (const std::runtime_error& e) {
        caught = (std::string(e.what()) == "boom");
    }
    assert(caught);

    // Pool must remain healthy after a task threw through packaged_task.
    auto after_fut = pool.submit([] { return 7; });
    assert(after_fut.get() == 7);

    pool.shutdown();
    assert(pool.completed_tasks() == 3);

    std::cout << "[PASS] move-only argument and exception propagation via future\n";
}

void test_idempotent_graceful_shutdown_drains() {
    WorkStealingPool pool(2);

    std::atomic<int> blockers_started{0};
    std::atomic<bool> release{false};
    std::atomic<std::size_t> executed{0};

    // Occupy both workers so queued work cannot run before shutdown starts.
    for (int i = 0; i < 2; ++i) {
        assert(pool.post([&] {
            blockers_started.fetch_add(1, std::memory_order_release);
            while (!release.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
        }));
    }

    const auto start_deadline = std::chrono::steady_clock::now() + 2s;
    while (blockers_started.load(std::memory_order_acquire) < 2 &&
           std::chrono::steady_clock::now() < start_deadline) {
        std::this_thread::sleep_for(1ms);
    }
    assert(blockers_started.load(std::memory_order_acquire) == 2);

    constexpr std::size_t kPending = 200;
    for (std::size_t i = 0; i < kPending; ++i) {
        assert(pool.post([&executed] {
            executed.fetch_add(1, std::memory_order_relaxed);
        }));
    }

    std::atomic<bool> shutdown_done{false};
    std::thread shutdown_thread([&] {
        pool.shutdown();
        shutdown_done.store(true, std::memory_order_release);
    });

    std::this_thread::sleep_for(20ms);
    assert(!shutdown_done.load(std::memory_order_acquire));

    release.store(true, std::memory_order_release);
    shutdown_thread.join();

    assert(shutdown_done.load(std::memory_order_acquire));
    assert(executed.load() == kPending);
    assert(pool.completed_tasks() == kPending + 2);

    // Shutdown is idempotent.
    pool.shutdown();
    pool.shutdown();

    // No new submissions are accepted after shutdown.
    assert(!pool.post([] {}));
    bool submit_threw = false;
    try {
        auto fut = pool.submit([] { return 1; });
        (void)fut.get();
    } catch (const std::runtime_error&) {
        submit_threw = true;
    }
    assert(submit_threw);
    assert(pool.completed_tasks() == kPending + 2);

    std::cout << "[PASS] idempotent graceful shutdown drains pending and rejects new work\n";
}

void test_batch_submission_and_bounded_backpressure() {
    constexpr std::size_t kMaxQueue = 6;
    WorkStealingPool pool(2, kMaxQueue);

    std::atomic<int> blockers_started{0};
    std::atomic<bool> release{false};
    std::atomic<std::size_t> executed{0};

    for (int i = 0; i < 2; ++i) {
        assert(pool.try_post([&] {
            blockers_started.fetch_add(1, std::memory_order_release);
            while (!release.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
        }));
    }

    const auto start_deadline = std::chrono::steady_clock::now() + 2s;
    while (blockers_started.load(std::memory_order_acquire) < 2 &&
           std::chrono::steady_clock::now() < start_deadline) {
        std::this_thread::sleep_for(1ms);
    }
    assert(blockers_started.load(std::memory_order_acquire) == 2);
    assert(pool.pending_tasks() == 0);

    std::vector<WorkStealingPool::Task> batch;
    batch.reserve(10);
    for (int i = 0; i < 10; ++i) {
        batch.emplace_back([&executed] {
            executed.fetch_add(1, std::memory_order_relaxed);
        });
    }
    const std::size_t accepted = pool.try_post_batch(batch);
    assert(accepted == kMaxQueue);
    assert(pool.pending_tasks() == kMaxQueue);

    // Queue is at capacity: additional non-blocking submission must be rejected.
    assert(!pool.try_post([&executed] {
        executed.fetch_add(1, std::memory_order_relaxed);
    }));

    release.store(true, std::memory_order_release);
    const auto drain_deadline = std::chrono::steady_clock::now() + 2s;
    while (pool.completed_tasks() < kMaxQueue + 2 &&
           std::chrono::steady_clock::now() < drain_deadline) {
        std::this_thread::sleep_for(1ms);
    }
    assert(executed.load() == kMaxQueue);
    assert(pool.pending_tasks() == 0);

    // After draining, capacity must be fully reclaimed.
    std::vector<WorkStealingPool::Task> batch2;
    batch2.reserve(kMaxQueue);
    for (std::size_t i = 0; i < kMaxQueue; ++i) {
        batch2.emplace_back([&executed] {
            executed.fetch_add(1, std::memory_order_relaxed);
        });
    }
    assert(pool.try_post_batch(batch2) == kMaxQueue);

    pool.shutdown();
    assert(executed.load() == kMaxQueue * 2);
    assert(pool.completed_tasks() == kMaxQueue * 2 + 2);

    std::vector<WorkStealingPool::Task> rejected_batch;
    rejected_batch.emplace_back([] {});
    assert(pool.try_post_batch(rejected_batch) == 0);

    std::cout << "[PASS] try_post_batch and max_queue_size bounded backpressure\n";
}

void test_small_batch_wakes_multiple_workers_and_exception_isolation() {
    // Regression for PR #1: a 2-task batch submitted to an idle pool must wake
    // enough workers so a peer can steal task 1 even while task 0 blocks.
    {
        WorkStealingPool pool(2, 16);
        std::this_thread::sleep_for(20ms);  // Let workers park in cv_.wait.

        std::promise<void> peer_ran;
        auto peer_fut = peer_ran.get_future();
        std::atomic<bool> task0_saw_peer{false};

        std::vector<WorkStealingPool::Task> small_batch;
        small_batch.emplace_back([&peer_fut, &task0_saw_peer] {
            if (peer_fut.wait_for(2s) == std::future_status::ready) {
                task0_saw_peer.store(true, std::memory_order_release);
            }
        });
        small_batch.emplace_back([&peer_ran] { peer_ran.set_value(); });

        assert(pool.try_post_batch(small_batch) == 2);
        pool.shutdown();
        assert(task0_saw_peer.load(std::memory_order_acquire));
        assert(pool.completed_tasks() == 2);
    }

    // Bare post/try_post_batch exceptions must not terminate workers or drop sibling tasks.
    {
        WorkStealingPool pool(2, 16);
        std::atomic<int> ok_count{0};
        std::vector<WorkStealingPool::Task> batch;
        batch.emplace_back([] { throw std::runtime_error("ws-boom-1"); });
        batch.emplace_back([&ok_count] { ok_count.fetch_add(1, std::memory_order_relaxed); });
        batch.emplace_back([] { throw 7; });
        batch.emplace_back([&ok_count] { ok_count.fetch_add(1, std::memory_order_relaxed); });
        assert(pool.try_post_batch(batch) == 4);
        assert(pool.submit([] { return 99; }).get() == 99);
        pool.shutdown();
        assert(ok_count.load() == 2);
        assert(pool.completed_tasks() == 5);
    }

    std::cout << "[PASS] small-batch multi-worker wakeup and exception isolation\n";
}

}  // namespace

int main() {
    test_high_concurrency_submit_and_post();
    test_skewed_burst_work_stealing();
    test_move_only_and_exception_propagation();
    test_idempotent_graceful_shutdown_drains();
    test_batch_submission_and_bounded_backpressure();
    test_small_batch_wakes_multiple_workers_and_exception_isolation();
    std::cout << "All work_stealing_pool tests passed.\n";
    return 0;
}

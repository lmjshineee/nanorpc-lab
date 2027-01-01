#include <algorithm>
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

#include "nanorpc/concurrent/blocking_queue.hpp"
#include "nanorpc/concurrent/thread_pool.hpp"

using namespace std::chrono_literals;
using nanorpc::concurrent::BlockingQueue;
using nanorpc::concurrent::ScopedThread;
using nanorpc::concurrent::ThreadPool;

namespace {

void test_scoped_thread() {
    // RAII join on scope exit.
    std::atomic<int> counter{0};
    {
        ScopedThread worker(std::thread([&counter] { counter.fetch_add(1); }));
        assert(worker.get_id() != std::thread::id());
    }
    assert(counter.load() == 1);

    // Default constructed is safe to join/destroy.
    {
        ScopedThread empty;
        assert(empty.get_id() == std::thread::id());
        empty.join();
    }

    // Move assignment joins the previously owned thread before taking over.
    std::atomic<bool> first_finished{false};
    ScopedThread a(std::thread([&first_finished] {
        std::this_thread::sleep_for(40ms);
        first_finished.store(true);
    }));
    std::atomic<bool> old_target_finished{false};
    ScopedThread b(std::thread([&old_target_finished] {
        std::this_thread::sleep_for(20ms);
        old_target_finished.store(true);
    }));

    b = std::move(a);
    // The previously owned thread of b must have been joined synchronously.
    assert(old_target_finished.load());
    // Source is now empty, target owns the transferred thread.
    assert(a.get_id() == std::thread::id());
    assert(b.get_id() != std::thread::id());
    // Target owns a's thread; joining waits for its completion.
    b.join();
    assert(first_finished.load());

    std::cout << "[PASS] ScopedThread RAII join and move assignment\n";
}

void test_blocking_queue() {
    // Unbounded push/pop.
    {
        BlockingQueue<int> q;
        assert(q.capacity() == 0);
        assert(q.empty());
        assert(q.push(1));
        assert(q.push(2));
        assert(q.try_push(3));
        assert(q.size() == 3);

        int v = 0;
        assert(q.pop(v) && v == 1);
        assert(q.pop(v) && v == 2);
        auto opt = q.pop();
        assert(opt.has_value() && *opt == 3);
        assert(q.empty());

        // pop_for timeout on empty queue.
        auto start = std::chrono::steady_clock::now();
        assert(!q.pop_for(v, 20ms));
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start);
        assert(elapsed.count() >= 10);

        // push/pop_for succeeds when an item is present.
        assert(q.push(7));
        assert(q.pop_for(v, 20ms) && v == 7);
    }

    // Bounded backpressure with capacity 4.
    {
        BlockingQueue<int> q(4);
        assert(q.capacity() == 4);
        for (int i = 0; i < 4; ++i) {
            assert(q.push(i));
        }
        assert(q.size() == 4);
        assert(!q.try_push(99));

        std::atomic<bool> producer_done{false};
        std::atomic<bool> producer_result{true};
        ScopedThread producer(std::thread([&] {
            bool ok = q.push(4);
            producer_result.store(ok);
            producer_done.store(true);
        }));

        std::this_thread::sleep_for(30ms);
        assert(!producer_done.load());
        assert(q.size() == 4);

        // Consuming one item unblocks the producer.
        int v = 0;
        assert(q.pop(v) && v == 0);
        std::this_thread::sleep_for(30ms);
        assert(producer_done.load());
        assert(producer_result.load());
        assert(q.size() == 4);

        // Drain remaining items and verify order.
        for (int expected = 1; expected <= 4; ++expected) {
            assert(q.pop(v) && v == expected);
        }
        assert(q.empty());
    }

    // close() drains remaining items and wakes blocked threads.
    {
        BlockingQueue<int> q(2);
        assert(q.push(10));
        assert(q.push(20));
        q.close();
        assert(q.is_closed());
        assert(!q.push(30));
        assert(!q.try_push(30));

        int v = 0;
        assert(q.pop(v) && v == 10);
        assert(q.pop(v) && v == 20);
        assert(!q.pop(v));
        assert(!q.pop_for(v, 20ms));

        // Blocked consumer woken with false after close.
        BlockingQueue<int> q2;
        std::atomic<bool> consumer_result{true};
        std::atomic<bool> consumer_done{false};
        ScopedThread consumer(std::thread([&] {
            int out = 0;
            consumer_result.store(q2.pop(out));
            consumer_done.store(true);
        }));
        std::this_thread::sleep_for(30ms);
        assert(!consumer_done.load());
        q2.close();
        std::this_thread::sleep_for(30ms);
        assert(consumer_done.load());
        assert(!consumer_result.load());

        // Blocked producer on a full bounded queue woken with false after close.
        BlockingQueue<int> q3(1);
        assert(q3.push(1));
        std::atomic<bool> blocked_push_result{true};
        std::atomic<bool> blocked_push_done{false};
        ScopedThread blocked_producer(std::thread([&] {
            blocked_push_result.store(q3.push(2));
            blocked_push_done.store(true);
        }));
        std::this_thread::sleep_for(30ms);
        assert(!blocked_push_done.load());
        q3.close();
        std::this_thread::sleep_for(30ms);
        assert(blocked_push_done.load());
        assert(!blocked_push_result.load());

        // Remaining item still drainable after close.
        assert(q3.pop(v) && v == 1);
        assert(!q3.pop(v));
    }

    std::cout << "[PASS] BlockingQueue push/pop, try_push, pop_for, backpressure, close\n";
}

void test_thread_pool() {
    ThreadPool pool(4, 256);
    assert(pool.worker_count() == 4);

    constexpr int kProducers = 6;
    constexpr int kTasksPerProducer = 10000;
    constexpr int kStressTotal = kProducers * kTasksPerProducer;

    std::atomic<long long> submit_sum{0};
    std::atomic<long long> post_sum{0};
    std::atomic<long long> post_count{0};
    std::atomic<bool> producer_failed{false};
    std::vector<std::thread> producers;
    producers.reserve(kProducers);

    for (int p = 0; p < kProducers; ++p) {
        producers.emplace_back([&] {
            std::vector<std::future<long long>> futures;
            futures.reserve(kTasksPerProducer);
            for (int i = 0; i < kTasksPerProducer; ++i) {
                futures.push_back(pool.submit([i]() -> long long { return i; }));
                if (!pool.post([&post_sum, &post_count] {
                        post_sum.fetch_add(1, std::memory_order_relaxed);
                        post_count.fetch_add(1, std::memory_order_relaxed);
                    })) {
                    producer_failed.store(true);
                }
            }
            long long local_sum = 0;
            for (auto& f : futures) {
                local_sum += f.get();
            }
            submit_sum.fetch_add(local_sum, std::memory_order_relaxed);
        });
    }

    // Exact expected submit sum: 6 producers * (0 + 1 + ... + 9999).
    const long long expected_submit_sum =
        static_cast<long long>(kProducers) *
        (static_cast<long long>(kTasksPerProducer - 1) * kTasksPerProducer / 2);

    for (auto& t : producers) {
        t.join();
    }
    assert(!producer_failed.load());
    assert(submit_sum.load() == expected_submit_sum);
    assert(post_count.load() == kStressTotal);
    assert(post_sum.load() == kStressTotal);

    // Move-only argument support.
    auto move_fut = pool.submit([](std::unique_ptr<int> p) { return *p * 3; },
                                std::make_unique<int>(14));
    assert(move_fut.get() == 42);

    // Exception propagation through future.
    auto err_fut = pool.submit([]() -> int { throw std::runtime_error("boom"); });
    bool caught = false;
    try {
        (void)err_fut.get();
    } catch (const std::runtime_error& e) {
        caught = (std::string(e.what()) == "boom");
    }
    assert(caught);

    // Graceful shutdown drains pending tasks and rejects later submissions.
    pool.shutdown();
    assert(pool.pending_tasks() == 0);
    assert(pool.completed_tasks() ==
           static_cast<std::size_t>(kStressTotal * 2 + 2));

    bool submit_threw = false;
    try {
        auto fut = pool.submit([] { return 1; });
        (void)fut.get();
    } catch (const std::runtime_error&) {
        submit_threw = true;
    }
    assert(submit_threw);

    std::cout << "[PASS] ThreadPool stress, move-only, exceptions, graceful shutdown\n";
}

void test_batch_operations() {
    // Unbounded pop_batch: adaptive half-drain on bursts, single item returns 1.
    {
        BlockingQueue<int> q;
        for (int i = 0; i < 6; ++i) {
            assert(q.push(i));
        }
        std::vector<int> out;
        assert(q.pop_batch(out, 0) == 0);
        assert(out.empty());

        // 6 items available, max_batch 8 => min(8, 6/2) = 3.
        assert(q.pop_batch(out, 8) == 3);
        assert(out.size() == 3);
        assert(out[0] == 0 && out[1] == 1 && out[2] == 2);

        // 3 items available => max(1, 3/2) = 1.
        assert(q.pop_batch(out, 8) == 1);
        assert(out.size() == 1 && out[0] == 3);

        assert(q.pop_batch(out, 8) == 1 && out.size() == 1 && out[0] == 4);

        // Exactly one item left => take == 1.
        assert(q.size() == 1);
        assert(q.pop_batch(out, 8) == 1);
        assert(out.size() == 1 && out[0] == 5);
        assert(q.empty());

        // Closed and drained => returns 0 without blocking.
        q.close();
        assert(q.pop_batch(out, 8) == 0);
        assert(out.empty());
    }

    // Bounded pop_batch: popping >1 items notifies all waiting producers.
    {
        BlockingQueue<int> q(4);
        for (int i = 0; i < 4; ++i) {
            assert(q.push(i));
        }

        std::atomic<int> producers_done{0};
        ScopedThread p1(std::thread([&q, &producers_done] {
            if (q.push(4)) {
                producers_done.fetch_add(1, std::memory_order_relaxed);
            }
        }));
        ScopedThread p2(std::thread([&q, &producers_done] {
            if (q.push(5)) {
                producers_done.fetch_add(1, std::memory_order_relaxed);
            }
        }));

        std::this_thread::sleep_for(30ms);
        assert(producers_done.load(std::memory_order_relaxed) == 0);

        // 4 items available => take 2, freeing 2 slots for both blocked producers.
        std::vector<int> out;
        assert(q.pop_batch(out, 4) == 2);
        assert(out.size() == 2 && out[0] == 0 && out[1] == 1);

        const auto deadline = std::chrono::steady_clock::now() + 2s;
        while (producers_done.load(std::memory_order_relaxed) < 2 &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(5ms);
        }
        assert(producers_done.load(std::memory_order_relaxed) == 2);
        assert(q.size() == 4);

        std::vector<int> remaining = out;
        std::vector<int> chunk;
        while (!q.empty()) {
            assert(q.pop_batch(chunk, 8) > 0);
            remaining.insert(remaining.end(), chunk.begin(), chunk.end());
        }
        std::sort(remaining.begin(), remaining.end());
        assert(remaining.size() == 6);
        for (int i = 0; i < 6; ++i) {
            assert(remaining[static_cast<std::size_t>(i)] == i);
        }
    }

    // ThreadPool::try_post_batch executes all accepted tasks and updates completed_tasks().
    {
        ThreadPool pool(2, 64);
        std::atomic<int> executed{0};
        std::vector<ThreadPool::Task> batch;
        batch.reserve(10);
        for (int i = 0; i < 10; ++i) {
            batch.emplace_back([&executed] {
                executed.fetch_add(1, std::memory_order_relaxed);
            });
        }

        const std::size_t accepted = pool.try_post_batch(batch);
        assert(accepted == 10);

        const auto deadline = std::chrono::steady_clock::now() + 2s;
        while (pool.completed_tasks() < 10 && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(5ms);
        }
        assert(pool.completed_tasks() == 10);
        assert(executed.load(std::memory_order_relaxed) == 10);

        pool.shutdown();
        std::vector<ThreadPool::Task> rejected;
        rejected.emplace_back([] {});
        assert(pool.try_post_batch(rejected) == 0);
    }

    std::cout << "[PASS] BlockingQueue pop_batch and ThreadPool try_post_batch\n";
}

void test_bare_task_exception_isolation() {
    ThreadPool pool(2, 32);
    std::atomic<int> ok_count{0};

    std::vector<ThreadPool::Task> batch;
    batch.emplace_back([] { throw std::runtime_error("boom-0"); });
    batch.emplace_back([&ok_count] { ok_count.fetch_add(1, std::memory_order_relaxed); });
    batch.emplace_back([] { throw 42; });
    batch.emplace_back([&ok_count] { ok_count.fetch_add(1, std::memory_order_relaxed); });
    assert(pool.try_post_batch(batch) == 4);

    assert(pool.post([] { throw std::runtime_error("boom-single"); }));
    auto fut = pool.submit([] { return 123; });
    assert(fut.get() == 123);

    pool.shutdown();
    assert(ok_count.load() == 2);
    assert(pool.completed_tasks() == 6);
    std::cout << "[PASS] ThreadPool isolates bare task exceptions without losing sibling tasks\n";
}

}  // namespace

int main() {
    test_scoped_thread();
    test_blocking_queue();
    test_thread_pool();
    test_batch_operations();
    test_bare_task_exception_isolation();
    std::cout << "All thread_pool tests passed.\n";
    return 0;
}

#include <atomic>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iomanip>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

#include "nanorpc/concurrent/thread_pool.hpp"
#include "nanorpc/concurrent/work_stealing_pool.hpp"

using namespace std::chrono_literals;
using nanorpc::concurrent::ThreadPool;
using nanorpc::concurrent::WorkStealingPool;

namespace {

uint64_t get_steal_count(const ThreadPool&) { return 0; }
uint64_t get_steal_count(const WorkStealingPool& pool) { return pool.steal_count(); }

template <typename Pool>
void wait_completed(Pool& pool, std::size_t expected) {
    const auto deadline = std::chrono::steady_clock::now() + 30s;
    while (pool.completed_tasks() < expected) {
        if (std::chrono::steady_clock::now() > deadline) {
            throw std::runtime_error("benchmark timed out waiting for completion");
        }
        std::this_thread::sleep_for(50us);
    }
}

struct BenchRow {
    std::string pool;
    std::size_t threads;
    std::string workload;
    std::size_t tasks;
    double wall_ms;
    double throughput;
    uint64_t steals;
};

template <typename Pool>
BenchRow run_tiny(std::size_t threads, std::size_t tasks) {
    // Declare shared atomics before Pool so ~Pool() joins workers before atomics unwind.
    std::atomic<std::size_t> counter{0};
    Pool pool(threads);

    const auto start = std::chrono::steady_clock::now();
    for (std::size_t i = 0; i < tasks; ++i) {
        if (!pool.post([&counter] {
                counter.fetch_add(1, std::memory_order_relaxed);
            })) {
            throw std::runtime_error("post rejected in tiny workload");
        }
    }
    wait_completed(pool, tasks);
    const auto end = std::chrono::steady_clock::now();
    const uint64_t steals = get_steal_count(pool);

    const double wall_ms =
        std::chrono::duration<double, std::milli>(end - start).count();
    const double throughput = wall_ms > 0.0 ? static_cast<double>(tasks) / (wall_ms / 1000.0) : 0.0;
    pool.shutdown();
    return {"", threads, "tiny", tasks, wall_ms, throughput, steals};
}

template <typename Pool>
BenchRow run_compute(std::size_t threads, std::size_t tasks) {
    std::atomic<uint64_t> sink{0};
    Pool pool(threads);

    const auto start = std::chrono::steady_clock::now();
    for (std::size_t i = 0; i < tasks; ++i) {
        if (!pool.post([&sink, i] {
                uint64_t x = static_cast<uint64_t>(i) + 0x9e3779b97f4a7c15ULL;
                for (int iter = 0; iter < 1024; ++iter) {
                    x ^= x >> 30;
                    x *= 0xbf58476d1ce4e5b9ULL;
                    x ^= x >> 27;
                    x *= 0x94d049bb133111ebULL;
                    x ^= x >> 31;
                }
                sink.fetch_add(x, std::memory_order_relaxed);
            })) {
            throw std::runtime_error("post rejected in compute workload");
        }
    }
    wait_completed(pool, tasks);
    const auto end = std::chrono::steady_clock::now();
    const uint64_t steals = get_steal_count(pool);

    const double wall_ms =
        std::chrono::duration<double, std::milli>(end - start).count();
    const double throughput = wall_ms > 0.0 ? static_cast<double>(tasks) / (wall_ms / 1000.0) : 0.0;
    pool.shutdown();
    return {"", threads, "compute", tasks, wall_ms, throughput, steals};
}

template <typename Pool>
BenchRow run_skewed(std::size_t threads, std::size_t base_tasks) {
    constexpr std::size_t kNestedEvery = 8;
    const std::size_t nested_count = (base_tasks + kNestedEvery - 1) / kNestedEvery;
    const std::size_t total_tasks = base_tasks + nested_count;
    std::atomic<uint64_t> sink{0};
    std::atomic<bool> nested_post_failed{false};
    Pool pool(threads);

    const auto start = std::chrono::steady_clock::now();
    for (std::size_t i = 0; i < base_tasks; ++i) {
        if (!pool.post([&pool, &sink, &nested_post_failed, i] {
                uint64_t x = static_cast<uint64_t>(i) * 2654435761ULL;
                for (int iter = 0; iter < 64; ++iter) {
                    x ^= x >> 16;
                    x *= 0x45d9f3bULL;
                    x ^= x >> 16;
                }
                sink.fetch_add(x, std::memory_order_relaxed);

                if (i % kNestedEvery == 0) {
                    if (!pool.post([&sink] {
                            sink.fetch_add(1, std::memory_order_relaxed);
                        })) {
                        nested_post_failed.store(true, std::memory_order_relaxed);
                    }
                }
            })) {
            throw std::runtime_error("post rejected in skewed workload");
        }
    }
    wait_completed(pool, total_tasks);
    if (nested_post_failed.load(std::memory_order_relaxed)) {
        throw std::runtime_error("nested post rejected in skewed workload");
    }
    const auto end = std::chrono::steady_clock::now();
    const uint64_t steals = get_steal_count(pool);

    const double wall_ms =
        std::chrono::duration<double, std::milli>(end - start).count();
    const double throughput =
        wall_ms > 0.0 ? static_cast<double>(total_tasks) / (wall_ms / 1000.0) : 0.0;
    pool.shutdown();
    return {"", threads, "skewed_burst", total_tasks, wall_ms, throughput, steals};
}

void print_header() {
    std::cout << std::left << std::setw(18) << "pool" << std::right << std::setw(8)
              << "threads" << "  " << std::left << std::setw(14) << "workload"
              << std::right << std::setw(8) << "tasks" << std::setw(12) << "wall_ms"
              << std::setw(20) << "tasks/sec" << std::setw(10) << "steals" << '\n';
    std::cout << std::string(90, '-') << '\n';
}

void print_row(const BenchRow& row) {
    std::cout << std::left << std::setw(18) << row.pool << std::right << std::setw(8)
              << row.threads << "  " << std::left << std::setw(14) << row.workload
              << std::right << std::setw(8) << row.tasks << std::setw(12)
              << std::fixed << std::setprecision(3) << row.wall_ms << std::setw(20)
              << std::fixed << std::setprecision(0) << row.throughput
              << std::setw(10) << row.steals << '\n';
}

template <typename Pool>
BenchRow run_workload(const std::string& workload, std::size_t threads) {
    BenchRow row;
    if (workload == "tiny") {
        row = run_tiny<Pool>(threads, 100000);
    } else if (workload == "compute") {
        row = run_compute<Pool>(threads, 40000);
    } else {
        row = run_skewed<Pool>(threads, 30000);
    }
    row.pool = (std::is_same_v<Pool, ThreadPool>) ? "ThreadPool" : "WorkStealingPool";
    return row;
}

}  // namespace

int main() {
    const std::vector<std::size_t> thread_counts{2, 4, 8};
    const std::vector<std::string> workloads{"tiny", "compute", "skewed_burst"};

    print_header();
    for (const std::size_t threads : thread_counts) {
        for (const auto& workload : workloads) {
            print_row(run_workload<ThreadPool>(workload, threads));
            print_row(run_workload<WorkStealingPool>(workload, threads));
        }
    }
    return 0;
}

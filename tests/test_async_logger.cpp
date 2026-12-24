#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "nanorpc/log/async_logger.hpp"

using nanorpc::log::AsyncLogger;
using nanorpc::log::LogLevel;

namespace {

constexpr const char* kCorrectnessLog = "/tmp/nanorpc_test_async.log";
constexpr const char* kSyncBenchLog = "/tmp/nanorpc_sync_bench.log";
constexpr const char* kAsyncBenchLog = "/tmp/nanorpc_async_bench.log";

std::size_t count_lines(const char* path) {
    std::ifstream in(path);
    assert(in.is_open());
    std::size_t lines = 0;
    std::string line;
    while (std::getline(in, line)) {
        ++lines;
    }
    return lines;
}

void test_concurrency_correctness() {
    std::remove(kCorrectnessLog);

    AsyncLogger logger(kCorrectnessLog, std::chrono::milliseconds(200));
    logger.start();
    assert(logger.written_bytes() == 0);

    constexpr int kThreads = 4;
    constexpr int kLinesPerThread = 20000;
    std::vector<std::thread> workers;
    workers.reserve(kThreads);
    for (int tid = 0; tid < kThreads; ++tid) {
        workers.emplace_back([&logger, tid] {
            for (int i = 0; i < kLinesPerThread; ++i) {
                logger.logf(LogLevel::kInfo, __FILE__, __LINE__,
                            "worker=%d seq=%d", tid, i);
            }
        });
    }
    for (auto& t : workers) {
        t.join();
    }

    logger.flush_sync();
    logger.stop();

    const std::size_t expected = static_cast<std::size_t>(kThreads * kLinesPerThread);
    const std::size_t actual = count_lines(kCorrectnessLog);
    assert(actual == expected);
    assert(logger.written_bytes() > 0);
    assert(logger.dropped_buffers() == 0);

    std::cout << "[PASS] AsyncLogger concurrency: " << actual << " lines, "
              << logger.written_bytes() << " bytes written\n";
}

void test_sync_vs_async_throughput() {
    constexpr int kSyncLines = 5000;
    constexpr int kAsyncLines = 100000;
    constexpr int kAsyncThreads = 4;

    // Synchronous baseline: fopen + fwrite + fflush per line.
    std::remove(kSyncBenchLog);
    auto sync_start = std::chrono::steady_clock::now();
    {
        std::FILE* fp = std::fopen(kSyncBenchLog, "wb");
        assert(fp != nullptr);
        char line[256];
        for (int i = 0; i < kSyncLines; ++i) {
            int n = std::snprintf(line, sizeof(line),
                                  "2024-01-01 00:00:00.000000 [INFO ] [tid:00000] "
                                  "bench.cpp:1 - worker=%d seq=%d\n",
                                  i % kAsyncThreads, i);
            assert(n > 0 && static_cast<std::size_t>(n) < sizeof(line));
            const std::size_t written =
                std::fwrite(line, 1, static_cast<std::size_t>(n), fp);
            assert(written == static_cast<std::size_t>(n));
            assert(std::fflush(fp) == 0);
        }
        assert(std::fclose(fp) == 0);
    }
    auto sync_end = std::chrono::steady_clock::now();
    const double sync_secs =
        std::chrono::duration<double>(sync_end - sync_start).count();

    // Asynchronous logger across 4 threads, including stop().
    std::remove(kAsyncBenchLog);
    AsyncLogger logger(kAsyncBenchLog, std::chrono::milliseconds(200));
    auto async_start = std::chrono::steady_clock::now();
    logger.start();
    std::vector<std::thread> workers;
    workers.reserve(kAsyncThreads);
    const int per_thread = kAsyncLines / kAsyncThreads;
    for (int tid = 0; tid < kAsyncThreads; ++tid) {
        workers.emplace_back([&logger, tid] {
            for (int i = 0; i < per_thread; ++i) {
                logger.logf(LogLevel::kInfo, __FILE__, __LINE__,
                            "worker=%d seq=%d", tid, i);
            }
        });
    }
    for (auto& t : workers) {
        t.join();
    }
    logger.stop();
    auto async_end = std::chrono::steady_clock::now();
    const double async_secs =
        std::chrono::duration<double>(async_end - async_start).count();

    assert(sync_secs > 0.0);
    assert(async_secs > 0.0);
    assert(logger.written_bytes() > 0);
    assert(count_lines(kSyncBenchLog) == static_cast<std::size_t>(kSyncLines));
    assert(count_lines(kAsyncBenchLog) == static_cast<std::size_t>(kAsyncLines));

    const double sync_rate = static_cast<double>(kSyncLines) / sync_secs;
    const double async_rate = static_cast<double>(kAsyncLines) / async_secs;
    const double speedup = async_rate / sync_rate;

    std::cout << std::fixed << std::setprecision(1);
    std::cout << "[BENCH] sync : " << kSyncLines << " lines in "
              << (sync_secs * 1000.0) << " ms -> " << sync_rate << " lines/sec\n";
    std::cout << "[BENCH] async: " << kAsyncLines << " lines in "
              << (async_secs * 1000.0) << " ms -> " << async_rate << " lines/sec\n";
    std::cout << "[BENCH] async/sync throughput ratio: " << speedup << "x\n";
    std::cout.unsetf(std::ios::floatfield);
    std::cout << std::setprecision(6);
}

}  // namespace

int main() {
    test_concurrency_correctness();
    test_sync_vs_async_throughput();

    std::remove(kCorrectnessLog);
    std::remove(kSyncBenchLog);
    std::remove(kAsyncBenchLog);

    std::cout << "All async_logger tests passed.\n";
    return 0;
}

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

void test_scoped_trace_id_logging() {
    constexpr const char* kTraceLog = "/tmp/nanorpc_test_trace_log.log";
    std::remove(kTraceLog);

    assert(nanorpc::log::current_trace_id().empty());

    AsyncLogger logger(kTraceLog, std::chrono::milliseconds(50));
    logger.start();
    logger.logf(LogLevel::kInfo, __FILE__, __LINE__, "plain-before");

    {
        const std::string outer = "trace-outer-111";
        nanorpc::log::ScopedTraceId g1(outer);
        assert(nanorpc::log::current_trace_id() == outer);
        logger.logf(LogLevel::kInfo, __FILE__, __LINE__, "outer-msg");

        {
            const std::string inner = "trace-inner-222";
            nanorpc::log::ScopedTraceId g2(inner);
            assert(nanorpc::log::current_trace_id() == inner);
            logger.logf(LogLevel::kInfo, __FILE__, __LINE__, "inner-msg");
        }

        assert(nanorpc::log::current_trace_id() == outer);
        logger.logf(LogLevel::kInfo, __FILE__, __LINE__, "outer-restored");
    }

    assert(nanorpc::log::current_trace_id().empty());
    logger.logf(LogLevel::kInfo, __FILE__, __LINE__, "plain-after");
    logger.stop();

    std::ifstream ifs(kTraceLog);
    assert(ifs.is_open());
    std::vector<std::string> lines;
    std::string line;
    while (std::getline(ifs, line)) {
        lines.push_back(line);
    }
    assert(lines.size() == 5);
    assert(lines[0].find("[trace:") == std::string::npos &&
           lines[0].find("plain-before") != std::string::npos);
    assert(lines[1].find("[trace:trace-outer-111]") != std::string::npos &&
           lines[1].find("outer-msg") != std::string::npos);
    assert(lines[2].find("[trace:trace-inner-222]") != std::string::npos &&
           lines[2].find("inner-msg") != std::string::npos);
    assert(lines[3].find("[trace:trace-outer-111]") != std::string::npos &&
           lines[3].find("outer-restored") != std::string::npos);
    assert(lines[4].find("[trace:") == std::string::npos &&
           lines[4].find("plain-after") != std::string::npos);

    std::remove(kTraceLog);
    std::cout << "[PASS] ScopedTraceId nested save/restore and AsyncLogger trace tagging\n";
}

void test_log_sanitization_level_and_concurrent_stop() {
    constexpr const char* kSanitizeLog = "/tmp/nanorpc_test_sanitize.log";
    std::remove(kSanitizeLog);

    {
        AsyncLogger logger(kSanitizeLog, std::chrono::milliseconds(50));
        logger.set_level(LogLevel::kWarn);
        logger.start();

        // Direct logf() must respect level_.
        logger.logf(LogLevel::kInfo, __FILE__, __LINE__, "should-be-filtered");

        // Untrusted trace_id and body with CR/LF/ESC/']' must be sanitized into a single line.
        const std::string dirty_trace = "abc]\r\n[ERROR] forged\x1b[31m";
        nanorpc::log::ScopedTraceId guard(dirty_trace);
        logger.logf(LogLevel::kWarn, __FILE__, __LINE__, "body-line1\r\nFAKE-LINE2\x1b[0m");

        logger.flush_sync();

        // Concurrent stop() callers must serialize cleanly without race or early return.
        std::thread stopper([&logger] { logger.stop(); });
        logger.stop();
        stopper.join();
    }

    std::ifstream ifs(kSanitizeLog);
    assert(ifs.is_open());
    std::vector<std::string> lines;
    std::string line;
    while (std::getline(ifs, line)) {
        lines.push_back(line);
    }
    assert(lines.size() == 1);
    assert(lines[0].find("should-be-filtered") == std::string::npos);
    assert(lines[0].find("body-line1") != std::string::npos);
    assert(lines[0].find('\r') == std::string::npos);
    assert(lines[0].find('\x1b') == std::string::npos);
    assert(lines[0].find("[trace:abc_") != std::string::npos);

    std::remove(kSanitizeLog);
    std::cout << "[PASS] AsyncLogger sanitization, direct logf level filter, and concurrent stop\n";
}

}  // namespace

int main() {
    test_concurrency_correctness();
    test_sync_vs_async_throughput();
    test_scoped_trace_id_logging();
    test_log_sanitization_level_and_concurrent_stop();

    std::remove(kCorrectnessLog);
    std::remove(kSyncBenchLog);
    std::remove(kAsyncBenchLog);

    std::cout << "All async_logger tests passed.\n";
    return 0;
}

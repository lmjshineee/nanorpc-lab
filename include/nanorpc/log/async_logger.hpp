#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace nanorpc::log {

enum class LogLevel : uint8_t {
    kDebug = 0,
    kInfo = 1,
    kWarn = 2,
    kError = 3,
    kOff = 4,
};

// Fixed-size preallocated memory block avoiding heap allocations on hot path.
template <std::size_t N>
class FixedBuffer {
public:
    FixedBuffer() noexcept : cur_(data_) {}
    FixedBuffer(const FixedBuffer&) = delete;
    FixedBuffer& operator=(const FixedBuffer&) = delete;

    std::size_t avail() const noexcept {
        return static_cast<std::size_t>((data_ + N) - cur_);
    }

    std::size_t length() const noexcept {
        return static_cast<std::size_t>(cur_ - data_);
    }

    const char* data() const noexcept { return data_; }

    bool append(const char* buf, std::size_t len) noexcept {
        if (avail() < len) {
            return false;
        }
        std::memcpy(cur_, buf, len);
        cur_ += len;
        return true;
    }

    void reset() noexcept { cur_ = data_; }

private:
    char data_[N];
    char* cur_;
};

// Muduo-style double-buffered asynchronous logger:
// Frontend threads only copy bytes into a 4MB RAM buffer under a short mutex;
// Backend thread swaps buffer vectors and flushes to disk in batches.
class AsyncLogger {
public:
    static constexpr std::size_t kBufferSize = 4 * 1024 * 1024;  // 4 MB per chunk
    static constexpr std::size_t kMaxPendingBuffers = 25;         // 100 MB overload cap
    using Buffer = FixedBuffer<kBufferSize>;
    using BufferPtr = std::unique_ptr<Buffer>;

    static AsyncLogger& instance();

    explicit AsyncLogger(std::string file_path = "",
                         std::chrono::milliseconds flush_interval = std::chrono::milliseconds(1000));
    ~AsyncLogger();

    AsyncLogger(const AsyncLogger&) = delete;
    AsyncLogger& operator=(const AsyncLogger&) = delete;

    void start(const std::string& file_path = "");
    void stop();
    void flush_sync();

    void append(const char* log_line, std::size_t len);
    void logf(LogLevel level, const char* file, int line, const char* fmt, ...)
#if defined(__GNUC__) || defined(__clang__)
        __attribute__((format(printf, 5, 6)))
#endif
        ;

    void set_level(LogLevel level) noexcept {
        level_.store(level, std::memory_order_relaxed);
    }
    LogLevel level() const noexcept {
        return level_.load(std::memory_order_relaxed);
    }

    void set_console_echo(bool enabled) noexcept {
        console_echo_.store(enabled, std::memory_order_relaxed);
    }

    uint64_t written_bytes() const noexcept {
        return written_bytes_.load(std::memory_order_relaxed);
    }
    uint64_t dropped_buffers() const noexcept {
        return dropped_buffers_.load(std::memory_order_relaxed);
    }

private:
    void backend_loop();

    std::string file_path_;
    std::chrono::milliseconds flush_interval_;
    std::FILE* fp_{nullptr};

    std::atomic<bool> running_{false};
    std::atomic<LogLevel> level_{LogLevel::kInfo};
    std::atomic<bool> console_echo_{false};

    std::mutex mtx_;
    std::condition_variable cv_;
    std::condition_variable flushed_cv_;

    BufferPtr current_buffer_;
    BufferPtr next_buffer_;
    std::vector<BufferPtr> buffers_;
    std::thread thread_;

    std::atomic<uint64_t> written_bytes_{0};
    std::atomic<uint64_t> dropped_buffers_{0};
    uint64_t flush_seq_{0};
    uint64_t completed_flush_seq_{0};
};

}  // namespace nanorpc::log

#define NANORPC_LOG_AT(lvl, ...)                                                           \
    do {                                                                                   \
        auto& _logger = ::nanorpc::log::AsyncLogger::instance();                           \
        if (_logger.level() <= (lvl)) {                                                    \
            _logger.logf((lvl), __FILE__, __LINE__, __VA_ARGS__);                          \
        }                                                                                  \
    } while (0)

#define LOG_DEBUG(...) NANORPC_LOG_AT(::nanorpc::log::LogLevel::kDebug, __VA_ARGS__)
#define LOG_INFO(...)  NANORPC_LOG_AT(::nanorpc::log::LogLevel::kInfo,  __VA_ARGS__)
#define LOG_WARN(...)  NANORPC_LOG_AT(::nanorpc::log::LogLevel::kWarn,  __VA_ARGS__)
#define LOG_ERROR(...) NANORPC_LOG_AT(::nanorpc::log::LogLevel::kError, __VA_ARGS__)

#include "nanorpc/log/async_logger.hpp"

#include <algorithm>
#include <cerrno>
#include <cstdarg>
#include <cstdlib>
#include <ctime>
#include <functional>
#include <new>
#include <sstream>
#include <utility>

namespace nanorpc::log {

namespace {

thread_local std::string_view g_tls_trace_id{};

const char* level_to_str(LogLevel level) noexcept {
    switch (level) {
        case LogLevel::kDebug:
            return "DEBUG";
        case LogLevel::kInfo:
            return "INFO ";
        case LogLevel::kWarn:
            return "WARN ";
        case LogLevel::kError:
            return "ERROR";
        default:
            return "OFF  ";
    }
}

const char* basename_of(const char* path) noexcept {
    if (!path) {
        return "?";
    }
    const char* slash = std::strrchr(path, '/');
    return slash ? (slash + 1) : path;
}

std::size_t sanitize_trace_id(std::string_view src, char* dst, std::size_t max_len) noexcept {
    const std::size_t n = std::min(src.size(), max_len);
    for (std::size_t i = 0; i < n; ++i) {
        const unsigned char ch = static_cast<unsigned char>(src[i]);
        if (ch < 0x20u || ch == 0x7fu || ch == ']') {
            dst[i] = '_';
        } else {
            dst[i] = static_cast<char>(ch);
        }
    }
    dst[n] = '\0';
    return n;
}

void sanitize_log_body_in_place(char* buf, std::size_t len) noexcept {
    for (std::size_t i = 0; i < len; ++i) {
        const unsigned char ch = static_cast<unsigned char>(buf[i]);
        if (ch < 0x20u || ch == 0x7fu) {
            buf[i] = ' ';
        }
    }
}

AsyncLogger::BufferPtr alloc_buffer_nothrow() noexcept {
    return AsyncLogger::BufferPtr(new (std::nothrow) AsyncLogger::Buffer());
}

uint32_t short_thread_id() noexcept {
    thread_local const uint32_t tid = static_cast<uint32_t>(
        std::hash<std::thread::id>{}(std::this_thread::get_id()) & 0xFFFFFu);
    return tid;
}

}  // namespace

std::string_view current_trace_id() noexcept {
    return g_tls_trace_id;
}

ScopedTraceId::ScopedTraceId(std::string_view trace_id) noexcept
    : prev_(g_tls_trace_id) {
    g_tls_trace_id = trace_id;
}

ScopedTraceId::~ScopedTraceId() noexcept {
    g_tls_trace_id = prev_;
}

AsyncLogger& AsyncLogger::instance() {
    // Immortal heap singleton avoids static destruction order fiasco while atexit
    // still flushes and joins cleanly on normal process shutdown.
    static AsyncLogger* const logger = [] {
        auto* inst = new AsyncLogger();
        std::atexit([] { AsyncLogger::instance().stop(); });
        return inst;
    }();
    return *logger;
}

AsyncLogger::AsyncLogger(std::string file_path, std::chrono::milliseconds flush_interval)
    : file_path_(std::move(file_path)),
      flush_interval_(std::max(flush_interval, std::chrono::milliseconds(1))),
      current_buffer_(std::make_unique<Buffer>()),
      next_buffer_(std::make_unique<Buffer>()) {
    buffers_.reserve(16);
}

AsyncLogger::~AsyncLogger() {
    stop();
}

void AsyncLogger::start(const std::string& file_path) {
    std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mtx_);
    std::lock_guard<std::mutex> lock(mtx_);
    if (running_.load(std::memory_order_relaxed)) {
        return;
    }
    if (!file_path.empty()) {
        file_path_ = file_path;
    }
    if (!file_path_.empty()) {
        fp_ = std::fopen(file_path_.c_str(), "ab");
        if (!fp_) {
            const int err = errno;
            std::fprintf(stderr, "[AsyncLogger] Failed to open log file '%s': %s\n",
                         file_path_.c_str(), std::strerror(err));
        }
    }
    if (!current_buffer_) {
        current_buffer_ = std::make_unique<Buffer>();
    }
    if (!next_buffer_) {
        next_buffer_ = std::make_unique<Buffer>();
    }
    backend_exited_ = false;
    running_.store(true, std::memory_order_release);
    try {
        thread_ = std::thread([this] { backend_loop(); });
    } catch (...) {
        running_.store(false, std::memory_order_release);
        backend_exited_ = true;
        if (fp_) {
            std::fclose(fp_);
            fp_ = nullptr;
        }
        throw;
    }
}

void AsyncLogger::stop() {
    std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mtx_);
    {
        std::lock_guard<std::mutex> lock(mtx_);
        if (!running_.load(std::memory_order_relaxed) && !thread_.joinable()) {
            if (fp_) {
                std::fflush(fp_);
                std::fclose(fp_);
                fp_ = nullptr;
            }
            return;
        }
        running_.store(false, std::memory_order_release);
    }
    cv_.notify_all();
    if (thread_.joinable()) {
        thread_.join();
    }
    std::lock_guard<std::mutex> lock(mtx_);
    backend_exited_ = true;
    completed_flush_seq_ = flush_seq_;
    flushed_cv_.notify_all();
    if (fp_) {
        std::fflush(fp_);
        std::fclose(fp_);
        fp_ = nullptr;
    }
}

void AsyncLogger::flush_sync() {
    std::unique_lock<std::mutex> lock(mtx_);
    if (!running_.load(std::memory_order_acquire) && backend_exited_) {
        return;
    }
    const uint64_t target_seq = ++flush_seq_;
    cv_.notify_one();
    flushed_cv_.wait(lock, [this, target_seq] {
        return completed_flush_seq_ >= target_seq || backend_exited_;
    });
}

void AsyncLogger::append(const char* log_line, std::size_t len) {
    if (!log_line || len == 0 || len > kBufferSize) {
        return;
    }
    const bool echo = console_echo_.load(std::memory_order_relaxed);
    if (echo) {
        std::fwrite(log_line, 1, len, stderr);
    }
    if (!running_.load(std::memory_order_acquire)) {
        if (!echo) {
            std::fwrite(log_line, 1, len, stderr);
        }
        return;
    }

    bool should_notify = false;
    bool fallback_stderr = false;
    {
        std::lock_guard<std::mutex> lock(mtx_);
        if (!running_.load(std::memory_order_relaxed)) {
            fallback_stderr = !echo;
        } else {
            if (!current_buffer_) {
                current_buffer_ = alloc_buffer_nothrow();
                if (!current_buffer_) {
                    dropped_buffers_.fetch_add(1, std::memory_order_relaxed);
                    return;
                }
            }
            if (current_buffer_->avail() >= len) {
                current_buffer_->append(log_line, len);
            } else if (buffers_.size() >= kMaxPendingBuffers) {
                // Enforce frontend backlog cap during disk stalls to prevent unbounded OOM.
                dropped_buffers_.fetch_add(1, std::memory_order_relaxed);
                current_buffer_->reset();
                current_buffer_->append(log_line, len);
                should_notify = true;
            } else {
                BufferPtr replacement;
                if (next_buffer_) {
                    replacement = std::move(next_buffer_);
                } else {
                    replacement = alloc_buffer_nothrow();
                }
                if (!replacement) {
                    dropped_buffers_.fetch_add(1, std::memory_order_relaxed);
                    current_buffer_->reset();
                    current_buffer_->append(log_line, len);
                } else {
                    buffers_.push_back(std::move(current_buffer_));
                    current_buffer_ = std::move(replacement);
                    current_buffer_->append(log_line, len);
                }
                should_notify = true;
            }
        }
    }
    if (fallback_stderr) {
        std::fwrite(log_line, 1, len, stderr);
        return;
    }
    if (should_notify) {
        cv_.notify_one();
    }
}

void AsyncLogger::logf(LogLevel level, const char* file, int line, const char* fmt, ...) {
    const LogLevel cur_level = level_.load(std::memory_order_relaxed);
    if (cur_level == LogLevel::kOff || level < cur_level || !fmt) {
        return;
    }

    using namespace std::chrono;
    const auto now = system_clock::now();
    const auto us = duration_cast<microseconds>(now.time_since_epoch()).count();
    const std::time_t secs = static_cast<std::time_t>(us / 1000000);
    const int rem_us = static_cast<int>(us % 1000000);

    std::tm tm_val{};
#if defined(_WIN32)
    localtime_s(&tm_val, &secs);
#else
    localtime_r(&secs, &tm_val);
#endif

    char stack_buf[1024];
    const std::string_view trace = g_tls_trace_id;
    int header_len = 0;
    if (trace.empty()) {
        header_len = std::snprintf(
            stack_buf, sizeof(stack_buf),
            "%04d-%02d-%02d %02d:%02d:%02d.%06d [%s] [tid:%05x] %s:%d - ",
            tm_val.tm_year + 1900, tm_val.tm_mon + 1, tm_val.tm_mday,
            tm_val.tm_hour, tm_val.tm_min, tm_val.tm_sec, rem_us,
            level_to_str(level), short_thread_id(), basename_of(file), line);
    } else {
        char trace_buf[129];
        const std::size_t trace_len = sanitize_trace_id(trace, trace_buf, 128);
        header_len = std::snprintf(
            stack_buf, sizeof(stack_buf),
            "%04d-%02d-%02d %02d:%02d:%02d.%06d [%s] [tid:%05x] [trace:%.*s] %s:%d - ",
            tm_val.tm_year + 1900, tm_val.tm_mon + 1, tm_val.tm_mday,
            tm_val.tm_hour, tm_val.tm_min, tm_val.tm_sec, rem_us,
            level_to_str(level), short_thread_id(),
            static_cast<int>(trace_len), trace_buf, basename_of(file), line);
    }
    if (header_len < 0) {
        return;
    }
    if (static_cast<std::size_t>(header_len) >= sizeof(stack_buf) - 2) {
        header_len = static_cast<int>(sizeof(stack_buf) - 2);
    }

    va_list args;
    va_start(args, fmt);
    int body_len = std::vsnprintf(
        stack_buf + header_len,
        sizeof(stack_buf) - static_cast<std::size_t>(header_len) - 1,
        fmt, args);
    va_end(args);

    if (body_len < 0) {
        return;
    }

    std::size_t total_len = static_cast<std::size_t>(header_len) + static_cast<std::size_t>(body_len);
    if (total_len >= sizeof(stack_buf) - 1) {
        total_len = sizeof(stack_buf) - 2;
    }
    sanitize_log_body_in_place(stack_buf + header_len,
                               total_len - static_cast<std::size_t>(header_len));
    stack_buf[total_len++] = '\n';
    append(stack_buf, total_len);
}

void AsyncLogger::backend_loop() {
    BufferPtr spare1 = alloc_buffer_nothrow();
    BufferPtr spare2 = alloc_buffer_nothrow();
    std::vector<BufferPtr> buffers_to_write;
    buffers_to_write.reserve(16);

    while (true) {
        uint64_t observed_seq = 0;
        {
            std::unique_lock<std::mutex> lock(mtx_);
            cv_.wait_for(lock, flush_interval_, [this] {
                return !buffers_.empty() || flush_seq_ != completed_flush_seq_ ||
                       !running_.load(std::memory_order_acquire);
            });
            observed_seq = flush_seq_;
            if (current_buffer_ && current_buffer_->length() > 0) {
                BufferPtr replacement = std::move(spare1);
                if (!replacement) {
                    replacement = alloc_buffer_nothrow();
                }
                if (replacement) {
                    buffers_.push_back(std::move(current_buffer_));
                    current_buffer_ = std::move(replacement);
                } else {
                    dropped_buffers_.fetch_add(1, std::memory_order_relaxed);
                    current_buffer_->reset();
                }
            }
            if (!next_buffer_) {
                next_buffer_ = std::move(spare2);
                if (!next_buffer_) {
                    next_buffer_ = alloc_buffer_nothrow();
                }
            }
            buffers_to_write.swap(buffers_);
        }

        if (!buffers_to_write.empty()) {
            // Overload protection: prevent OOM if disk throughput stalls under extreme flood
            if (buffers_to_write.size() > kMaxPendingBuffers) {
                const std::size_t dropped = buffers_to_write.size() - 2;
                dropped_buffers_.fetch_add(dropped, std::memory_order_relaxed);
                std::FILE* alert_out = fp_ ? fp_ : stderr;
                char alert[128];
                int n = std::snprintf(alert, sizeof(alert),
                                      "[AsyncLogger] Dropped %zu buffers due to disk backlog\n",
                                      dropped);
                if (n > 0) {
                    std::fwrite(alert, 1, static_cast<std::size_t>(n), alert_out);
                }
                buffers_to_write.erase(buffers_to_write.begin() + 2, buffers_to_write.end());
            }

            std::FILE* out = fp_ ? fp_ : stderr;
            const bool skip_dup_stderr = (fp_ == nullptr && console_echo_.load(std::memory_order_relaxed));
            if (!skip_dup_stderr) {
                uint64_t batch_bytes = 0;
                for (const auto& buf : buffers_to_write) {
                    if (buf && buf->length() > 0) {
                        const std::size_t written = std::fwrite(buf->data(), 1, buf->length(), out);
                        batch_bytes += written;
                    }
                }
                (void)std::fflush(out);
                written_bytes_.fetch_add(batch_bytes, std::memory_order_relaxed);
            }

            if (!spare1 && !buffers_to_write.empty()) {
                spare1 = std::move(buffers_to_write.back());
                buffers_to_write.pop_back();
                spare1->reset();
            }
            if (!spare2 && !buffers_to_write.empty()) {
                spare2 = std::move(buffers_to_write.back());
                buffers_to_write.pop_back();
                spare2->reset();
            }
            buffers_to_write.clear();
        }

        bool should_exit = false;
        {
            std::lock_guard<std::mutex> lock(mtx_);
            if (observed_seq > completed_flush_seq_) {
                completed_flush_seq_ = observed_seq;
                flushed_cv_.notify_all();
            }
            if (!running_.load(std::memory_order_relaxed) &&
                buffers_.empty() &&
                (!current_buffer_ || current_buffer_->length() == 0)) {
                backend_exited_ = true;
                completed_flush_seq_ = flush_seq_;
                flushed_cv_.notify_all();
                should_exit = true;
            }
        }
        if (should_exit) {
            break;
        }
    }
}

}  // namespace nanorpc::log

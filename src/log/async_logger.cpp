#include "nanorpc/log/async_logger.hpp"

#include <algorithm>
#include <cstdarg>
#include <ctime>
#include <functional>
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
    const char* slash = std::strrchr(path, '/');
    return slash ? (slash + 1) : path;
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
    static AsyncLogger logger;
    return logger;
}

AsyncLogger::AsyncLogger(std::string file_path, std::chrono::milliseconds flush_interval)
    : file_path_(std::move(file_path)),
      flush_interval_(flush_interval),
      current_buffer_(std::make_unique<Buffer>()),
      next_buffer_(std::make_unique<Buffer>()) {
    buffers_.reserve(16);
}

AsyncLogger::~AsyncLogger() {
    stop();
}

void AsyncLogger::start(const std::string& file_path) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (running_.load(std::memory_order_relaxed)) {
        return;
    }
    if (!file_path.empty()) {
        file_path_ = file_path;
    }
    if (!file_path_.empty()) {
        fp_ = std::fopen(file_path_.c_str(), "ab");
    }
    if (!current_buffer_) {
        current_buffer_ = std::make_unique<Buffer>();
    }
    if (!next_buffer_) {
        next_buffer_ = std::make_unique<Buffer>();
    }
    running_.store(true, std::memory_order_release);
    thread_ = std::thread([this] { backend_loop(); });
}

void AsyncLogger::stop() {
    if (!running_.exchange(false, std::memory_order_acq_rel)) {
        return;
    }
    cv_.notify_all();
    if (thread_.joinable()) {
        thread_.join();
    }
    std::lock_guard<std::mutex> lock(mtx_);
    if (fp_) {
        std::fflush(fp_);
        std::fclose(fp_);
        fp_ = nullptr;
    }
}

void AsyncLogger::flush_sync() {
    if (!running_.load(std::memory_order_acquire)) {
        return;
    }
    std::unique_lock<std::mutex> lock(mtx_);
    const uint64_t target_seq = ++flush_seq_;
    cv_.notify_one();
    flushed_cv_.wait(lock, [this, target_seq] {
        return completed_flush_seq_ >= target_seq || !running_.load(std::memory_order_relaxed);
    });
}

void AsyncLogger::append(const char* log_line, std::size_t len) {
    if (len == 0 || len > kBufferSize) {
        return;
    }
    if (console_echo_.load(std::memory_order_relaxed)) {
        std::fwrite(log_line, 1, len, stderr);
    }
    if (!running_.load(std::memory_order_acquire)) {
        if (!console_echo_.load(std::memory_order_relaxed)) {
            std::fwrite(log_line, 1, len, stderr);
        }
        return;
    }

    bool should_notify = false;
    {
        std::lock_guard<std::mutex> lock(mtx_);
        if (current_buffer_->avail() >= len) {
            current_buffer_->append(log_line, len);
        } else {
            buffers_.push_back(std::move(current_buffer_));
            if (next_buffer_) {
                current_buffer_ = std::move(next_buffer_);
            } else {
                current_buffer_ = std::make_unique<Buffer>();
            }
            current_buffer_->append(log_line, len);
            should_notify = true;
        }
    }
    if (should_notify) {
        cv_.notify_one();
    }
}

void AsyncLogger::logf(LogLevel level, const char* file, int line, const char* fmt, ...) {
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
        const int trace_len = static_cast<int>(std::min<std::size_t>(trace.size(), 128));
        header_len = std::snprintf(
            stack_buf, sizeof(stack_buf),
            "%04d-%02d-%02d %02d:%02d:%02d.%06d [%s] [tid:%05x] [trace:%.*s] %s:%d - ",
            tm_val.tm_year + 1900, tm_val.tm_mon + 1, tm_val.tm_mday,
            tm_val.tm_hour, tm_val.tm_min, tm_val.tm_sec, rem_us,
            level_to_str(level), short_thread_id(),
            trace_len, trace.data(), basename_of(file), line);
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
    stack_buf[total_len++] = '\n';
    append(stack_buf, total_len);
}

void AsyncLogger::backend_loop() {
    BufferPtr spare1 = std::make_unique<Buffer>();
    BufferPtr spare2 = std::make_unique<Buffer>();
    std::vector<BufferPtr> buffers_to_write;
    buffers_to_write.reserve(16);

    while (true) {
        uint64_t observed_seq = 0;
        {
            std::unique_lock<std::mutex> lock(mtx_);
            if (buffers_.empty() && flush_seq_ == completed_flush_seq_ &&
                running_.load(std::memory_order_relaxed)) {
                cv_.wait_for(lock, flush_interval_);
            }
            observed_seq = flush_seq_;
            if (current_buffer_ && current_buffer_->length() > 0) {
                buffers_.push_back(std::move(current_buffer_));
                current_buffer_ = std::move(spare1);
                if (!current_buffer_) {
                    current_buffer_ = std::make_unique<Buffer>();
                }
            }
            if (!next_buffer_) {
                next_buffer_ = std::move(spare2);
                if (!next_buffer_) {
                    next_buffer_ = std::make_unique<Buffer>();
                }
            }
            buffers_to_write.swap(buffers_);
        }

        if (!buffers_to_write.empty()) {
            // Overload protection: prevent OOM if disk throughput stalls under extreme flood
            if (buffers_to_write.size() > kMaxPendingBuffers) {
                const std::size_t dropped = buffers_to_write.size() - 2;
                dropped_buffers_.fetch_add(dropped, std::memory_order_relaxed);
                if (fp_) {
                    char alert[128];
                    int n = std::snprintf(alert, sizeof(alert),
                                          "[AsyncLogger] Dropped %zu buffers due to disk backlog\n",
                                          dropped);
                    if (n > 0) {
                        std::fwrite(alert, 1, static_cast<std::size_t>(n), fp_);
                    }
                }
                buffers_to_write.erase(buffers_to_write.begin() + 2, buffers_to_write.end());
            }

            std::FILE* out = fp_ ? fp_ : stderr;
            uint64_t batch_bytes = 0;
            for (const auto& buf : buffers_to_write) {
                if (buf && buf->length() > 0) {
                    std::fwrite(buf->data(), 1, buf->length(), out);
                    batch_bytes += buf->length();
                }
            }
            std::fflush(out);
            written_bytes_.fetch_add(batch_bytes, std::memory_order_relaxed);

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

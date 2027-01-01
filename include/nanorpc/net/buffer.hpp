#pragma once

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/types.h>
#include <vector>

namespace nanorpc::net {

// Non-blocking application-layer byte buffer modeled after muduo::net::Buffer.
// Layout: [0 .. reader_idx_) prependable | [reader_idx_ .. writer_idx_) readable | [writer_idx_ .. end) writable
class Buffer {
public:
    static constexpr std::size_t kCheapPrepend = 8;
    static constexpr std::size_t kInitialSize = 4096;

    explicit Buffer(std::size_t initial_size = kInitialSize)
        : buf_(checked_initial_capacity(initial_size)),
          reader_idx_(kCheapPrepend),
          writer_idx_(kCheapPrepend) {}

    std::size_t readable_bytes() const noexcept { return writer_idx_ - reader_idx_; }
    std::size_t writable_bytes() const noexcept { return buf_.size() - writer_idx_; }
    std::size_t prependable_bytes() const noexcept { return reader_idx_; }

    const char* peek() const noexcept { return begin() + reader_idx_; }
    char* begin_write() noexcept { return begin() + writer_idx_; }
    const char* begin_write() const noexcept { return begin() + writer_idx_; }

    std::string_view readable_view() const noexcept {
        return std::string_view(peek(), readable_bytes());
    }

    void retrieve(std::size_t len) noexcept {
        assert(len <= readable_bytes());
        if (len < readable_bytes()) {
            reader_idx_ += len;
        } else {
            retrieve_all();
        }
    }

    void retrieve_all() noexcept {
        reader_idx_ = kCheapPrepend;
        writer_idx_ = kCheapPrepend;
    }

    std::string retrieve_as_string(std::size_t len) {
        assert(len <= readable_bytes());
        std::string result(peek(), len);
        retrieve(len);
        return result;
    }

    std::string retrieve_all_as_string() {
        return retrieve_as_string(readable_bytes());
    }

    void ensure_writable(std::size_t len) {
        if (writable_bytes() < len) {
            make_space(len);
        }
        assert(writable_bytes() >= len);
    }

    void has_written(std::size_t len) noexcept {
        assert(len <= writable_bytes());
        writer_idx_ += len;
    }

    void append(const void* data, std::size_t len) {
        if (len == 0) {
            return;
        }
        ensure_writable(len);
        std::memcpy(begin_write(), data, len);
        has_written(len);
    }

    void append(std::string_view sv) { append(sv.data(), sv.size()); }

    void append_uint16(uint16_t val) {
        uint16_t be = host_to_be16(val);
        append(&be, sizeof(be));
    }

    void append_uint32(uint32_t val) {
        uint32_t be = host_to_be32(val);
        append(&be, sizeof(be));
    }

    void append_uint64(uint64_t val) {
        uint64_t be = host_to_be64(val);
        append(&be, sizeof(be));
    }

    uint16_t peek_uint16() const noexcept {
        assert(readable_bytes() >= sizeof(uint16_t));
        uint16_t be = 0;
        std::memcpy(&be, peek(), sizeof(be));
        return be16_to_host(be);
    }

    uint32_t peek_uint32() const noexcept {
        assert(readable_bytes() >= sizeof(uint32_t));
        uint32_t be = 0;
        std::memcpy(&be, peek(), sizeof(be));
        return be32_to_host(be);
    }

    uint64_t peek_uint64() const noexcept {
        assert(readable_bytes() >= sizeof(uint64_t));
        uint64_t be = 0;
        std::memcpy(&be, peek(), sizeof(be));
        return be64_to_host(be);
    }

    uint16_t read_uint16() noexcept {
        uint16_t v = peek_uint16();
        retrieve(sizeof(uint16_t));
        return v;
    }

    uint32_t read_uint32() noexcept {
        uint32_t v = peek_uint32();
        retrieve(sizeof(uint32_t));
        return v;
    }

    uint64_t read_uint64() noexcept {
        uint64_t v = peek_uint64();
        retrieve(sizeof(uint64_t));
        return v;
    }

    // Scatter-gather readv() using a 64KB stack extrabuf so idle connections keep 4KB RAM
    // while large bursts are drained in a single syscall.
    ssize_t read_fd(int fd, int* saved_errno);

#if defined(__BYTE_ORDER__) && __BYTE_ORDER__ == __ORDER_BIG_ENDIAN__
    static uint16_t host_to_be16(uint16_t v) noexcept { return v; }
    static uint32_t host_to_be32(uint32_t v) noexcept { return v; }
    static uint64_t host_to_be64(uint64_t v) noexcept { return v; }
    static uint16_t be16_to_host(uint16_t v) noexcept { return v; }
    static uint32_t be32_to_host(uint32_t v) noexcept { return v; }
    static uint64_t be64_to_host(uint64_t v) noexcept { return v; }
#else
    static uint16_t host_to_be16(uint16_t v) noexcept { return __builtin_bswap16(v); }
    static uint32_t host_to_be32(uint32_t v) noexcept { return __builtin_bswap32(v); }
    static uint64_t host_to_be64(uint64_t v) noexcept { return __builtin_bswap64(v); }
    static uint16_t be16_to_host(uint16_t v) noexcept { return __builtin_bswap16(v); }
    static uint32_t be32_to_host(uint32_t v) noexcept { return __builtin_bswap32(v); }
    static uint64_t be64_to_host(uint64_t v) noexcept { return __builtin_bswap64(v); }
#endif

private:
    static std::size_t checked_initial_capacity(std::size_t initial_size) {
        if (initial_size > std::numeric_limits<std::size_t>::max() - kCheapPrepend) {
            throw std::length_error("Buffer initial_size overflow");
        }
        return kCheapPrepend + initial_size;
    }

    char* begin() noexcept { return buf_.data(); }
    const char* begin() const noexcept { return buf_.data(); }

    void make_space(std::size_t len) {
        if (len > std::numeric_limits<std::size_t>::max() - kCheapPrepend ||
            len > std::numeric_limits<std::size_t>::max() - writer_idx_) {
            throw std::length_error("Buffer length overflow");
        }
        if (writable_bytes() + prependable_bytes() < len + kCheapPrepend) {
            buf_.resize(writer_idx_ + len);
        } else {
            const std::size_t readable = readable_bytes();
            std::memmove(begin() + kCheapPrepend, begin() + reader_idx_, readable);
            reader_idx_ = kCheapPrepend;
            writer_idx_ = reader_idx_ + readable;
        }
    }

    std::vector<char> buf_;
    std::size_t reader_idx_;
    std::size_t writer_idx_;
};

}  // namespace nanorpc::net

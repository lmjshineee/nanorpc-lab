#include "nanorpc/net/buffer.hpp"

#include <algorithm>
#include <cerrno>
#include <sys/uio.h>

namespace nanorpc::net {

namespace {
// Clamp per-syscall readv iov_len well below INT_MAX (required on macOS/Darwin).
constexpr std::size_t kMaxReadvWritable = 64 * 1024 * 1024;
}  // namespace

ssize_t Buffer::read_fd(int fd, int* saved_errno) {
    char extrabuf[65536];
    struct iovec vec[2];
    const std::size_t writable = std::min(writable_bytes(), kMaxReadvWritable);

    vec[0].iov_base = begin_write();
    vec[0].iov_len = writable;
    vec[1].iov_base = extrabuf;
    vec[1].iov_len = sizeof(extrabuf);

    const int iovcnt = (writable < sizeof(extrabuf)) ? 2 : 1;
    const ssize_t n = ::readv(fd, vec, iovcnt);
    if (n < 0) {
        if (saved_errno) {
            *saved_errno = errno;
        }
    } else if (static_cast<std::size_t>(n) <= writable) {
        writer_idx_ += static_cast<std::size_t>(n);
    } else {
        writer_idx_ += writable;
        append(extrabuf, static_cast<std::size_t>(n) - writable);
    }
    return n;
}

}  // namespace nanorpc::net

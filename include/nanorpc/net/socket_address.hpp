#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <vector>

namespace nanorpc::net {

// Value-type POSIX socket address supporting IPv4 (AF_INET), IPv6 (AF_INET6),
// DNS hostnames (via getaddrinfo), and Unix Domain Sockets ("unix:///path/to.sock").
class SocketAddress {
public:
    static constexpr std::string_view kUnixScheme = "unix://";

    SocketAddress() noexcept;

    static bool is_unix_endpoint(std::string_view host) noexcept;
    static std::string strip_unix_prefix(std::string_view host);

    // Constructs an AF_UNIX address from a filesystem path (without "unix://").
    // Throws std::invalid_argument if path is empty or exceeds sockaddr_un::sun_path.
    static SocketAddress from_unix_path(std::string_view path);

    // Constructs a SocketAddress from a raw POSIX sockaddr (e.g., accept/getsockname).
    static SocketAddress from_sockaddr(const struct sockaddr* addr, socklen_t len);

    // Resolves a host/endpoint string + port into one or more POSIX SocketAddresses:
    // - "unix:///path/to.sock" -> single AF_UNIX address (port ignored)
    // - "127.0.0.1", "0.0.0.0", "::1", "[::1]", "::" -> numeric IPv4/IPv6
    // - hostnames (e.g. "localhost") -> getaddrinfo(AF_UNSPEC, SOCK_STREAM)
    // Returns empty vector and populates *err (if non-null) on resolution error.
    static std::vector<SocketAddress> resolve(const std::string& host,
                                              uint16_t port,
                                              bool passive = false,
                                              std::string* err = nullptr);

    // Non-blocking fast path: resolves UDS, wildcards, and numeric IPv4/IPv6 literals
    // without invoking DNS. Returns true if resolution completed (either with results
    // or a permanent input error in *err); returns false if blocking DNS is required.
    static bool try_resolve_immediate(const std::string& host,
                                      uint16_t port,
                                      bool passive,
                                      std::vector<SocketAddress>* out,
                                      std::string* err = nullptr);

    int family() const noexcept { return storage_.ss_family; }
    bool is_ipv4() const noexcept { return storage_.ss_family == AF_INET; }
    bool is_ipv6() const noexcept { return storage_.ss_family == AF_INET6; }
    bool is_unix() const noexcept { return storage_.ss_family == AF_UNIX; }

    const struct sockaddr* sockaddr() const noexcept {
        return reinterpret_cast<const struct sockaddr*>(&storage_);
    }
    socklen_t socklen() const noexcept { return len_; }

    uint16_t port() const noexcept;
    const std::string& unix_path() const noexcept { return unix_path_; }

    // Formats as "ip:port", "[ipv6]:port", or "unix:///path".
    std::string to_string() const;

private:
    struct sockaddr_storage storage_{};
    socklen_t len_{0};
    std::string unix_path_;
};

}  // namespace nanorpc::net

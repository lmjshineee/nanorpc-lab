#include "nanorpc/net/socket_address.hpp"

#include <arpa/inet.h>
#include <cstddef>
#include <cstring>
#include <netdb.h>
#include <netinet/in.h>
#include <stdexcept>
#include <sys/un.h>

namespace nanorpc::net {

namespace {

std::string strip_brackets(std::string_view host) {
    if (host.size() >= 2 && host.front() == '[' && host.back() == ']') {
        return std::string(host.substr(1, host.size() - 2));
    }
    return std::string(host);
}

bool same_address(const SocketAddress& a, const SocketAddress& b) noexcept {
    return a.family() == b.family() &&
           a.socklen() == b.socklen() &&
           std::memcmp(a.sockaddr(), b.sockaddr(), static_cast<std::size_t>(a.socklen())) == 0;
}

}  // namespace

SocketAddress::SocketAddress() noexcept {
    std::memset(&storage_, 0, sizeof(storage_));
}

bool SocketAddress::is_unix_endpoint(std::string_view host) noexcept {
    return host.size() >= kUnixScheme.size() &&
           host.substr(0, kUnixScheme.size()) == kUnixScheme;
}

std::string SocketAddress::strip_unix_prefix(std::string_view host) {
    if (is_unix_endpoint(host)) {
        return std::string(host.substr(kUnixScheme.size()));
    }
    return std::string(host);
}

SocketAddress SocketAddress::from_unix_path(std::string_view path) {
    struct sockaddr_un un{};
    if (path.empty()) {
        throw std::invalid_argument("Unix domain socket path must not be empty");
    }
    if (path.size() >= sizeof(un.sun_path)) {
        throw std::invalid_argument(
            "Unix domain socket path too long (max " +
            std::to_string(sizeof(un.sun_path) - 1) + " bytes): " + std::string(path));
    }

    SocketAddress out;
    un.sun_family = AF_UNIX;
    std::memcpy(un.sun_path, path.data(), path.size());
    un.sun_path[path.size()] = '\0';

    const socklen_t len = static_cast<socklen_t>(
        offsetof(struct sockaddr_un, sun_path) + path.size() + 1);
    std::memcpy(&out.storage_, &un, static_cast<std::size_t>(len));
    out.len_ = len;
    out.unix_path_.assign(path.data(), path.size());
    return out;
}

SocketAddress SocketAddress::from_sockaddr(const struct sockaddr* addr, socklen_t len) {
    SocketAddress out;
    if (!addr || len == 0 || static_cast<std::size_t>(len) > sizeof(out.storage_)) {
        return out;
    }
    std::memcpy(&out.storage_, addr, static_cast<std::size_t>(len));
    out.len_ = len;
    if (addr->sa_family == AF_UNIX) {
        const auto* un = reinterpret_cast<const struct sockaddr_un*>(&out.storage_);
        const std::size_t header_len = offsetof(struct sockaddr_un, sun_path);
        if (static_cast<std::size_t>(len) > header_len) {
            const std::size_t max_chars = static_cast<std::size_t>(len) - header_len;
            const std::size_t path_len = ::strnlen(un->sun_path, max_chars);
            out.unix_path_.assign(un->sun_path, path_len);
        }
    }
    return out;
}

std::vector<SocketAddress> SocketAddress::resolve(const std::string& host,
                                                  uint16_t port,
                                                  bool passive,
                                                  std::string* err) {
    std::vector<SocketAddress> results;
    if (err) {
        err->clear();
    }

    if (is_unix_endpoint(host)) {
        try {
            results.push_back(from_unix_path(strip_unix_prefix(host)));
        } catch (const std::exception& e) {
            if (err) {
                *err = e.what();
            }
        }
        return results;
    }

    const std::string clean_host = strip_brackets(host);

    if (passive && (clean_host.empty() || clean_host == "0.0.0.0")) {
        struct sockaddr_in sin{};
        sin.sin_family = AF_INET;
        sin.sin_port = htons(port);
        sin.sin_addr.s_addr = htonl(INADDR_ANY);
        results.push_back(from_sockaddr(
            reinterpret_cast<const struct sockaddr*>(&sin), sizeof(sin)));
        return results;
    }

    if (passive && clean_host == "::") {
        struct sockaddr_in6 sin6{};
        sin6.sin6_family = AF_INET6;
        sin6.sin6_port = htons(port);
        sin6.sin6_addr = in6addr_any;
        results.push_back(from_sockaddr(
            reinterpret_cast<const struct sockaddr*>(&sin6), sizeof(sin6)));
        return results;
    }

    if (clean_host.empty()) {
        if (err) {
            *err = "Empty host address";
        }
        return results;
    }

    struct addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    if (passive) {
        hints.ai_flags = AI_PASSIVE;
    }

    const std::string port_str = std::to_string(port);
    struct addrinfo* res = nullptr;
    const int rc = ::getaddrinfo(clean_host.c_str(), port_str.c_str(), &hints, &res);
    if (rc != 0) {
        if (err) {
            *err = ::gai_strerror(rc);
        }
        return results;
    }

    for (struct addrinfo* p = res; p != nullptr; p = p->ai_next) {
        if (p->ai_family != AF_INET && p->ai_family != AF_INET6) {
            continue;
        }
        SocketAddress candidate = from_sockaddr(p->ai_addr, p->ai_addrlen);
        bool duplicate = false;
        for (const auto& existing : results) {
            if (same_address(existing, candidate)) {
                duplicate = true;
                break;
            }
        }
        if (!duplicate) {
            results.push_back(std::move(candidate));
        }
    }
    ::freeaddrinfo(res);

    if (results.empty() && err) {
        *err = "No usable IPv4/IPv6 address resolved for host: " + host;
    }
    return results;
}

uint16_t SocketAddress::port() const noexcept {
    if (storage_.ss_family == AF_INET) {
        const auto* sin = reinterpret_cast<const struct sockaddr_in*>(&storage_);
        return ntohs(sin->sin_port);
    }
    if (storage_.ss_family == AF_INET6) {
        const auto* sin6 = reinterpret_cast<const struct sockaddr_in6*>(&storage_);
        return ntohs(sin6->sin6_port);
    }
    return 0;
}

std::string SocketAddress::to_string() const {
    if (storage_.ss_family == AF_INET) {
        const auto* sin = reinterpret_cast<const struct sockaddr_in*>(&storage_);
        char buf[INET_ADDRSTRLEN] = {0};
        ::inet_ntop(AF_INET, &sin->sin_addr, buf, sizeof(buf));
        return std::string(buf) + ":" + std::to_string(ntohs(sin->sin_port));
    }
    if (storage_.ss_family == AF_INET6) {
        const auto* sin6 = reinterpret_cast<const struct sockaddr_in6*>(&storage_);
        char buf[INET6_ADDRSTRLEN] = {0};
        ::inet_ntop(AF_INET6, &sin6->sin6_addr, buf, sizeof(buf));
        return "[" + std::string(buf) + "]:" + std::to_string(ntohs(sin6->sin6_port));
    }
    if (storage_.ss_family == AF_UNIX) {
        return std::string(kUnixScheme) + unix_path_;
    }
    return "unknown";
}

}  // namespace nanorpc::net

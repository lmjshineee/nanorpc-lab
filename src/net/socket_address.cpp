#include "nanorpc/net/socket_address.hpp"

#include <algorithm>
#include <arpa/inet.h>
#include <cstddef>
#include <cstring>
#include <memory>
#include <net/if.h>
#include <netdb.h>
#include <netinet/in.h>
#include <stdexcept>
#include <sys/un.h>

namespace nanorpc::net {

namespace {

bool has_brackets(std::string_view host) noexcept {
    return host.size() >= 2 && host.front() == '[' && host.back() == ']';
}

std::string strip_brackets(std::string_view host) {
    if (has_brackets(host)) {
        return std::string(host.substr(1, host.size() - 2));
    }
    return std::string(host);
}

bool same_address(const SocketAddress& a, const SocketAddress& b) noexcept {
    return a.family() == b.family() &&
           a.socklen() == b.socklen() &&
           std::memcmp(a.sockaddr(), b.sockaddr(), static_cast<std::size_t>(a.socklen())) == 0;
}

void append_addrinfo_results(struct addrinfo* res, std::vector<SocketAddress>& results) {
    for (struct addrinfo* p = res; p != nullptr; p = p->ai_next) {
        if (p->ai_family != AF_INET && p->ai_family != AF_INET6) {
            continue;
        }
        SocketAddress candidate = SocketAddress::from_sockaddr(p->ai_addr, p->ai_addrlen);
        if (candidate.socklen() == 0) {
            continue;
        }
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
    if (path.find('\0') != std::string_view::npos) {
        throw std::invalid_argument("Unix domain socket path must not contain NUL bytes");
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
    constexpr std::size_t kMinFamilyLen =
        offsetof(struct sockaddr, sa_family) + sizeof(addr->sa_family);
    if (!addr || static_cast<std::size_t>(len) < kMinFamilyLen ||
        static_cast<std::size_t>(len) > sizeof(out.storage_)) {
        return out;
    }

    const sa_family_t family = addr->sa_family;
    if (family == AF_INET && static_cast<std::size_t>(len) < sizeof(struct sockaddr_in)) {
        return out;
    }
    if (family == AF_INET6 && static_cast<std::size_t>(len) < sizeof(struct sockaddr_in6)) {
        return out;
    }

    std::memcpy(&out.storage_, addr, static_cast<std::size_t>(len));
    out.len_ = len;
    if (family == AF_UNIX) {
        const auto* un = reinterpret_cast<const struct sockaddr_un*>(&out.storage_);
        const std::size_t header_len = offsetof(struct sockaddr_un, sun_path);
        if (static_cast<std::size_t>(len) > header_len) {
            const std::size_t max_chars =
                std::min<std::size_t>(static_cast<std::size_t>(len) - header_len,
                                      sizeof(un->sun_path));
            const std::size_t path_len = ::strnlen(un->sun_path, max_chars);
            out.unix_path_.assign(un->sun_path, path_len);
        }
    }
    return out;
}

bool SocketAddress::try_resolve_immediate(const std::string& host,
                                          uint16_t port,
                                          bool passive,
                                          std::vector<SocketAddress>* out,
                                          std::string* err) {
    if (out) {
        out->clear();
    }
    if (err) {
        err->clear();
    }

    if (host.find('\0') != std::string::npos) {
        if (err) {
            *err = "Host address must not contain NUL bytes";
        }
        return true;
    }

    if (is_unix_endpoint(host)) {
        try {
            if (out) {
                out->push_back(from_unix_path(strip_unix_prefix(host)));
            }
        } catch (const std::exception& e) {
            if (err) {
                *err = e.what();
            }
        }
        return true;
    }

    const bool bracketed = has_brackets(host);
    const std::string clean_host = strip_brackets(host);
    if (bracketed && clean_host.empty()) {
        if (err) {
            *err = "Empty bracketed host address";
        }
        return true;
    }

    if (passive && (clean_host.empty() || clean_host == "0.0.0.0")) {
        struct sockaddr_in sin{};
        sin.sin_family = AF_INET;
        sin.sin_port = htons(port);
        sin.sin_addr.s_addr = htonl(INADDR_ANY);
        if (out) {
            out->push_back(from_sockaddr(
                reinterpret_cast<const struct sockaddr*>(&sin), sizeof(sin)));
        }
        return true;
    }

    if (passive && clean_host == "::") {
        struct sockaddr_in6 sin6{};
        sin6.sin6_family = AF_INET6;
        sin6.sin6_port = htons(port);
        sin6.sin6_addr = in6addr_any;
        if (out) {
            out->push_back(from_sockaddr(
                reinterpret_cast<const struct sockaddr*>(&sin6), sizeof(sin6)));
        }
        return true;
    }

    if (clean_host.empty()) {
        if (err) {
            *err = "Empty host address";
        }
        return true;
    }

    // Fast non-blocking numeric IPv4/IPv6 parsing (supports scoped IPv6 like fe80::1%lo0).
    struct addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_NUMERICHOST | (passive ? AI_PASSIVE : 0);

    const std::string port_str = std::to_string(port);
    struct addrinfo* raw_res = nullptr;
    const int rc = ::getaddrinfo(clean_host.c_str(), port_str.c_str(), &hints, &raw_res);
    if (rc == 0) {
        std::unique_ptr<struct addrinfo, decltype(&::freeaddrinfo)> res(raw_res, &::freeaddrinfo);
        if (out) {
            append_addrinfo_results(res.get(), *out);
        }
        if (out && out->empty() && err) {
            *err = "No usable IPv4/IPv6 address resolved for host: " + host;
        }
        return true;
    }

    // Non-numeric hostname: caller must perform DNS resolution.
    return false;
}

std::vector<SocketAddress> SocketAddress::resolve(const std::string& host,
                                                  uint16_t port,
                                                  bool passive,
                                                  std::string* err) {
    std::vector<SocketAddress> results;
    if (try_resolve_immediate(host, port, passive, &results, err)) {
        return results;
    }

    const std::string clean_host = strip_brackets(host);
    struct addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    if (passive) {
        hints.ai_flags = AI_PASSIVE;
    }

    const std::string port_str = std::to_string(port);
    struct addrinfo* raw_res = nullptr;
    const int rc = ::getaddrinfo(clean_host.c_str(), port_str.c_str(), &hints, &raw_res);
    if (rc != 0) {
        if (err) {
            *err = ::gai_strerror(rc);
        }
        return results;
    }

    std::unique_ptr<struct addrinfo, decltype(&::freeaddrinfo)> res(raw_res, &::freeaddrinfo);
    append_addrinfo_results(res.get(), results);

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
        std::string host(buf);
        if (sin6->sin6_scope_id != 0) {
            char ifname[IF_NAMESIZE] = {0};
            if (::if_indextoname(sin6->sin6_scope_id, ifname) != nullptr) {
                host += '%';
                host += ifname;
            } else {
                host += '%';
                host += std::to_string(sin6->sin6_scope_id);
            }
        }
        return "[" + host + "]:" + std::to_string(ntohs(sin6->sin6_port));
    }
    if (storage_.ss_family == AF_UNIX) {
        return std::string(kUnixScheme) + unix_path_;
    }
    return "unknown";
}

}  // namespace nanorpc::net

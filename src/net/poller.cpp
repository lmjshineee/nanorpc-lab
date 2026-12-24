#include "nanorpc/net/poller.hpp"
#include "nanorpc/net/channel.hpp"

namespace nanorpc::net {

bool Poller::has_channel(Channel* channel) const {
    if (!channel) {
        return false;
    }
    auto it = channels_.find(channel->fd());
    return it != channels_.end() && it->second == channel;
}

std::unique_ptr<Poller> Poller::new_default_poller(EventLoop* loop) {
#if defined(__linux__)
    return create_epoll_poller(loop);
#elif defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__)
    return create_kqueue_poller(loop);
#else
#error "Unsupported platform for Poller"
#endif
}

}  // namespace nanorpc::net

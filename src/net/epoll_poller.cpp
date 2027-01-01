#include "nanorpc/net/poller.hpp"
#include "nanorpc/net/channel.hpp"
#include "nanorpc/log/async_logger.hpp"

#if defined(__linux__)

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <sys/epoll.h>
#include <unistd.h>

namespace nanorpc::net {

namespace {
constexpr int kNew = -1;
constexpr int kAdded = 1;
constexpr int kDeleted = 2;
constexpr std::size_t kMaxPollerEvents = 65536;
}  // namespace

class EPollPoller final : public Poller {
public:
    explicit EPollPoller(EventLoop* loop)
        : Poller(loop),
          epoll_fd_(::epoll_create1(EPOLL_CLOEXEC)),
          events_(64) {
        if (epoll_fd_ < 0) {
            throw std::runtime_error("epoll_create1 failed");
        }
    }

    ~EPollPoller() override {
        if (epoll_fd_ >= 0) {
            ::close(epoll_fd_);
        }
    }

    int poll(int timeout_ms, std::vector<Channel*>* active_channels) override {
        const int num_events = ::epoll_wait(
            epoll_fd_, events_.data(), static_cast<int>(events_.size()), timeout_ms);
        const int saved_errno = errno;

        if (num_events > 0) {
            for (int i = 0; i < num_events; ++i) {
                auto* ch = static_cast<Channel*>(events_[static_cast<std::size_t>(i)].data.ptr);
                const uint32_t ev = events_[static_cast<std::size_t>(i)].events;
                uint32_t revt = Channel::kNoneEvent;

                if ((ev & EPOLLHUP) && !(ev & EPOLLIN)) {
                    revt |= Channel::kCloseEvent;
                }
                if (ev & EPOLLERR) {
                    revt |= Channel::kErrorEvent;
                }
                if (ev & (EPOLLIN | EPOLLPRI | EPOLLRDHUP)) {
                    revt |= Channel::kReadEvent;
                }
                if (ev & EPOLLOUT) {
                    revt |= Channel::kWriteEvent;
                }
                ch->set_revents(revt);
                active_channels->push_back(ch);
            }
            if (static_cast<std::size_t>(num_events) == events_.size() &&
                events_.size() < kMaxPollerEvents) {
                events_.resize(std::min<std::size_t>(events_.size() * 2, kMaxPollerEvents));
            }
        } else if (num_events < 0 && saved_errno != EINTR) {
            LOG_ERROR("EPollPoller::poll error: %s", std::strerror(saved_errno));
        }
        return num_events;
    }

    void update_channel(Channel* channel) override {
        const int idx = channel->index();
        const int fd = channel->fd();

        if (idx == kNew || idx == kDeleted) {
            if (channel->is_none_event()) {
                return;
            }
            if (idx == kNew) {
                channels_[fd] = channel;
            }
            channel->set_index(kAdded);
            ctl(EPOLL_CTL_ADD, channel);
        } else {
            if (channel->is_none_event()) {
                ctl(EPOLL_CTL_DEL, channel);
                channel->set_index(kDeleted);
            } else {
                ctl(EPOLL_CTL_MOD, channel);
            }
        }
    }

    void remove_channel(Channel* channel) override {
        const int fd = channel->fd();
        auto it = channels_.find(fd);
        if (it != channels_.end() && it->second == channel) {
            channels_.erase(it);
        }
        if (channel->index() == kAdded) {
            ctl(EPOLL_CTL_DEL, channel);
        }
        channel->set_index(kNew);
    }

private:
    void ctl(int operation, Channel* channel) {
        struct epoll_event event{};
        uint32_t mask = 0;
        if (channel->is_reading()) {
            mask |= (EPOLLIN | EPOLLPRI | EPOLLRDHUP);
        }
        if (channel->is_writing()) {
            mask |= EPOLLOUT;
        }
        event.events = mask;
        event.data.ptr = channel;

        if (::epoll_ctl(epoll_fd_, operation, channel->fd(), &event) < 0) {
            if (operation != EPOLL_CTL_DEL) {
                LOG_ERROR("epoll_ctl op=%d fd=%d failed: %s",
                          operation, channel->fd(), std::strerror(errno));
            }
        }
    }

    int epoll_fd_;
    std::vector<struct epoll_event> events_;
};

std::unique_ptr<Poller> create_epoll_poller(EventLoop* loop) {
    return std::make_unique<EPollPoller>(loop);
}

}  // namespace nanorpc::net

#endif  // defined(__linux__)

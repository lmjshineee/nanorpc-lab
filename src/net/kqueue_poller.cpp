#include "nanorpc/net/poller.hpp"
#include "nanorpc/net/channel.hpp"
#include "nanorpc/log/async_logger.hpp"

#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__)

#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <stdexcept>
#include <sys/event.h>
#include <sys/time.h>
#include <sys/types.h>
#include <unistd.h>

namespace nanorpc::net {

class KQueuePoller final : public Poller {
public:
    explicit KQueuePoller(EventLoop* loop)
        : Poller(loop),
          kq_fd_(::kqueue()),
          events_(64) {
        if (kq_fd_ < 0) {
            throw std::runtime_error("kqueue() failed");
        }
        ::fcntl(kq_fd_, F_SETFD, FD_CLOEXEC);
    }

    ~KQueuePoller() override {
        if (kq_fd_ >= 0) {
            ::close(kq_fd_);
        }
    }

    int poll(int timeout_ms, std::vector<Channel*>* active_channels) override {
        struct timespec ts{};
        struct timespec* timeout_ptr = nullptr;
        if (timeout_ms >= 0) {
            ts.tv_sec = timeout_ms / 1000;
            ts.tv_nsec = static_cast<long>(timeout_ms % 1000) * 1000000L;
            timeout_ptr = &ts;
        }

        const int num_events = ::kevent(
            kq_fd_, nullptr, 0, events_.data(), static_cast<int>(events_.size()), timeout_ptr);
        const int saved_errno = errno;

        if (num_events > 0) {
            // Pass 1: Clear stale revents on ready channels
            for (int i = 0; i < num_events; ++i) {
                auto* ch = static_cast<Channel*>(events_[static_cast<std::size_t>(i)].udata);
                if (ch) {
                    ch->set_revents(Channel::kNoneEvent);
                }
            }
            // Pass 2: Coalesce EVFILT_READ and EVFILT_WRITE onto unique Channel* entries
            for (int i = 0; i < num_events; ++i) {
                const auto& kev = events_[static_cast<std::size_t>(i)];
                auto* ch = static_cast<Channel*>(kev.udata);
                if (!ch || channels_.find(ch->fd()) == channels_.end()) {
                    continue;
                }
                const bool first_seen = (ch->revents() == Channel::kNoneEvent);
                uint32_t revt = ch->revents();

                if (kev.flags & EV_ERROR) {
                    revt |= Channel::kErrorEvent;
                }
                if (kev.filter == EVFILT_READ) {
                    revt |= Channel::kReadEvent;
                } else if (kev.filter == EVFILT_WRITE) {
                    revt |= Channel::kWriteEvent;
                }

                ch->set_revents(revt);
                if (first_seen && revt != Channel::kNoneEvent) {
                    active_channels->push_back(ch);
                }
            }
            if (static_cast<std::size_t>(num_events) == events_.size()) {
                events_.resize(events_.size() * 2);
            }
        } else if (num_events < 0 && saved_errno != EINTR) {
            LOG_ERROR("KQueuePoller::poll error: %s", std::strerror(saved_errno));
        }
        return num_events;
    }

    void update_channel(Channel* channel) override {
        const int fd = channel->fd();
        channels_[fd] = channel;
        channel->set_index(1);

        const uint32_t old_mask = active_mask_[fd];
        const uint32_t new_mask =
            channel->events() & (Channel::kReadEvent | Channel::kWriteEvent);

        if ((new_mask & Channel::kReadEvent) != (old_mask & Channel::kReadEvent)) {
            struct kevent kev{};
            const uint16_t flags = (new_mask & Channel::kReadEvent)
                                       ? (EV_ADD | EV_ENABLE)
                                       : EV_DELETE;
            EV_SET(&kev, fd, EVFILT_READ, flags, 0, 0, channel);
            if (::kevent(kq_fd_, &kev, 1, nullptr, 0, nullptr) < 0 && errno != ENOENT) {
                LOG_ERROR("kevent EVFILT_READ fd=%d failed: %s", fd, std::strerror(errno));
            }
        }

        if ((new_mask & Channel::kWriteEvent) != (old_mask & Channel::kWriteEvent)) {
            struct kevent kev{};
            const uint16_t flags = (new_mask & Channel::kWriteEvent)
                                       ? (EV_ADD | EV_ENABLE)
                                       : EV_DELETE;
            EV_SET(&kev, fd, EVFILT_WRITE, flags, 0, 0, channel);
            if (::kevent(kq_fd_, &kev, 1, nullptr, 0, nullptr) < 0 && errno != ENOENT) {
                LOG_ERROR("kevent EVFILT_WRITE fd=%d failed: %s", fd, std::strerror(errno));
            }
        }

        if (new_mask == 0) {
            active_mask_.erase(fd);
        } else {
            active_mask_[fd] = new_mask;
        }
    }

    void remove_channel(Channel* channel) override {
        const int fd = channel->fd();
        auto it = active_mask_.find(fd);
        if (it != active_mask_.end()) {
            const uint32_t mask = it->second;
            if (mask & Channel::kReadEvent) {
                struct kevent kev{};
                EV_SET(&kev, fd, EVFILT_READ, EV_DELETE, 0, 0, nullptr);
                ::kevent(kq_fd_, &kev, 1, nullptr, 0, nullptr);
            }
            if (mask & Channel::kWriteEvent) {
                struct kevent kev{};
                EV_SET(&kev, fd, EVFILT_WRITE, EV_DELETE, 0, 0, nullptr);
                ::kevent(kq_fd_, &kev, 1, nullptr, 0, nullptr);
            }
            active_mask_.erase(it);
        }
        channels_.erase(fd);
        channel->set_index(-1);
    }

private:
    int kq_fd_;
    std::vector<struct kevent> events_;
    std::unordered_map<int, uint32_t> active_mask_;
};

std::unique_ptr<Poller> create_kqueue_poller(EventLoop* loop) {
    return std::make_unique<KQueuePoller>(loop);
}

}  // namespace nanorpc::net

#endif

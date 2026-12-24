#pragma once

#include <memory>
#include <unordered_map>
#include <vector>

namespace nanorpc::net {

class Channel;
class EventLoop;

// Abstract I/O Multiplexing interface (EPollPoller on Linux, KQueuePoller on macOS/BSD).
class Poller {
public:
    explicit Poller(EventLoop* loop) : owner_loop_(loop) {}
    virtual ~Poller() = default;

    Poller(const Poller&) = delete;
    Poller& operator=(const Poller&) = delete;

    // Polls I/O events and fills active_channels. Returns number of raw events or -1 on error.
    virtual int poll(int timeout_ms, std::vector<Channel*>* active_channels) = 0;
    virtual void update_channel(Channel* channel) = 0;
    virtual void remove_channel(Channel* channel) = 0;

    bool has_channel(Channel* channel) const;
    EventLoop* owner_loop() const noexcept { return owner_loop_; }

    static std::unique_ptr<Poller> new_default_poller(EventLoop* loop);

protected:
    using ChannelMap = std::unordered_map<int, Channel*>;
    ChannelMap channels_;

private:
    EventLoop* owner_loop_;
};

std::unique_ptr<Poller> create_epoll_poller(EventLoop* loop);
std::unique_ptr<Poller> create_kqueue_poller(EventLoop* loop);

}  // namespace nanorpc::net

#pragma once

#include <cstdint>
#include <functional>
#include <memory>

namespace nanorpc::net {

class EventLoop;

// Encapsulates event dispatch for a single non-owning file descriptor.
// Supports weak_ptr tie() so TcpConnection stays alive throughout callback execution.
class Channel {
public:
    using EventCallback = std::function<void()>;

    static constexpr uint32_t kNoneEvent  = 0;
    static constexpr uint32_t kReadEvent  = 1u << 0;
    static constexpr uint32_t kWriteEvent = 1u << 1;
    static constexpr uint32_t kErrorEvent = 1u << 2;
    static constexpr uint32_t kCloseEvent = 1u << 3;

    Channel(EventLoop* loop, int fd);
    ~Channel() = default;

    Channel(const Channel&) = delete;
    Channel& operator=(const Channel&) = delete;

    void handle_event();

    void set_read_callback(EventCallback cb) { read_cb_ = std::move(cb); }
    void set_write_callback(EventCallback cb) { write_cb_ = std::move(cb); }
    void set_close_callback(EventCallback cb) { close_cb_ = std::move(cb); }
    void set_error_callback(EventCallback cb) { error_cb_ = std::move(cb); }

    void tie(const std::shared_ptr<void>& obj);

    int fd() const noexcept { return fd_; }
    uint32_t events() const noexcept { return events_; }
    uint32_t revents() const noexcept { return revents_; }
    void set_revents(uint32_t revt) noexcept { revents_ = revt; }

    bool is_none_event() const noexcept { return events_ == kNoneEvent; }
    bool is_reading() const noexcept { return (events_ & kReadEvent) != 0; }
    bool is_writing() const noexcept { return (events_ & kWriteEvent) != 0; }

    void enable_reading() { events_ |= kReadEvent; update(); }
    void disable_reading() { events_ &= ~kReadEvent; update(); }
    void enable_writing() { events_ |= kWriteEvent; update(); }
    void disable_writing() { events_ &= ~kWriteEvent; update(); }
    void disable_all() { events_ = kNoneEvent; update(); }

    void remove();

    int index() const noexcept { return index_; }
    void set_index(int idx) noexcept { index_ = idx; }

    EventLoop* owner_loop() const noexcept { return loop_; }

private:
    void update();
    void handle_event_with_guard();

    EventLoop* loop_;
    const int fd_;
    uint32_t events_{kNoneEvent};
    uint32_t revents_{kNoneEvent};
    int index_{-1};

    std::weak_ptr<void> tie_;
    bool tied_{false};

    EventCallback read_cb_;
    EventCallback write_cb_;
    EventCallback close_cb_;
    EventCallback error_cb_;
};

}  // namespace nanorpc::net

#include "nanorpc/net/channel.hpp"
#include "nanorpc/net/event_loop.hpp"

namespace nanorpc::net {

Channel::Channel(EventLoop* loop, int fd) : loop_(loop), fd_(fd) {}

void Channel::tie(const std::shared_ptr<void>& obj) {
    tie_ = obj;
    tied_ = true;
}

void Channel::update() {
    loop_->update_channel(this);
}

void Channel::remove() {
    loop_->remove_channel(this);
}

void Channel::handle_event() {
    if (tied_) {
        std::shared_ptr<void> guard = tie_.lock();
        if (guard) {
            handle_event_with_guard();
        }
    } else {
        handle_event_with_guard();
    }
}

void Channel::handle_event_with_guard() {
    if ((revents_ & kCloseEvent) && !(revents_ & kReadEvent)) {
        if (close_cb_) {
            close_cb_();
        }
        if (is_none_event()) {
            return;
        }
    }
    if (revents_ & kErrorEvent) {
        if (error_cb_) {
            error_cb_();
        }
        if (is_none_event()) {
            return;
        }
    }
    if (revents_ & kReadEvent) {
        if (read_cb_) {
            read_cb_();
        }
        if (is_none_event()) {
            return;
        }
    }
    if (revents_ & kWriteEvent) {
        if (write_cb_) {
            write_cb_();
        }
    }
}

}  // namespace nanorpc::net

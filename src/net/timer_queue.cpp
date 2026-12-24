#include "nanorpc/net/timer_queue.hpp"

#include <utility>

namespace nanorpc::net {

bool TimerQueue::add_timer_in_loop(TimerId id,
                                   Timestamp expiration,
                                   std::chrono::milliseconds interval,
                                   TimerCallback cb) {
    if (pre_cancelled_.erase(id) > 0) {
        return false;
    }
    prune_stale_top();
    const bool earliest_changed = heap_.empty() || expiration < heap_.top().expiration;
    active_[id] = TimerState{expiration, interval, std::move(cb)};
    heap_.push(Entry{expiration, id});
    return earliest_changed;
}

void TimerQueue::cancel_in_loop(TimerId id) {
    if (id == 0) {
        return;
    }
    if (active_.erase(id) == 0) {
        // Guard against cancel arriving on loop thread before queued add_timer_in_loop drains
        if (pre_cancelled_.size() > 65536) {
            pre_cancelled_.clear();
        }
        pre_cancelled_.insert(id);
    }
}

void TimerQueue::prune_stale_top() {
    while (!heap_.empty()) {
        const auto& top = heap_.top();
        auto it = active_.find(top.id);
        if (it == active_.end() || it->second.expiration != top.expiration) {
            heap_.pop();
        } else {
            break;
        }
    }
}

int TimerQueue::next_timeout_ms(Timestamp now, int default_ms) {
    prune_stale_top();
    if (heap_.empty()) {
        return default_ms;
    }
    const auto top_exp = heap_.top().expiration;
    if (top_exp <= now) {
        return 0;
    }
    const auto diff = std::chrono::duration_cast<std::chrono::milliseconds>(top_exp - now).count();
    if (diff <= 0) {
        return 1;
    }
    return diff > default_ms ? default_ms : static_cast<int>(diff);
}

void TimerQueue::process_expired(Timestamp now) {
    struct ReadyTimer {
        TimerId id;
        std::chrono::milliseconds interval;
        TimerCallback cb;
    };
    std::vector<ReadyTimer> due;

    while (!heap_.empty()) {
        const Entry top = heap_.top();
        if (top.expiration > now) {
            break;
        }
        heap_.pop();

        auto it = active_.find(top.id);
        if (it == active_.end() || it->second.expiration != top.expiration) {
            continue;
        }

        if (it->second.interval.count() > 0) {
            TimerCallback cb_copy = it->second.cb;
            it->second.expiration = now + it->second.interval;
            heap_.push(Entry{it->second.expiration, top.id});
            due.push_back(ReadyTimer{top.id, it->second.interval, std::move(cb_copy)});
        } else {
            TimerCallback cb_moved = std::move(it->second.cb);
            active_.erase(it);
            due.push_back(ReadyTimer{top.id, std::chrono::milliseconds(0), std::move(cb_moved)});
        }
    }

    for (auto& item : due) {
        if (item.cb) {
            item.cb();
        }
    }
}

}  // namespace nanorpc::net

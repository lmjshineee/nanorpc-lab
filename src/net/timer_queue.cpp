#include "nanorpc/net/timer_queue.hpp"

#include <limits>
#include <utility>

namespace nanorpc::net {

namespace {
constexpr std::size_t kMaxPreCancelled = 65536;
}  // namespace

Timestamp TimerQueue::add_duration_clamped(Timestamp base,
                                           std::chrono::milliseconds delta) noexcept {
    if (delta.count() <= 0) {
        return base;
    }
    const auto remaining = Timestamp::max() - base;
    const auto max_ms = std::chrono::duration_cast<std::chrono::milliseconds>(remaining);
    if (delta >= max_ms) {
        return Timestamp::max();
    }
    return base + delta;
}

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
    compact_heap_if_needed();
    return earliest_changed;
}

void TimerQueue::cancel_in_loop(TimerId id) {
    if (id == 0) {
        return;
    }
    if (dispatching_) {
        dispatching_cancelled_.insert(id);
    }
    if (active_.erase(id) == 0 && !dispatching_) {
        // Guard against cancel arriving on loop thread before queued add_timer_in_loop drains.
        // Evict FIFO oldest entries when capped rather than wiping recent in-flight cancels.
        if (pre_cancelled_.insert(id).second) {
            pre_cancelled_order_.push_back(id);
            while (pre_cancelled_.size() > kMaxPreCancelled && !pre_cancelled_order_.empty()) {
                const TimerId oldest = pre_cancelled_order_.front();
                pre_cancelled_order_.pop_front();
                pre_cancelled_.erase(oldest);
            }
            if (pre_cancelled_order_.size() > kMaxPreCancelled * 2) {
                std::deque<TimerId> compacted;
                for (TimerId tid : pre_cancelled_order_) {
                    if (pre_cancelled_.find(tid) != pre_cancelled_.end()) {
                        compacted.push_back(tid);
                    }
                }
                pre_cancelled_order_.swap(compacted);
            }
        }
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

void TimerQueue::compact_heap_if_needed() {
    if (heap_.size() > 4096 && heap_.size() > active_.size() * 4) {
        std::vector<Entry> fresh;
        fresh.reserve(active_.size());
        for (const auto& kv : active_) {
            fresh.push_back(Entry{kv.second.expiration, kv.first});
        }
        heap_ = std::priority_queue<Entry, std::vector<Entry>, std::greater<Entry>>(
            std::greater<Entry>(), std::move(fresh));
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
    constexpr int64_t kMaxInt = static_cast<int64_t>(std::numeric_limits<int>::max());
    const int clamped = (diff >= kMaxInt) ? std::numeric_limits<int>::max()
                                          : static_cast<int>(diff);
    if (default_ms >= 0 && clamped > default_ms) {
        return default_ms;
    }
    return clamped;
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
            it->second.expiration = add_duration_clamped(now, it->second.interval);
            heap_.push(Entry{it->second.expiration, top.id});
            due.push_back(ReadyTimer{top.id, it->second.interval, std::move(cb_copy)});
        } else {
            TimerCallback cb_moved = std::move(it->second.cb);
            active_.erase(it);
            due.push_back(ReadyTimer{top.id, std::chrono::milliseconds(0), std::move(cb_moved)});
        }
    }

    if (due.empty()) {
        return;
    }

    const bool prev_dispatching = dispatching_;
    dispatching_ = true;
    struct DispatchGuard {
        bool& flag;
        bool prev;
        std::unordered_set<TimerId>& cancelled;
        ~DispatchGuard() {
            flag = prev;
            if (!flag) {
                cancelled.clear();
            }
        }
    } guard{dispatching_, prev_dispatching, dispatching_cancelled_};

    for (auto& item : due) {
        if (dispatching_cancelled_.find(item.id) != dispatching_cancelled_.end()) {
            continue;
        }
        if (item.cb) {
            item.cb();
        }
    }
}

}  // namespace nanorpc::net

#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>
#include <queue>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace nanorpc::net {

using TimerId = uint64_t;
using Timestamp = std::chrono::steady_clock::time_point;
using TimerCallback = std::function<void()>;

// Zero-syscall min-heap timer queue integrated with Poller timeout.
// Handles lazy O(1) cancellation and eliminates fast-reply pre-add cancellation races.
class TimerQueue {
public:
    TimerQueue() = default;
    ~TimerQueue() = default;

    TimerQueue(const TimerQueue&) = delete;
    TimerQueue& operator=(const TimerQueue&) = delete;

    static TimerId allocate_id() noexcept {
        static std::atomic<TimerId> next_id{1};
        return next_id.fetch_add(1, std::memory_order_relaxed);
    }

    // Saturating steady_clock addition preventing signed duration overflow UB.
    static Timestamp add_duration_clamped(Timestamp base,
                                          std::chrono::milliseconds delta) noexcept;

    // Returns true if the newly inserted timer became the earliest expiration.
    bool add_timer_in_loop(TimerId id,
                           Timestamp expiration,
                           std::chrono::milliseconds interval,
                           TimerCallback cb);

    void cancel_in_loop(TimerId id);

    // Milliseconds until next timer expires (returns default_ms if empty, 0 if already due).
    int next_timeout_ms(Timestamp now, int default_ms = 5000);

    // Fires all expired timers as of `now`, rescheduling periodic ones.
    void process_expired(Timestamp now);

private:
    struct Entry {
        Timestamp expiration;
        TimerId id;
        bool operator>(const Entry& other) const noexcept {
            if (expiration != other.expiration) {
                return expiration > other.expiration;
            }
            return id > other.id;
        }
    };

    struct TimerState {
        Timestamp expiration;
        std::chrono::milliseconds interval;
        TimerCallback cb;
    };

    void prune_stale_top();
    void compact_heap_if_needed();

    std::priority_queue<Entry, std::vector<Entry>, std::greater<Entry>> heap_;
    std::unordered_map<TimerId, TimerState> active_;
    std::unordered_set<TimerId> pre_cancelled_;
    std::deque<TimerId> pre_cancelled_order_;
    bool dispatching_{false};
    std::unordered_set<TimerId> dispatching_cancelled_;
};

}  // namespace nanorpc::net

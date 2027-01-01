#pragma once

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

namespace nanorpc::concurrent {

// Thread-safe blocking queue supporting both unbounded (capacity == 0)
// and bounded backpressure (capacity > 0) modes with graceful close().
template <typename T>
class BlockingQueue {
public:
    explicit BlockingQueue(std::size_t capacity = 0) : capacity_(capacity) {}

    BlockingQueue(const BlockingQueue&) = delete;
    BlockingQueue& operator=(const BlockingQueue&) = delete;

    // Blocks if bounded queue is full. Returns false if queue is closed.
    bool push(T item) {
        {
            std::unique_lock<std::mutex> lock(mtx_);
            not_full_.wait(lock, [this] {
                return closed_ || capacity_ == 0 || queue_.size() < capacity_;
            });
            if (closed_) {
                return false;
            }
            queue_.push_back(std::move(item));
        }
        not_empty_.notify_one();
        return true;
    }

    // Non-blocking push. Returns false if closed or bounded queue is full.
    bool try_push(T item) {
        {
            std::lock_guard<std::mutex> lock(mtx_);
            if (closed_ || (capacity_ > 0 && queue_.size() >= capacity_)) {
                return false;
            }
            queue_.push_back(std::move(item));
        }
        not_empty_.notify_one();
        return true;
    }

    // Batch non-blocking push reducing mutex contention under pipelined bursts.
    template <typename InputIt>
    std::size_t try_push_batch(InputIt first, InputIt last) {
        std::size_t pushed = 0;
        struct NotifyGuard {
            std::condition_variable& cv;
            std::size_t& count;
            ~NotifyGuard() {
                if (count == 1) {
                    cv.notify_one();
                } else if (count > 1) {
                    cv.notify_all();
                }
            }
        } notify{not_empty_, pushed};
        {
            std::lock_guard<std::mutex> lock(mtx_);
            if (closed_) {
                return 0;
            }
            for (; first != last; ++first) {
                if (capacity_ > 0 && queue_.size() >= capacity_) {
                    break;
                }
                queue_.push_back(std::move(*first));
                ++pushed;
            }
        }
        return pushed;
    }

    // Blocks until an item is available or the queue is closed AND drained.
    bool pop(T& out) {
        {
            std::unique_lock<std::mutex> lock(mtx_);
            not_empty_.wait(lock, [this] { return closed_ || !queue_.empty(); });
            if (queue_.empty()) {
                return false;
            }
            out = std::move(queue_.front());
            queue_.pop_front();
        }
        if (capacity_ > 0) {
            not_full_.notify_one();
        }
        return true;
    }

    std::optional<T> pop() {
        T item;
        if (!pop(item)) {
            return std::nullopt;
        }
        return item;
    }

    // Adaptive batch pop: amortizes mutex overhead on bursts while keeping small queues balanced.
    std::size_t pop_batch(std::vector<T>& out, std::size_t max_batch) {
        out.clear();
        if (max_batch == 0) {
            return 0;
        }
        std::size_t popped = 0;
        struct NotifyGuard {
            std::condition_variable& cv;
            std::size_t capacity;
            std::size_t& count;
            ~NotifyGuard() {
                if (capacity > 0) {
                    if (count == 1) {
                        cv.notify_one();
                    } else if (count > 1) {
                        cv.notify_all();
                    }
                }
            }
        } notify{not_full_, capacity_, popped};
        {
            std::unique_lock<std::mutex> lock(mtx_);
            not_empty_.wait(lock, [this] { return closed_ || !queue_.empty(); });
            if (queue_.empty()) {
                return 0;
            }
            const std::size_t avail = queue_.size();
            const std::size_t take =
                (avail <= 1) ? 1 : std::min<std::size_t>(max_batch, std::max<std::size_t>(1, avail / 2));
            out.reserve(take);
            for (std::size_t i = 0; i < take; ++i) {
                out.push_back(std::move(queue_.front()));
                queue_.pop_front();
                ++popped;
            }
        }
        return popped;
    }

    // Timed pop: returns false on timeout or when closed and drained.
    template <typename Rep, typename Period>
    bool pop_for(T& out, const std::chrono::duration<Rep, Period>& timeout) {
        {
            std::unique_lock<std::mutex> lock(mtx_);
            if (!not_empty_.wait_for(lock, timeout, [this] {
                    return closed_ || !queue_.empty();
                })) {
                return false;
            }
            if (queue_.empty()) {
                return false;
            }
            out = std::move(queue_.front());
            queue_.pop_front();
        }
        if (capacity_ > 0) {
            not_full_.notify_one();
        }
        return true;
    }

    // Closes queue: wakes all blocked producers/consumers. Remaining items can still be drained.
    void close() {
        {
            std::lock_guard<std::mutex> lock(mtx_);
            if (closed_) {
                return;
            }
            closed_ = true;
        }
        not_empty_.notify_all();
        not_full_.notify_all();
    }

    std::size_t size() const {
        std::lock_guard<std::mutex> lock(mtx_);
        return queue_.size();
    }

    bool empty() const {
        std::lock_guard<std::mutex> lock(mtx_);
        return queue_.empty();
    }

    bool is_closed() const {
        std::lock_guard<std::mutex> lock(mtx_);
        return closed_;
    }

    std::size_t capacity() const noexcept { return capacity_; }

private:
    const std::size_t capacity_;
    mutable std::mutex mtx_;
    std::condition_variable not_empty_;
    std::condition_variable not_full_;
    std::deque<T> queue_;
    bool closed_{false};
};

}  // namespace nanorpc::concurrent

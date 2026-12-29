#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <list>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>

namespace nanorpc::rpc {

// Cached outcome of a completed RPC, stored by request id for idempotent retries.
struct CachedRpcResult {
    int32_t error_code{0};
    std::string error_text;
    std::string payload;
    std::string trace_id;
    std::unordered_map<std::string, std::string> response_headers;
    // Verification metadata guarded against accidental hash collisions across
    // clients, request ids, services, or methods.
    uint64_t client_id{0};
    uint64_t raw_req_id{0};
    std::string service_name;
    std::string method_name;
};

// 16-shard thread-safe LRU + TTL cache keyed by request id.
class IdempotencyCache {
public:
    explicit IdempotencyCache(std::size_t max_entries_per_shard = 1024,
                              uint32_t ttl_ms = 60000)
        : max_entries_per_shard_(max_entries_per_shard),
          ttl_(std::chrono::milliseconds(ttl_ms)) {}

    IdempotencyCache(const IdempotencyCache&) = delete;
    IdempotencyCache& operator=(const IdempotencyCache&) = delete;

    void put(uint64_t req_id, CachedRpcResult result) {
        const auto now = Clock::now();
        Shard& shard = shard_for(req_id);
        std::lock_guard<std::mutex> lock(shard.mu);

        auto it = shard.index.find(req_id);
        if (it != shard.index.end()) {
            shard.entries.erase(it->second);
            shard.index.erase(it);
        }
        if (max_entries_per_shard_ == 0) {
            return;
        }

        shard.entries.push_front(Entry{req_id, std::move(result), now});
        shard.index.emplace(req_id, shard.entries.begin());

        while (shard.entries.size() > max_entries_per_shard_) {
            const Entry& victim = shard.entries.back();
            shard.index.erase(victim.req_id);
            shard.entries.pop_back();
        }
    }

    bool try_get(uint64_t req_id, CachedRpcResult* out) {
        const auto now = Clock::now();
        Shard& shard = shard_for(req_id);
        std::lock_guard<std::mutex> lock(shard.mu);

        auto it = shard.index.find(req_id);
        if (it == shard.index.end()) {
            misses_.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        if (is_expired(*it->second, now)) {
            shard.entries.erase(it->second);
            shard.index.erase(it);
            misses_.fetch_add(1, std::memory_order_relaxed);
            return false;
        }

        // Promote to MRU front; splice preserves iterator validity.
        shard.entries.splice(shard.entries.begin(), shard.entries, it->second);
        if (out != nullptr) {
            *out = it->second->result;
        }
        hits_.fetch_add(1, std::memory_order_relaxed);
        return true;
    }

    bool erase(uint64_t req_id) {
        Shard& shard = shard_for(req_id);
        std::lock_guard<std::mutex> lock(shard.mu);
        auto it = shard.index.find(req_id);
        if (it == shard.index.end()) {
            return false;
        }
        shard.entries.erase(it->second);
        shard.index.erase(it);
        return true;
    }

    std::size_t purge_expired() {
        const auto now = Clock::now();
        std::size_t purged = 0;
        for (auto& shard : shards_) {
            std::lock_guard<std::mutex> lock(shard.mu);
            for (auto it = shard.entries.begin(); it != shard.entries.end();) {
                if (is_expired(*it, now)) {
                    shard.index.erase(it->req_id);
                    it = shard.entries.erase(it);
                    ++purged;
                } else {
                    ++it;
                }
            }
        }
        return purged;
    }

    std::size_t size() const {
        std::size_t total = 0;
        for (const auto& shard : shards_) {
            std::lock_guard<std::mutex> lock(shard.mu);
            total += shard.entries.size();
        }
        return total;
    }

    uint64_t hits() const noexcept { return hits_.load(std::memory_order_relaxed); }
    uint64_t misses() const noexcept { return misses_.load(std::memory_order_relaxed); }

private:
    using Clock = std::chrono::steady_clock;
    static constexpr std::size_t kShardCount = 16;

    struct Entry {
        uint64_t req_id;
        CachedRpcResult result;
        Clock::time_point inserted_at;
    };

    struct Shard {
        mutable std::mutex mu;
        std::list<Entry> entries;
        std::unordered_map<uint64_t, std::list<Entry>::iterator> index;
    };

    Shard& shard_for(uint64_t req_id) {
        return shards_[static_cast<std::size_t>(req_id % kShardCount)];
    }

    bool is_expired(const Entry& entry, Clock::time_point now) const {
        return (now - entry.inserted_at) >= ttl_;
    }

    std::array<Shard, kShardCount> shards_;
    std::size_t max_entries_per_shard_;
    std::chrono::milliseconds ttl_;
    std::atomic<uint64_t> hits_{0};
    std::atomic<uint64_t> misses_{0};
};

}  // namespace nanorpc::rpc

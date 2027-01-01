#include <atomic>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <string>
#include <thread>
#include <vector>

#include "nanorpc/rpc/idempotency_cache.hpp"
#include "nanorpc/rpc/rate_limiter.hpp"

using nanorpc::rpc::CachedRpcResult;
using nanorpc::rpc::IdempotencyCache;
using nanorpc::rpc::TokenBucketLimiter;

namespace {

CachedRpcResult make_result(int32_t code, const std::string& text, const std::string& payload) {
    CachedRpcResult r;
    r.error_code = code;
    r.error_text = text;
    r.payload = payload;
    return r;
}

// Keys sharing the same shard (req_id % 16 == 0).
uint64_t shard_key(uint64_t slot) { return slot * 16; }

void test_cache_basic_ops() {
    IdempotencyCache cache(4, 60000);
    assert(cache.size() == 0);
    assert(cache.hits() == 0);
    assert(cache.misses() == 0);

    cache.put(1, make_result(0, "", "p1"));
    cache.put(2, make_result(7, "err", "p2"));
    assert(cache.size() == 2);

    CachedRpcResult out;
    assert(cache.try_get(1, &out));
    assert(out.error_code == 0);
    assert(out.error_text.empty());
    assert(out.payload == "p1");
    assert(cache.hits() == 1);
    assert(cache.misses() == 0);

    // Null out pointer is allowed.
    assert(cache.try_get(2, nullptr));
    assert(cache.hits() == 2);

    // Update existing key.
    cache.put(1, make_result(3, "new", "p1b"));
    assert(cache.size() == 2);
    assert(cache.try_get(1, &out));
    assert(out.error_code == 3);
    assert(out.error_text == "new");
    assert(out.payload == "p1b");

    // Missing key counts as miss.
    assert(!cache.try_get(99, &out));
    assert(cache.misses() == 1);

    // Erase.
    assert(cache.erase(1));
    assert(!cache.erase(1));
    assert(cache.size() == 1);
    assert(!cache.try_get(1, &out));
}

void test_cache_lru_eviction() {
    IdempotencyCache cache(3, 60000);
    const uint64_t k0 = shard_key(0);
    const uint64_t k1 = shard_key(1);
    const uint64_t k2 = shard_key(2);
    const uint64_t k3 = shard_key(3);

    cache.put(k0, make_result(0, "", "v0"));
    cache.put(k1, make_result(0, "", "v1"));
    cache.put(k2, make_result(0, "", "v2"));

    // Touch k0 so k1 becomes LRU.
    CachedRpcResult out;
    assert(cache.try_get(k0, &out));
    assert(out.payload == "v0");

    // Insert k3 -> evicts LRU (k1).
    cache.put(k3, make_result(0, "", "v3"));
    assert(cache.size() == 3);
    assert(!cache.try_get(k1, &out));
    assert(cache.try_get(k0, &out));
    assert(out.payload == "v0");
    assert(cache.try_get(k2, &out));
    assert(cache.try_get(k3, &out));
    assert(out.payload == "v3");

    // Update k0 moves it to MRU; next insert evicts k2.
    cache.put(k0, make_result(0, "", "v0b"));
    cache.put(shard_key(4), make_result(0, "", "v4"));
    assert(cache.size() == 3);
    assert(!cache.try_get(k2, &out));
    assert(cache.try_get(k0, &out));
    assert(out.payload == "v0b");
}

void test_cache_ttl_and_purge() {
    IdempotencyCache cache(8, 60);
    cache.put(10, make_result(0, "", "short"));

    CachedRpcResult out;
    assert(cache.try_get(10, &out));
    assert(out.payload == "short");

    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    // Expired entry is erased on access and counted as miss.
    assert(!cache.try_get(10, &out));
    assert(cache.size() == 0);

    for (uint64_t i = 0; i < 32; ++i) {
        cache.put(100 + i, make_result(0, "", "x"));
    }
    assert(cache.size() == 32);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    const uint64_t purged = cache.purge_expired();
    assert(purged == 32);
    assert(cache.size() == 0);
    assert(cache.purge_expired() == 0);
}

void test_cache_concurrent_stress() {
    // Large per-shard capacity so per-thread unique keys are not evicted.
    IdempotencyCache cache(1024, 60000);
    constexpr int kThreads = 8;
    constexpr int kKeysPerThread = 200;

    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([t, &cache]() {
            const uint64_t base = static_cast<uint64_t>(t + 1) * 100000;
            CachedRpcResult out;
            for (int i = 0; i < kKeysPerThread; ++i) {
                const uint64_t id = base + static_cast<uint64_t>(i);
                cache.put(id, make_result(0, "", std::to_string(id)));
                if (cache.try_get(id, &out)) {
                    assert(out.payload == std::to_string(id));
                }
                if (i % 3 == 0) {
                    cache.put(id, make_result(0, "", "upd"));
                    assert(cache.erase(id + 1000000) == false);
                }
            }
            // Re-read all own keys; all should still be present.
            for (int i = 0; i < kKeysPerThread; ++i) {
                const uint64_t id = base + static_cast<uint64_t>(i);
                assert(cache.try_get(id, &out));
            }
        });
    }

    // Shared hot keys hammered concurrently.
    std::vector<std::thread> shared;
    for (int t = 0; t < kThreads; ++t) {
        shared.emplace_back([&cache]() {
            CachedRpcResult out;
            for (int i = 0; i < 500; ++i) {
                const uint64_t id = static_cast<uint64_t>(i % 8);
                cache.put(id, make_result(0, "", "shared"));
                cache.try_get(id, &out);
                if (i % 50 == 0) {
                    cache.erase(id);
                }
            }
        });
    }

    for (auto& th : threads) th.join();
    for (auto& th : shared) th.join();

    assert(cache.size() <= 16 * 1024);
    assert(cache.hits() > 0);
    assert(cache.misses() >= 0);
    const uint64_t purged = cache.purge_expired();
    assert(purged == 0);  // TTL is long, nothing should be expired.
}

void test_limiter_burst_and_rejection() {
    // rate = 1 token/s, burst = 5: refill is negligible over the test.
    TokenBucketLimiter limiter(1.0, 5.0);
    assert(limiter.available_tokens() <= 5.0);
    assert(limiter.available_tokens() > 4.9);

    for (int i = 0; i < 5; ++i) {
        assert(limiter.try_acquire());
    }
    assert(!limiter.try_acquire());
    assert(limiter.accepted() == 5);
    assert(limiter.rejected() == 1);

    // Non-positive and oversized requests are rejected.
    assert(!limiter.try_acquire(0.0));
    assert(!limiter.try_acquire(-1.0));
    assert(!limiter.try_acquire(6.0));
    assert(limiter.accepted() == 5);
    assert(limiter.rejected() == 4);
}

void test_limiter_refill_and_cap() {
    TokenBucketLimiter limiter(100.0, 5.0);
    for (int i = 0; i < 5; ++i) {
        assert(limiter.try_acquire());
    }
    assert(!limiter.try_acquire());

    // 60ms at 100/s -> +6 tokens, clamped to burst capacity 5.
    std::this_thread::sleep_for(std::chrono::milliseconds(60));
    const double avail = limiter.available_tokens();
    assert(avail <= 5.0);
    assert(avail >= 4.0);
    assert(limiter.try_acquire(1.0));

    // Long idle period never exceeds burst capacity.
    std::this_thread::sleep_for(std::chrono::milliseconds(80));
    const double capped = limiter.available_tokens();
    assert(capped <= 5.0);
    assert(capped > 4.5);

    // Zero-rate bucket never refills.
    TokenBucketLimiter frozen(0.0, 2.0);
    assert(frozen.try_acquire());
    assert(frozen.try_acquire());
    assert(!frozen.try_acquire());
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    assert(frozen.available_tokens() <= 0.01);
    assert(!frozen.try_acquire(1.0));
}

void test_limiter_concurrent_exactness() {
    TokenBucketLimiter limiter(0.0, 100.0);
    constexpr int kThreads = 8;
    constexpr int kAttemptsPerThread = 100;
    constexpr int kTotal = kThreads * kAttemptsPerThread;

    std::atomic<int> local_success{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&limiter, &local_success]() {
            for (int i = 0; i < kAttemptsPerThread; ++i) {
                if (limiter.try_acquire(1.0)) {
                    local_success.fetch_add(1);
                }
            }
        });
    }
    for (auto& th : threads) th.join();

    assert(limiter.accepted() + limiter.rejected() == static_cast<uint64_t>(kTotal));
    assert(limiter.accepted() == 100);
    assert(limiter.rejected() == static_cast<uint64_t>(kTotal - 100));
    assert(local_success.load() == 100);
}

void test_limiter_non_finite_fail_closed() {
    const double nan_v = std::numeric_limits<double>::quiet_NaN();
    const double inf_v = std::numeric_limits<double>::infinity();

    TokenBucketLimiter limiter(1.0, 2.0);
    assert(!limiter.try_acquire(nan_v));
    assert(!limiter.try_acquire(inf_v));
    assert(!limiter.try_acquire(-inf_v));
    assert(std::isfinite(limiter.available_tokens()));
    // Normal tokens still work and stay bounded by burst capacity.
    assert(limiter.try_acquire(1.0));
    assert(limiter.try_acquire(1.0));
    assert(!limiter.try_acquire(1.0));

    TokenBucketLimiter bad_ctor(nan_v, inf_v);
    assert(!bad_ctor.try_acquire(1.0));
    assert(bad_ctor.available_tokens() == 0.0);
}

}  // namespace

int main() {
    test_cache_basic_ops();
    test_cache_lru_eviction();
    test_cache_ttl_and_purge();
    test_cache_concurrent_stress();
    test_limiter_burst_and_rejection();
    test_limiter_refill_and_cap();
    test_limiter_concurrent_exactness();
    test_limiter_non_finite_fail_closed();
    std::puts("test_rpc_reliability: ALL TESTS PASSED");
    return 0;
}

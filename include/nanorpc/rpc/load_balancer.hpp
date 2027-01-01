#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace nanorpc::rpc {

struct EndpointConfig {
    std::string id;
    std::string host;
    uint16_t port{0};
    int weight{1};
    bool healthy{true};
};

struct Endpoint {
    std::string id;
    std::string host;
    uint16_t port{0};
    int weight{1};
    std::atomic<bool> healthy{true};
    std::atomic<int64_t> inflight{0};
    std::atomic<double> ewma_latency_us{100.0};

    Endpoint() = default;

    Endpoint(std::string id_, std::string host_, uint16_t port_, int weight_,
             bool healthy_ = true)
        : id(std::move(id_)),
          host(std::move(host_)),
          port(port_),
          weight(weight_),
          healthy(healthy_) {}

    Endpoint(const Endpoint&) = delete;
    Endpoint& operator=(const Endpoint&) = delete;
    Endpoint(Endpoint&&) = delete;
    Endpoint& operator=(Endpoint&&) = delete;
};

class LoadBalancer {
public:
    virtual ~LoadBalancer() = default;

    // Returns nullptr if no healthy endpoint exists.
    virtual std::shared_ptr<Endpoint> pick() = 0;

    virtual void update_endpoints(const std::vector<EndpointConfig>& configs) = 0;

    virtual void set_healthy(const std::string& id, bool healthy) = 0;

    // Increments inflight for the endpoint.
    virtual void report_start(const std::string& id) = 0;

    // Decrements inflight (floored at 0), updates EWMA latency.
    virtual void report_finish(const std::string& id, double latency_us,
                               bool ok) = 0;
};

namespace detail {

class BasicLoadBalancer : public LoadBalancer {
public:
    void update_endpoints(const std::vector<EndpointConfig>& configs) override {
        std::lock_guard<std::mutex> lock(mutex_);
        std::vector<std::shared_ptr<Endpoint>> next;
        next.reserve(configs.size());
        std::unordered_map<std::string, std::shared_ptr<Endpoint>> next_by_id;
        next_by_id.reserve(configs.size());

        for (const auto& cfg : configs) {
            auto ep = std::make_shared<Endpoint>(cfg.id, cfg.host, cfg.port,
                                                 cfg.weight, cfg.healthy);
            auto old_it = by_id_.find(cfg.id);
            if (old_it != by_id_.end()) {
                ep->inflight.store(old_it->second->inflight.load(
                    std::memory_order_relaxed));
                ep->ewma_latency_us.store(old_it->second->ewma_latency_us.load(
                    std::memory_order_relaxed));
            }
            next.push_back(ep);
            next_by_id.emplace(cfg.id, ep);
        }

        endpoints_ = std::move(next);
        by_id_ = std::move(next_by_id);
        current_weights_.assign(endpoints_.size(), 0);
        cursor_ = 0;
    }

    void set_healthy(const std::string& id, bool healthy) override {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = by_id_.find(id);
        if (it != by_id_.end()) {
            it->second->healthy.store(healthy, std::memory_order_relaxed);
        }
    }

    void report_start(const std::string& id) override {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = by_id_.find(id);
        if (it != by_id_.end()) {
            it->second->inflight.fetch_add(1, std::memory_order_relaxed);
        }
    }

    void report_finish(const std::string& id, double latency_us,
                       bool ok) override {
        (void)ok;
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = by_id_.find(id);
        if (it == by_id_.end()) {
            return;
        }
        auto& ep = *it->second;

        int64_t cur = ep.inflight.load(std::memory_order_relaxed);
        while (cur > 0 && !ep.inflight.compare_exchange_weak(
                              cur, cur - 1, std::memory_order_relaxed)) {
        }

        if (std::isfinite(latency_us) && latency_us >= 0.0) {
            constexpr double kAlpha = 0.2;
            double old = ep.ewma_latency_us.load(std::memory_order_relaxed);
            if (!std::isfinite(old) || old < 0.0) {
                old = latency_us;
            }
            const double next = (1.0 - kAlpha) * old + kAlpha * latency_us;
            if (std::isfinite(next)) {
                ep.ewma_latency_us.store(next, std::memory_order_relaxed);
            }
        }
    }

protected:
    std::mutex mutex_;
    std::vector<std::shared_ptr<Endpoint>> endpoints_;
    std::unordered_map<std::string, std::shared_ptr<Endpoint>> by_id_;
    std::vector<int> current_weights_;
    std::size_t cursor_{0};
};

}  // namespace detail

class RoundRobinBalancer : public detail::BasicLoadBalancer {
public:
    std::shared_ptr<Endpoint> pick() override {
        std::lock_guard<std::mutex> lock(mutex_);
        const std::size_t n = endpoints_.size();
        if (n == 0) {
            return nullptr;
        }
        for (std::size_t k = 0; k < n; ++k) {
            const std::size_t idx = (cursor_ + k) % n;
            if (endpoints_[idx]->healthy.load(std::memory_order_relaxed)) {
                cursor_ = (idx + 1) % n;
                return endpoints_[idx];
            }
        }
        return nullptr;
    }
};

class SmoothWeightedRoundRobinBalancer : public detail::BasicLoadBalancer {
public:
    std::shared_ptr<Endpoint> pick() override {
        std::lock_guard<std::mutex> lock(mutex_);
        if (endpoints_.empty()) {
            return nullptr;
        }
        if (current_weights_.size() != endpoints_.size()) {
            current_weights_.assign(endpoints_.size(), 0);
        }

        std::size_t best = endpoints_.size();
        int best_cw = std::numeric_limits<int>::min();
        int total = 0;

        for (std::size_t i = 0; i < endpoints_.size(); ++i) {
            auto& ep = *endpoints_[i];
            if (!ep.healthy.load(std::memory_order_relaxed)) {
                continue;
            }
            const int effective = ep.weight > 0 ? ep.weight : 1;
            current_weights_[i] += effective;
            total += effective;
            if (best == endpoints_.size() || current_weights_[i] > best_cw) {
                best = i;
                best_cw = current_weights_[i];
            }
        }

        if (best == endpoints_.size()) {
            return nullptr;
        }
        current_weights_[best] -= total;
        return endpoints_[best];
    }
};

class P2CLoadBalancer : public detail::BasicLoadBalancer {
public:
    P2CLoadBalancer()
        : rng_(static_cast<uint64_t>(
              std::chrono::steady_clock::now().time_since_epoch().count())) {}

    std::shared_ptr<Endpoint> pick() override {
        std::lock_guard<std::mutex> lock(mutex_);
        candidates_.clear();
        for (std::size_t i = 0; i < endpoints_.size(); ++i) {
            if (endpoints_[i]->healthy.load(std::memory_order_relaxed)) {
                candidates_.push_back(i);
            }
        }
        if (candidates_.empty()) {
            return nullptr;
        }
        if (candidates_.size() == 1) {
            return endpoints_[candidates_.front()];
        }

        std::uniform_int_distribution<std::size_t> dist(0,
                                                        candidates_.size() - 1);
        const std::size_t a = dist(rng_);
        std::size_t b = dist(rng_);
        while (b == a) {
            b = dist(rng_);
        }
        const std::size_t ia = candidates_[a];
        const std::size_t ib = candidates_[b];
        const double sa = score(*endpoints_[ia]);
        const double sb = score(*endpoints_[ib]);
        return sa <= sb ? endpoints_[ia] : endpoints_[ib];
    }

private:
    static double score(const Endpoint& ep) {
        const int64_t inflight = ep.inflight.load(std::memory_order_relaxed);
        const double ewma = std::max(
            ep.ewma_latency_us.load(std::memory_order_relaxed), 1.0);
        return (static_cast<double>(inflight) + 1.0) * ewma;
    }

    std::mt19937_64 rng_;
    std::vector<std::size_t> candidates_;
};

}  // namespace nanorpc::rpc

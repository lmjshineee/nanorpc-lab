#include <cassert>
#include <cmath>
#include <cstdint>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "nanorpc/rpc/load_balancer.hpp"

using nanorpc::rpc::Endpoint;
using nanorpc::rpc::EndpointConfig;
using nanorpc::rpc::LoadBalancer;
using nanorpc::rpc::P2CLoadBalancer;
using nanorpc::rpc::RoundRobinBalancer;
using nanorpc::rpc::SmoothWeightedRoundRobinBalancer;

namespace {

std::vector<EndpointConfig> make_configs() {
    return {
        {"node0", "127.0.0.1", 19001, 1, true},
        {"node1", "127.0.0.1", 19002, 1, true},
        {"node2", "127.0.0.1", 19003, 1, true},
    };
}

void test_round_robin() {
    RoundRobinBalancer lb;
    lb.update_endpoints(make_configs());

    std::unordered_map<std::string, int> counts;
    for (int i = 0; i < 9; ++i) {
        auto ep = lb.pick();
        assert(ep != nullptr);
        ++counts[ep->id];
    }
    assert(counts["node0"] == 3);
    assert(counts["node1"] == 3);
    assert(counts["node2"] == 3);

    // Skip unhealthy node1, remaining cycle node0 -> node2 -> node0 -> node2.
    lb.set_healthy("node1", false);
    for (int i = 0; i < 4; ++i) {
        auto ep = lb.pick();
        assert(ep != nullptr);
        assert(ep->id == (i % 2 == 0 ? "node0" : "node2"));
    }

    lb.set_healthy("node0", false);
    lb.set_healthy("node2", false);
    assert(lb.pick() == nullptr);
}

void test_smooth_weighted_round_robin() {
    SmoothWeightedRoundRobinBalancer lb;
    std::vector<EndpointConfig> configs = {
        {"a", "127.0.0.1", 19001, 5, true},
        {"b", "127.0.0.1", 19002, 1, true},
        {"c", "127.0.0.1", 19003, 1, true},
    };
    lb.update_endpoints(configs);

    std::unordered_map<std::string, int> counts;
    int max_run_a = 0;
    int run_a = 0;
    for (int i = 0; i < 7; ++i) {
        auto ep = lb.pick();
        assert(ep != nullptr);
        ++counts[ep->id];
        if (ep->id == "a") {
            ++run_a;
            if (run_a > max_run_a) {
                max_run_a = run_a;
            }
        } else {
            run_a = 0;
        }
    }
    assert(counts["a"] == 5);
    assert(counts["b"] == 1);
    assert(counts["c"] == 1);
    // Nginx smooth WRR must not pick `a` five times in a row.
    assert(max_run_a < 5);

    lb.set_healthy("a", false);
    for (int i = 0; i < 4; ++i) {
        auto ep = lb.pick();
        assert(ep != nullptr);
        assert(ep->id == "b" || ep->id == "c");
    }
    lb.set_healthy("b", false);
    lb.set_healthy("c", false);
    assert(lb.pick() == nullptr);
}

void test_p2c() {
    P2CLoadBalancer lb;
    std::vector<EndpointConfig> configs = {
        {"slow", "127.0.0.1", 19001, 1, true},
        {"fast", "127.0.0.1", 19002, 1, true},
    };
    lb.update_endpoints(configs);

    // Make "slow" loaded and latency-penalized via public API.
    for (int i = 0; i < 5; ++i) {
        lb.report_start("slow");
    }
    for (int i = 0; i < 10; ++i) {
        lb.report_finish("slow", 50000.0, true);
    }
    for (int i = 0; i < 10; ++i) {
        lb.report_finish("fast", 50.0, true);
    }

    int picked_fast = 0;
    for (int i = 0; i < 200; ++i) {
        auto ep = lb.pick();
        assert(ep != nullptr);
        if (ep->id == "fast") {
            ++picked_fast;
        }
    }
    assert(picked_fast == 200);

    lb.set_healthy("fast", false);
    for (int i = 0; i < 50; ++i) {
        auto ep = lb.pick();
        assert(ep != nullptr);
        assert(ep->id == "slow");
    }

    lb.set_healthy("slow", false);
    assert(lb.pick() == nullptr);
}

void test_p2c_skips_unhealthy_with_many_nodes() {
    P2CLoadBalancer lb;
    lb.update_endpoints({
        {"n0", "127.0.0.1", 19000, 1, true},
        {"n1", "127.0.0.1", 19001, 1, true},
        {"n2", "127.0.0.1", 19002, 1, true},
        {"n3", "127.0.0.1", 19003, 1, false},
    });
    for (int i = 0; i < 300; ++i) {
        auto ep = lb.pick();
        assert(ep != nullptr);
        assert(ep->id != "n3");
    }
    lb.set_healthy("n0", false);
    lb.set_healthy("n1", false);
    lb.set_healthy("n2", false);
    assert(lb.pick() == nullptr);
}

void stress_test_with_handle_check(LoadBalancer& lb,
                                   const std::vector<EndpointConfig>& configs) {
    constexpr int kThreads = 8;
    constexpr int kIterations = 3000;
    lb.update_endpoints(configs);

    std::mutex seen_mu;
    std::vector<std::shared_ptr<Endpoint>> seen;

    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            std::uint64_t seed = 0x9e3779b97f4a7c15ULL * (t + 7);
            for (int i = 0; i < kIterations; ++i) {
                seed = seed * 6364136223846793005ULL + 1442695040888963407ULL;
                if (i % 23 == 0) {
                    lb.set_healthy((seed & 1) ? "n0" : "n1", (seed >> 2) & 1);
                }
                auto ep = lb.pick();
                if (!ep) {
                    continue;
                }
                {
                    std::lock_guard<std::mutex> lock(seen_mu);
                    if (seen.size() < 64) {
                        seen.push_back(ep);
                    }
                }
                lb.report_start(ep->id);
                lb.report_finish(ep->id,
                                 static_cast<double>((seed % 400) + 1),
                                 (seed % 13) != 0);
            }
        });
    }
    for (auto& th : threads) {
        th.join();
    }

    // Every picked endpoint must have returned to zero inflight.
    assert(!seen.empty());
    for (const auto& ep : seen) {
        assert(ep->inflight.load() == 0);
    }

    // Fresh handles after an update (stats preserved) must also show zero.
    lb.update_endpoints(configs);
    for (int i = 0; i < 64; ++i) {
        auto ep = lb.pick();
        if (ep) {
            assert(ep->inflight.load() == 0);
        }
    }
}

void test_concurrent_stress() {
    std::vector<EndpointConfig> configs = {
        {"n0", "127.0.0.1", 19000, 3, true},
        {"n1", "127.0.0.1", 19001, 2, true},
        {"n2", "127.0.0.1", 19002, 1, true},
        {"n3", "127.0.0.1", 19003, 1, true},
    };

    RoundRobinBalancer rr;
    stress_test_with_handle_check(rr, configs);

    SmoothWeightedRoundRobinBalancer swrr;
    stress_test_with_handle_check(swrr, configs);

    P2CLoadBalancer p2c;
    stress_test_with_handle_check(p2c, configs);
}

void test_non_finite_latency_ignored() {
    P2CLoadBalancer lb;
    lb.update_endpoints({
        {"n0", "127.0.0.1", 19000, 1, true},
        {"n1", "127.0.0.1", 19001, 1, true},
    });
    lb.report_start("n0");
    lb.report_finish("n0", std::numeric_limits<double>::quiet_NaN(), true);
    lb.report_start("n0");
    lb.report_finish("n0", std::numeric_limits<double>::infinity(), true);
    lb.report_start("n0");
    lb.report_finish("n0", -50.0, true);

    auto ep = lb.pick();
    assert(ep != nullptr);
    assert(std::isfinite(ep->ewma_latency_us.load()));
    assert(ep->ewma_latency_us.load() > 0.0);
}

}  // namespace

int main() {
    test_round_robin();
    test_smooth_weighted_round_robin();
    test_p2c();
    test_p2c_skips_unhealthy_with_many_nodes();
    test_concurrent_stress();
    test_non_finite_latency_ignored();
    std::cout << "test_load_balancer passed\n";
    return 0;
}

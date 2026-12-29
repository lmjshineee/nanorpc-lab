#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "kv_service.pb.h"
#include "nanorpc/net/event_loop.hpp"
#include "nanorpc/rpc/balanced_rpc_channel.hpp"
#include "nanorpc/rpc/conn_pool.hpp"
#include "nanorpc/rpc/load_balancer.hpp"
#include "nanorpc/rpc/rpc_channel.hpp"
#include "nanorpc/rpc/rpc_controller.hpp"
#include "nanorpc/rpc/rpc_server.hpp"
#include "rpc_meta.pb.h"

using namespace std::chrono_literals;

using nanorpc::example::EchoRequest;
using nanorpc::example::EchoResponse;
using nanorpc::example::GetRequest;
using nanorpc::example::GetResponse;
using nanorpc::example::KvService_Stub;
using nanorpc::example::PutRequest;
using nanorpc::example::PutResponse;
using nanorpc::net::EventLoop;
using nanorpc::rpc::BalancedChannelOptions;
using nanorpc::rpc::BalancedRpcChannel;
using nanorpc::rpc::ConnPoolOptions;
using nanorpc::rpc::Endpoint;
using nanorpc::rpc::EndpointConfig;
using nanorpc::rpc::ERR_NETWORK;
using nanorpc::rpc::ERR_OK;
using nanorpc::rpc::ERR_RATE_LIMITED;
using nanorpc::rpc::ERR_TIMEOUT;
using nanorpc::rpc::LoadBalancer;
using nanorpc::rpc::NanoRpcChannel;
using nanorpc::rpc::NanoRpcController;
using nanorpc::rpc::P2CLoadBalancer;
using nanorpc::rpc::RoundRobinBalancer;
using nanorpc::rpc::RpcServer;
using nanorpc::rpc::RpcServerOptions;
using nanorpc::rpc::SmoothWeightedRoundRobinBalancer;

namespace {

class TestKvService final : public nanorpc::example::KvService {
public:
    explicit TestKvService(std::string name, uint32_t echo_delay_ms = 0)
        : name_(std::move(name)), echo_delay_ms_(echo_delay_ms) {}

    void Echo(google::protobuf::RpcController* controller,
              const EchoRequest* request,
              EchoResponse* response,
              google::protobuf::Closure* done) override {
        auto* nano_ctrl = dynamic_cast<NanoRpcController*>(controller);
        {
            std::lock_guard<std::mutex> lock(mtx_);
            ++exec_counts_[request->payload()];
            total_echo_.fetch_add(1, std::memory_order_relaxed);
        }

        if (echo_delay_ms_ > 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(echo_delay_ms_));
        }
        if (request->simulated_delay_ms() > 0) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(request->simulated_delay_ms()));
        }

        response->set_payload(name_ + ":" + request->payload());
        response->set_server_attempt_seen(nano_ctrl ? nano_ctrl->attempts_used() : 0);
        if (nano_ctrl) {
            nano_ctrl->set_response_header("x-backend", name_);
            if (auto tenant = nano_ctrl->get_request_header("x-tenant")) {
                nano_ctrl->set_response_header("x-echo-tenant", *tenant);
            }
        }

        if (nano_ctrl && request->fail_until_attempt() > 0 &&
            nano_ctrl->attempts_used() < request->fail_until_attempt()) {
            nano_ctrl->set_drop_response_for_test(true);
            return;
        }
        if (done) {
            done->Run();
        }
    }

    void Put(google::protobuf::RpcController*,
             const PutRequest* request,
             PutResponse* response,
             google::protobuf::Closure* done) override {
        bool replaced = false;
        {
            std::lock_guard<std::mutex> lock(mtx_);
            auto it = store_.find(request->key());
            if (it == store_.end()) {
                store_.emplace(request->key(), request->value());
            } else {
                it->second = request->value();
                replaced = true;
            }
        }
        response->set_replaced(replaced);
        if (done) {
            done->Run();
        }
    }

    void Get(google::protobuf::RpcController*,
             const GetRequest* request,
             GetResponse* response,
             google::protobuf::Closure* done) override {
        bool found = false;
        std::string value;
        {
            std::lock_guard<std::mutex> lock(mtx_);
            auto it = store_.find(request->key());
            if (it != store_.end()) {
                found = true;
                value = it->second;
            }
        }
        response->set_found(found);
        if (found) {
            response->set_value(value);
        }
        if (done) {
            done->Run();
        }
    }

    uint64_t total_echo() const noexcept {
        return total_echo_.load(std::memory_order_relaxed);
    }

    int exec_count(const std::string& key) const {
        std::lock_guard<std::mutex> lock(mtx_);
        auto it = exec_counts_.find(key);
        return it == exec_counts_.end() ? 0 : it->second;
    }

private:
    const std::string name_;
    const uint32_t echo_delay_ms_;
    mutable std::mutex mtx_;
    std::unordered_map<std::string, std::string> store_;
    std::unordered_map<std::string, int> exec_counts_;
    std::atomic<uint64_t> total_echo_{0};
};

class LoopRunner {
public:
    LoopRunner() {
        auto ready_fut = ready_.get_future();
        auto running_fut = running_.get_future();
        thread_ = std::thread([this] {
            EventLoop loop;
            ready_.set_value(&loop);
            loop.run_after(0ms, [this] {
                try {
                    running_.set_value();
                } catch (...) {
                }
            });
            loop.loop();
        });
        loop_ = ready_fut.get();
        running_fut.wait();
    }

    ~LoopRunner() {
        if (loop_) {
            loop_->quit();
        }
        if (thread_.joinable()) {
            thread_.join();
        }
    }

    EventLoop* loop() const noexcept { return loop_; }

private:
    std::thread thread_;
    std::promise<EventLoop*> ready_;
    std::promise<void> running_;
    EventLoop* loop_{nullptr};
};

class ServerInstance {
public:
    ServerInstance(google::protobuf::Service* service, RpcServerOptions opts) {
        loop_ = std::make_unique<LoopRunner>();
        opts.listen_ip = "127.0.0.1";
        server_ = std::make_unique<RpcServer>(loop_->loop(), std::move(opts));
        if (service) {
            server_->register_service(service);
        }
        server_->start();
    }

    ~ServerInstance() { stop(); }

    ServerInstance(const ServerInstance&) = delete;
    ServerInstance& operator=(const ServerInstance&) = delete;

    void stop() {
        if (server_) {
            server_->stop();
            server_.reset();
        }
        if (loop_) {
            loop_.reset();
        }
    }

    uint16_t port() const noexcept { return server_ ? server_->port() : 0; }
    RpcServer* server() const noexcept { return server_.get(); }

private:
    std::unique_ptr<LoopRunner> loop_;
    std::unique_ptr<RpcServer> server_;
};

RpcServerOptions make_server_opts(uint16_t port = 0) {
    RpcServerOptions opts;
    opts.listen_ip = "127.0.0.1";
    opts.listen_port = port;
    opts.io_threads = 1;
    opts.worker_threads = 2;
    opts.enable_crc = true;
    return opts;
}

ConnPoolOptions make_pool_opts() {
    ConnPoolOptions opts;
    opts.pool_size = 2;
    opts.io_threads = 1;
    opts.connect_timeout_ms = 1000;
    opts.heartbeat_interval_ms = 1000;
    opts.enable_crc = true;
    return opts;
}

bool ends_with(const std::string& value, const std::string& suffix) {
    return value.size() >= suffix.size() &&
           value.compare(value.size() - suffix.size(), suffix.size(), suffix) == 0;
}

void verify_echo_ok(const NanoRpcController& ctrl,
                    const EchoResponse& resp,
                    const std::string& payload) {
    assert(!ctrl.Failed());
    assert(ctrl.error_code() == ERR_OK);
    assert(ends_with(resp.payload(), ":" + payload));
}

std::vector<EndpointConfig> make_endpoints(
    const std::vector<std::unique_ptr<ServerInstance>>& servers) {
    std::vector<EndpointConfig> endpoints;
    for (std::size_t i = 0; i < servers.size(); ++i) {
        endpoints.push_back(
            {"s" + std::to_string(i), "127.0.0.1", servers[i]->port(), 1, true});
    }
    return endpoints;
}

struct JoinState {
    std::mutex mtx;
    std::condition_variable cv;
    int remaining{0};
    std::atomic<int> errors{0};
    std::atomic<int> successes{0};

    void arrived() {
        std::lock_guard<std::mutex> lock(mtx);
        if (--remaining == 0) {
            cv.notify_all();
        }
    }

    bool wait_for(std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lock(mtx);
        return cv.wait_for(lock, timeout, [this] { return remaining == 0; });
    }
};

class CountdownClosure final : public google::protobuf::Closure {
public:
    CountdownClosure(JoinState* state, NanoRpcController* ctrl)
        : state_(state), ctrl_(ctrl) {}

    void Run() override {
        if (ctrl_ && ctrl_->Failed()) {
            state_->errors.fetch_add(1, std::memory_order_relaxed);
        } else {
            state_->successes.fetch_add(1, std::memory_order_relaxed);
        }
        state_->arrived();
    }

private:
    JoinState* state_;
    NanoRpcController* ctrl_;
};

struct AsyncCall {
    EchoRequest req;
    EchoResponse resp;
    NanoRpcController ctrl;
    CountdownClosure done;

    AsyncCall(JoinState* state) : done(state, &ctrl) {}
};

class SelfDeletingClosure final : public google::protobuf::Closure {
public:
    explicit SelfDeletingClosure(std::function<void()> fn) : fn_(std::move(fn)) {}

    void Run() override {
        auto fn = std::move(fn_);
        delete this;
        if (fn) {
            fn();
        }
    }

private:
    std::function<void()> fn_;
};

struct CompletionState {
    std::mutex mtx;
    std::condition_variable cv;
    int submitted{0};
    int completed{0};
    std::atomic<int> ok{0};
    std::atomic<int> failed{0};

    int reserve() {
        std::lock_guard<std::mutex> lock(mtx);
        return ++submitted;
    }

    void complete(bool was_failed) {
        if (was_failed) {
            failed.fetch_add(1, std::memory_order_relaxed);
        } else {
            ok.fetch_add(1, std::memory_order_relaxed);
        }
        {
            std::lock_guard<std::mutex> lock(mtx);
            ++completed;
        }
        cv.notify_all();
    }

    bool wait_all(std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lock(mtx);
        return cv.wait_for(lock, timeout, [this] { return completed == submitted; });
    }
};

// ---------------------------------------------------------------------------
// 1. Server Token-Bucket Rate Limiting
// ---------------------------------------------------------------------------
void test_server_rate_limiting() {
    TestKvService service("rate");
    RpcServerOptions opts = make_server_opts();
    opts.rate_limit_qps = 2.0;
    opts.rate_limit_burst = 5.0;
    ServerInstance server(&service, opts);

    ConnPoolOptions pool_opts = make_pool_opts();
    pool_opts.pool_size = 1;
    NanoRpcChannel channel("127.0.0.1", server.port(), pool_opts);
    KvService_Stub stub(&channel);

    for (int i = 0; i < 5; ++i) {
        EchoRequest req;
        req.set_payload("burst_" + std::to_string(i));
        EchoResponse resp;
        NanoRpcController ctrl;
        ctrl.set_timeout_ms(3000);
        stub.Echo(&ctrl, &req, &resp, nullptr);
        verify_echo_ok(ctrl, resp, req.payload());
    }
    assert(service.total_echo() == 5);

    for (int i = 0; i < 5; ++i) {
        EchoRequest req;
        req.set_payload("excess_" + std::to_string(i));
        EchoResponse resp;
        NanoRpcController ctrl;
        ctrl.set_timeout_ms(3000);
        stub.Echo(&ctrl, &req, &resp, nullptr);
        assert(ctrl.Failed());
        assert(ctrl.error_code() == ERR_RATE_LIMITED);
        assert(ctrl.ErrorText().find("Rate limit") != std::string::npos);
    }
    assert(service.total_echo() == 5);
    assert(server.server()->rate_limited_requests() >= 5);

    // Refill window: at 2 QPS, 700ms yields > 1 token.
    std::this_thread::sleep_for(std::chrono::milliseconds(700));

    EchoRequest req;
    req.set_payload("after_refill");
    EchoResponse resp;
    NanoRpcController ctrl;
    ctrl.set_timeout_ms(3000);
    stub.Echo(&ctrl, &req, &resp, nullptr);
    verify_echo_ok(ctrl, resp, req.payload());
    assert(service.total_echo() == 6);

    channel.shutdown();
    std::cout << "[PASS] Server token-bucket rate limiting\n";
}

// ---------------------------------------------------------------------------
// 2. Server Idempotency Cache End-to-End
// ---------------------------------------------------------------------------
void test_server_idempotency_cache() {
    TestKvService service("idem");
    RpcServerOptions opts = make_server_opts();
    opts.enable_idempotency_cache = true;
    opts.idempotency_max_entries_per_shard = 64;
    opts.idempotency_ttl_ms = 60000;
    ServerInstance server(&service, opts);

    ConnPoolOptions pool_opts = make_pool_opts();
    pool_opts.pool_size = 1;

    {
        NanoRpcChannel channel("127.0.0.1", server.port(), pool_opts);
        KvService_Stub stub(&channel);

        EchoRequest req;
        req.set_payload("once");
        // Attempt 1 executes handler, then drops wire response. Attempt 2 must
        // hit the server cache and return the cached payload without re-running.
        req.set_fail_until_attempt(2);
        EchoResponse resp;
        NanoRpcController ctrl;
        ctrl.set_timeout_ms(200);
        ctrl.set_max_retries(2);
        ctrl.set_retry_backoff_ms(15);
        ctrl.set_idempotent(true);

        stub.Echo(&ctrl, &req, &resp, nullptr);
        verify_echo_ok(ctrl, resp, "once");
        assert(resp.payload() == "idem:once");
        assert(ctrl.attempts_used() == 2);
        assert(service.exec_count("once") == 1);
        assert(server.server()->idempotency_cache_hits() >= 1);
        assert(ctrl.request_id() != 0);
        channel.shutdown();
    }

    // Two distinct channels both start at request_id 1; cache keys must not collide.
    {
        NanoRpcChannel channel_a("127.0.0.1", server.port(), pool_opts);
        NanoRpcChannel channel_b("127.0.0.1", server.port(), pool_opts);
        assert(channel_a.client_id() != 0);
        assert(channel_b.client_id() != 0);
        assert(channel_a.client_id() != channel_b.client_id());

        KvService_Stub stub_a(&channel_a);
        KvService_Stub stub_b(&channel_b);

        {
            EchoRequest req;
            req.set_payload("clientA");
            EchoResponse resp;
            NanoRpcController ctrl;
            ctrl.set_timeout_ms(2000);
            stub_a.Echo(&ctrl, &req, &resp, nullptr);
            verify_echo_ok(ctrl, resp, "clientA");
            assert(resp.payload() == "idem:clientA");
            assert(ctrl.request_id() == 1);
        }
        assert(service.exec_count("clientA") == 1);

        const uint64_t hits_mid = server.server()->idempotency_cache_hits();
        const uint64_t misses_mid = server.server()->idempotency_cache_misses();

        {
            EchoRequest req;
            req.set_payload("clientB");
            EchoResponse resp;
            NanoRpcController ctrl;
            ctrl.set_timeout_ms(2000);
            stub_b.Echo(&ctrl, &req, &resp, nullptr);
            verify_echo_ok(ctrl, resp, "clientB");
            assert(resp.payload() == "idem:clientB");
            assert(ctrl.request_id() == 1);
        }
        assert(service.exec_count("clientB") == 1);
        assert(server.server()->idempotency_cache_hits() == hits_mid);
        assert(server.server()->idempotency_cache_misses() == misses_mid + 1);

        channel_a.shutdown();
        channel_b.shutdown();
    }

    std::cout << "[PASS] Server idempotency cache end-to-end + client scoping\n";
}

// ---------------------------------------------------------------------------
// 3a. BalancedRpcChannel: RoundRobinBalancer (sync + async)
// ---------------------------------------------------------------------------
void test_balanced_round_robin() {
    std::vector<std::unique_ptr<TestKvService>> services;
    std::vector<std::unique_ptr<ServerInstance>> servers;
    for (int i = 0; i < 3; ++i) {
        services.push_back(std::make_unique<TestKvService>("s" + std::to_string(i)));
        servers.push_back(
            std::make_unique<ServerInstance>(services.back().get(), make_server_opts()));
    }

    BalancedChannelOptions bopts;
    bopts.pool_opts = make_pool_opts();
    auto lb = std::make_shared<RoundRobinBalancer>();
    BalancedRpcChannel channel(lb, make_endpoints(servers), bopts);
    KvService_Stub stub(&channel);

    for (int i = 0; i < 30; ++i) {
        EchoRequest req;
        req.set_payload("rr_sync_" + std::to_string(i));
        EchoResponse resp;
        NanoRpcController ctrl;
        ctrl.set_timeout_ms(3000);
        stub.Echo(&ctrl, &req, &resp, nullptr);
        verify_echo_ok(ctrl, resp, req.payload());
    }
    for (const auto& svc : services) {
        assert(svc->total_echo() == 10);
    }

    JoinState join;
    join.remaining = 30;
    std::vector<std::unique_ptr<AsyncCall>> calls;
    calls.reserve(30);
    for (int i = 0; i < 30; ++i) {
        calls.push_back(std::make_unique<AsyncCall>(&join));
        AsyncCall& call = *calls.back();
        call.req.set_payload("rr_async_" + std::to_string(i));
        call.ctrl.set_timeout_ms(3000);
        stub.Echo(&call.ctrl, &call.req, &call.resp, &call.done);
    }
    assert((join.wait_for(std::chrono::seconds(10))));
    assert(join.errors.load() == 0);
    assert(join.successes.load() == 30);
    for (const auto& svc : services) {
        assert(svc->total_echo() == 20);
    }

    channel.shutdown();
    std::cout << "[PASS] BalancedRpcChannel RoundRobin (sync + async)\n";
}

// ---------------------------------------------------------------------------
// 3b. BalancedRpcChannel: SmoothWeightedRoundRobinBalancer (3:1:1)
// ---------------------------------------------------------------------------
void test_balanced_smooth_weighted_round_robin() {
    std::vector<std::unique_ptr<TestKvService>> services;
    std::vector<std::unique_ptr<ServerInstance>> servers;
    for (int i = 0; i < 3; ++i) {
        services.push_back(std::make_unique<TestKvService>("w" + std::to_string(i)));
        servers.push_back(
            std::make_unique<ServerInstance>(services.back().get(), make_server_opts()));
    }

    std::vector<EndpointConfig> endpoints = {
        {"w0", "127.0.0.1", servers[0]->port(), 3, true},
        {"w1", "127.0.0.1", servers[1]->port(), 1, true},
        {"w2", "127.0.0.1", servers[2]->port(), 1, true},
    };

    BalancedChannelOptions bopts;
    bopts.pool_opts = make_pool_opts();
    auto lb = std::make_shared<SmoothWeightedRoundRobinBalancer>();
    BalancedRpcChannel channel(lb, endpoints, bopts);
    KvService_Stub stub(&channel);

    for (int i = 0; i < 50; ++i) {
        EchoRequest req;
        req.set_payload("swrr_" + std::to_string(i));
        EchoResponse resp;
        NanoRpcController ctrl;
        ctrl.set_timeout_ms(3000);
        stub.Echo(&ctrl, &req, &resp, nullptr);
        verify_echo_ok(ctrl, resp, req.payload());
    }
    assert(services[0]->total_echo() == 30);
    assert(services[1]->total_echo() == 10);
    assert(services[2]->total_echo() == 10);

    channel.shutdown();
    std::cout << "[PASS] BalancedRpcChannel SmoothWeightedRoundRobin (3:1:1)\n";
}

// ---------------------------------------------------------------------------
// 3c. BalancedRpcChannel: P2CLoadBalancer (live EWMA + inflight feedback)
// ---------------------------------------------------------------------------
void test_balanced_p2c() {
    auto slow_svc = std::make_unique<TestKvService>("slow", 20);
    auto fast_svc1 = std::make_unique<TestKvService>("fast1", 0);
    auto fast_svc2 = std::make_unique<TestKvService>("fast2", 0);
    std::vector<std::unique_ptr<ServerInstance>> servers;
    servers.push_back(std::make_unique<ServerInstance>(slow_svc.get(), make_server_opts()));
    servers.push_back(std::make_unique<ServerInstance>(fast_svc1.get(), make_server_opts()));
    servers.push_back(std::make_unique<ServerInstance>(fast_svc2.get(), make_server_opts()));

    std::vector<EndpointConfig> endpoints = {
        {"slow", "127.0.0.1", servers[0]->port(), 1, true},
        {"fast1", "127.0.0.1", servers[1]->port(), 1, true},
        {"fast2", "127.0.0.1", servers[2]->port(), 1, true},
    };

    BalancedChannelOptions bopts;
    bopts.pool_opts = make_pool_opts();
    auto lb = std::make_shared<P2CLoadBalancer>();
    BalancedRpcChannel channel(lb, endpoints, bopts);
    KvService_Stub stub(&channel);

    // Warm-up lets EWMA learn the slow backend's latency.
    for (int i = 0; i < 10; ++i) {
        EchoRequest req;
        req.set_payload("p2c_warm_" + std::to_string(i));
        EchoResponse resp;
        NanoRpcController ctrl;
        ctrl.set_timeout_ms(3000);
        stub.Echo(&ctrl, &req, &resp, nullptr);
        verify_echo_ok(ctrl, resp, req.payload());
    }

    const uint64_t slow_before = slow_svc->total_echo();
    const uint64_t fast_before = fast_svc1->total_echo() + fast_svc2->total_echo();

    constexpr int kRequests = 100;
    for (int i = 0; i < kRequests; ++i) {
        EchoRequest req;
        req.set_payload("p2c_" + std::to_string(i));
        EchoResponse resp;
        NanoRpcController ctrl;
        ctrl.set_timeout_ms(3000);
        stub.Echo(&ctrl, &req, &resp, nullptr);
        verify_echo_ok(ctrl, resp, req.payload());
    }

    const uint64_t slow_delta = slow_svc->total_echo() - slow_before;
    const uint64_t fast_delta =
        (fast_svc1->total_echo() + fast_svc2->total_echo()) - fast_before;
    assert(slow_delta + fast_delta == static_cast<uint64_t>(kRequests));
    assert(slow_delta <= 10);
    assert(fast_delta >= 90);

    channel.shutdown();
    std::cout << "[PASS] BalancedRpcChannel P2C (slow=" << slow_delta
              << ", fast=" << fast_delta << ")\n";
}

// ---------------------------------------------------------------------------
// 3d. Passive health ejection, failover, cooldown recovery & update_endpoints
// ---------------------------------------------------------------------------
void test_balanced_failover_ejection_and_recovery() {
    std::vector<std::unique_ptr<TestKvService>> services;
    std::vector<std::unique_ptr<ServerInstance>> servers;
    for (int i = 0; i < 3; ++i) {
        services.push_back(std::make_unique<TestKvService>("f" + std::to_string(i)));
        servers.push_back(
            std::make_unique<ServerInstance>(services.back().get(), make_server_opts()));
    }
    const uint16_t s1_port = servers[1]->port();

    BalancedChannelOptions bopts;
    bopts.pool_opts = make_pool_opts();
    bopts.pool_opts.connect_timeout_ms = 500;
    bopts.unhealthy_failure_threshold = 2;
    bopts.unhealthy_cooldown_ms = 300;
    bopts.enable_failover = true;

    auto lb = std::make_shared<RoundRobinBalancer>();
    std::vector<EndpointConfig> endpoints = {
        {"f0", "127.0.0.1", servers[0]->port(), 1, true},
        {"f1", "127.0.0.1", s1_port, 1, true},
        {"f2", "127.0.0.1", servers[2]->port(), 1, true},
    };
    BalancedRpcChannel channel(lb, endpoints, bopts);
    KvService_Stub stub(&channel);

    std::shared_ptr<Endpoint> s1_endpoint;
    for (int i = 0; i < 3 && !s1_endpoint; ++i) {
        auto ep = lb->pick();
        if (ep && ep->id == "f1") {
            s1_endpoint = ep;
        }
    }
    assert(s1_endpoint != nullptr);
    assert(s1_endpoint->healthy.load());

    // Kill backend f1.
    servers[1]->stop();
    assert(services[1]->total_echo() == 0);

    for (int i = 0; i < 12; ++i) {
        EchoRequest req;
        req.set_payload("failover_" + std::to_string(i));
        EchoResponse resp;
        NanoRpcController ctrl;
        ctrl.set_timeout_ms(150);
        ctrl.set_max_retries(3);
        ctrl.set_retry_backoff_ms(10);
        ctrl.set_idempotent(true);
        stub.Echo(&ctrl, &req, &resp, nullptr);
        verify_echo_ok(ctrl, resp, req.payload());
    }
    assert(services[1]->total_echo() == 0);
    assert(services[0]->total_echo() + services[2]->total_echo() == 12);
    assert(!s1_endpoint->healthy.load());

    // Traffic skips the ejected backend.
    for (int i = 0; i < 6; ++i) {
        EchoRequest req;
        req.set_payload("post_eject_" + std::to_string(i));
        EchoResponse resp;
        NanoRpcController ctrl;
        ctrl.set_timeout_ms(150);
        ctrl.set_max_retries(3);
        ctrl.set_retry_backoff_ms(10);
        ctrl.set_idempotent(true);
        stub.Echo(&ctrl, &req, &resp, nullptr);
        verify_echo_ok(ctrl, resp, req.payload());
    }
    assert(services[0]->total_echo() + services[2]->total_echo() == 18);

    // Restart backend f1 on the same port and wait past the cooldown window.
    services.push_back(std::make_unique<TestKvService>("f1_restarted"));
    TestKvService* restarted_service = services.back().get();
    servers[1] = std::make_unique<ServerInstance>(
        restarted_service, make_server_opts(s1_port));
    std::this_thread::sleep_for(std::chrono::milliseconds(400));

    for (int i = 0; i < 6; ++i) {
        EchoRequest req;
        req.set_payload("recovered_" + std::to_string(i));
        EchoResponse resp;
        NanoRpcController ctrl;
        ctrl.set_timeout_ms(1500);
        stub.Echo(&ctrl, &req, &resp, nullptr);
        verify_echo_ok(ctrl, resp, req.payload());
    }
    assert(s1_endpoint->healthy.load());
    assert(restarted_service->total_echo() == 2);

    // Dynamic update_endpoints: add a fourth backend and verify even distribution.
    auto fourth_svc = std::make_unique<TestKvService>("f3");
    TestKvService* fourth_ptr = fourth_svc.get();
    auto fourth_server =
        std::make_unique<ServerInstance>(fourth_ptr, make_server_opts());
    services.push_back(std::move(fourth_svc));

    std::vector<EndpointConfig> four_endpoints = {
        {"f0", "127.0.0.1", servers[0]->port(), 1, true},
        {"f1", "127.0.0.1", s1_port, 1, true},
        {"f2", "127.0.0.1", servers[2]->port(), 1, true},
        {"f3", "127.0.0.1", fourth_server->port(), 1, true},
    };
    channel.update_endpoints(four_endpoints);

    const uint64_t base0 = services[0]->total_echo();
    const uint64_t base1 = restarted_service->total_echo();
    const uint64_t base2 = services[2]->total_echo();
    const uint64_t base3 = fourth_ptr->total_echo();

    for (int i = 0; i < 8; ++i) {
        EchoRequest req;
        req.set_payload("dynamic_" + std::to_string(i));
        EchoResponse resp;
        NanoRpcController ctrl;
        ctrl.set_timeout_ms(2000);
        stub.Echo(&ctrl, &req, &resp, nullptr);
        verify_echo_ok(ctrl, resp, req.payload());
    }
    assert(services[0]->total_echo() - base0 == 2);
    assert(restarted_service->total_echo() - base1 == 2);
    assert(services[2]->total_echo() - base2 == 2);
    assert(fourth_ptr->total_echo() - base3 == 2);

    // Remove f1 and f3 dynamically; their old channels must shut down cleanly.
    std::vector<EndpointConfig> two_endpoints = {
        {"f0", "127.0.0.1", servers[0]->port(), 1, true},
        {"f2", "127.0.0.1", servers[2]->port(), 1, true},
    };
    channel.update_endpoints(two_endpoints);
    const uint64_t base0b = services[0]->total_echo();
    const uint64_t base2b = services[2]->total_echo();
    const uint64_t base1b = restarted_service->total_echo();
    const uint64_t base3b = fourth_ptr->total_echo();
    for (int i = 0; i < 6; ++i) {
        EchoRequest req;
        req.set_payload("shrunk_" + std::to_string(i));
        EchoResponse resp;
        NanoRpcController ctrl;
        ctrl.set_timeout_ms(2000);
        stub.Echo(&ctrl, &req, &resp, nullptr);
        verify_echo_ok(ctrl, resp, req.payload());
    }
    assert(services[0]->total_echo() - base0b == 3);
    assert(services[2]->total_echo() - base2b == 3);
    assert(restarted_service->total_echo() - base1b == 0);
    assert(fourth_ptr->total_echo() - base3b == 0);

    channel.shutdown();
    std::cout << "[PASS] BalancedRpcChannel ejection, failover, recovery & update_endpoints\n";
}

// ---------------------------------------------------------------------------
// 3e. Concurrent async load + shutdown stress
// ---------------------------------------------------------------------------
void test_balanced_concurrent_async_shutdown_stress() {
    std::vector<std::unique_ptr<TestKvService>> services;
    std::vector<std::unique_ptr<ServerInstance>> servers;
    for (int i = 0; i < 3; ++i) {
        services.push_back(std::make_unique<TestKvService>("st" + std::to_string(i)));
        servers.push_back(
            std::make_unique<ServerInstance>(services.back().get(), make_server_opts()));
    }

    BalancedChannelOptions bopts;
    bopts.pool_opts = make_pool_opts();
    bopts.unhealthy_failure_threshold = 3;
    bopts.unhealthy_cooldown_ms = 1000;
    bopts.enable_failover = true;

    auto lb = std::make_shared<RoundRobinBalancer>();
    BalancedRpcChannel channel(lb, make_endpoints(servers), bopts);
    KvService_Stub stub(&channel);

    constexpr int kWorkers = 4;
    constexpr int kCallsPerWorker = 80;

    CompletionState state;
    std::vector<std::thread> workers;
    workers.reserve(kWorkers);
    for (int w = 0; w < kWorkers; ++w) {
        workers.emplace_back([&, w] {
            for (int i = 0; i < kCallsPerWorker; ++i) {
                struct StressCall {
                    EchoRequest req;
                    EchoResponse resp;
                    NanoRpcController ctrl;
                };
                auto* sc = new StressCall();
                sc->req.set_payload("stress_" + std::to_string(w) + "_" +
                                    std::to_string(i));
                sc->ctrl.set_timeout_ms(150);
                sc->ctrl.set_max_retries(1);
                sc->ctrl.set_retry_backoff_ms(5);
                sc->ctrl.set_idempotent(true);
                state.reserve();
                stub.Echo(&sc->ctrl, &sc->req, &sc->resp,
                          new SelfDeletingClosure([sc, &state] {
                              const bool failed = sc->ctrl.Failed();
                              delete sc;
                              state.complete(failed);
                          }));
                if ((i % 8) == 0) {
                    std::this_thread::sleep_for(1ms);
                }
            }
        });
    }

    // Wait until the load is visibly flowing, then shut down concurrently.
    {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (std::chrono::steady_clock::now() < deadline) {
            {
                std::lock_guard<std::mutex> lock(state.mtx);
                if (state.completed >= 10) {
                    break;
                }
            }
            std::this_thread::sleep_for(1ms);
        }
    }
    channel.shutdown();

    for (auto& th : workers) {
        th.join();
    }
    assert(state.wait_all(std::chrono::milliseconds(15000)));
    assert(state.completed == kWorkers * kCallsPerWorker);
    assert(state.ok.load() > 0);
    assert(state.ok.load() + state.failed.load() == kWorkers * kCallsPerWorker);

    // Post-shutdown call fails cleanly and shutdown is idempotent.
    EchoRequest req;
    req.set_payload("after_shutdown");
    EchoResponse resp;
    NanoRpcController ctrl;
    ctrl.set_timeout_ms(200);
    stub.Echo(&ctrl, &req, &resp, nullptr);
    assert(ctrl.Failed());
    assert(ctrl.error_code() == ERR_NETWORK);
    channel.shutdown();

    std::cout << "[PASS] BalancedRpcChannel concurrent async load + shutdown (ok="
              << state.ok.load() << ", failed=" << state.failed.load() << ")\n";
}

// ---------------------------------------------------------------------------
// 3f. Multi-node failover (2 of 3 dead) + cancellation + callback shutdown
// ---------------------------------------------------------------------------
void test_balanced_multi_failure_and_cancellation() {
    std::vector<std::unique_ptr<TestKvService>> services;
    std::vector<std::unique_ptr<ServerInstance>> servers;
    for (int i = 0; i < 3; ++i) {
        services.push_back(std::make_unique<TestKvService>("mf" + std::to_string(i)));
        servers.push_back(
            std::make_unique<ServerInstance>(services.back().get(), make_server_opts()));
    }

    BalancedChannelOptions bopts;
    bopts.pool_opts = make_pool_opts();
    bopts.pool_opts.connect_timeout_ms = 300;
    // Keep ejection threshold high so all 3 stay healthy in LB during the first
    // call's 3-attempt failover; avoiding all prior failed endpoints must reach s2.
    bopts.unhealthy_failure_threshold = 10;
    bopts.enable_failover = true;

    auto lb = std::make_shared<RoundRobinBalancer>();
    BalancedRpcChannel channel(lb, make_endpoints(servers), bopts);
    KvService_Stub stub(&channel);

    // Stop BOTH s0 and s1, leaving only s2 alive.
    servers[0]->stop();
    servers[1]->stop();

    EchoRequest req;
    req.set_payload("two_dead");
    EchoResponse resp;
    NanoRpcController ctrl;
    ctrl.set_timeout_ms(120);
    ctrl.set_max_retries(2);
    ctrl.set_retry_backoff_ms(5);
    ctrl.set_idempotent(true);
    stub.Echo(&ctrl, &req, &resp, nullptr);
    verify_echo_ok(ctrl, resp, "two_dead");
    assert(services[2]->total_echo() == 1);

    // Pre-canceled RPC must fail immediately without hitting any server.
    EchoRequest cancel_req;
    cancel_req.set_payload("canceled");
    EchoResponse cancel_resp;
    NanoRpcController cancel_ctrl;
    cancel_ctrl.StartCancel();
    stub.Echo(&cancel_ctrl, &cancel_req, &cancel_resp, nullptr);
    assert(cancel_ctrl.Failed());
    assert(cancel_ctrl.error_code() == nanorpc::rpc::ERR_INTERNAL);
    assert(services[2]->total_echo() == 1);

    channel.shutdown();
    std::cout << "[PASS] BalancedRpcChannel 2-of-3 dead failover + cancellation\n";
}

// ---------------------------------------------------------------------------
// 3g. Trace & headers preserved across IdempotencyCache replay and failover
// ---------------------------------------------------------------------------
void test_metadata_idempotency_replay_and_balanced_failover() {
    // Part A: IdempotencyCache replay preserves response headers and trace_id.
    {
        RpcServerOptions opts = make_server_opts();
        opts.enable_idempotency_cache = true;
        opts.idempotency_ttl_ms = 30000;
        TestKvService svc("idem-node");
        ServerInstance server(&svc, opts);

        NanoRpcChannel channel("127.0.0.1", server.port(), make_pool_opts());
        KvService_Stub stub(&channel);

        const std::string trace = NanoRpcController::generate_trace_id();
        EchoRequest req;
        req.set_payload("cached_meta");
        req.set_fail_until_attempt(2);  // attempt 1 executes + caches + drops wire response
        EchoResponse resp;
        NanoRpcController ctrl;
        ctrl.set_timeout_ms(60);
        ctrl.set_max_retries(2);
        ctrl.set_retry_backoff_ms(10);
        ctrl.set_idempotent(true);
        ctrl.set_trace_id(trace);
        ctrl.set_request_header("x-tenant", "idem-co");

        stub.Echo(&ctrl, &req, &resp, nullptr);
        verify_echo_ok(ctrl, resp, "cached_meta");
        assert(svc.exec_count("cached_meta") == 1);
        assert(server.server()->idempotency_cache_hits() >= 1);
        assert(ctrl.trace_id() == trace);
        assert(ctrl.get_response_header("x-backend") == "idem-node");
        assert(ctrl.get_response_header("x-echo-tenant") == "idem-co");

        channel.shutdown();
    }

    // Part B: BalancedRpcChannel failover preserves trace_id + request headers
    //         and returns the surviving backend's response headers.
    {
        std::vector<std::unique_ptr<TestKvService>> services;
        std::vector<std::unique_ptr<ServerInstance>> servers;
        for (int i = 0; i < 2; ++i) {
            services.push_back(std::make_unique<TestKvService>("meta-be-" + std::to_string(i)));
            servers.push_back(
                std::make_unique<ServerInstance>(services.back().get(), make_server_opts()));
        }

        BalancedChannelOptions bopts;
        bopts.pool_opts = make_pool_opts();
        bopts.pool_opts.connect_timeout_ms = 300;
        bopts.unhealthy_failure_threshold = 2;
        bopts.enable_failover = true;

        auto lb = std::make_shared<RoundRobinBalancer>();
        BalancedRpcChannel channel(lb, make_endpoints(servers), bopts);
        KvService_Stub stub(&channel);

        servers[0]->stop();

        const std::string trace = NanoRpcController::generate_trace_id();
        EchoRequest req;
        req.set_payload("failover_meta");
        EchoResponse resp;
        NanoRpcController ctrl;
        ctrl.set_timeout_ms(120);
        ctrl.set_max_retries(2);
        ctrl.set_retry_backoff_ms(5);
        ctrl.set_idempotent(true);
        ctrl.set_trace_id(trace);
        ctrl.set_request_header("x-tenant", "failover-co");

        stub.Echo(&ctrl, &req, &resp, nullptr);
        verify_echo_ok(ctrl, resp, "failover_meta");
        assert(ctrl.trace_id() == trace);
        assert(ctrl.get_response_header("x-backend") == "meta-be-1");
        assert(ctrl.get_response_header("x-echo-tenant") == "failover-co");

        channel.shutdown();
    }

    std::cout << "[PASS] trace_id & headers preserved across IdempotencyCache replay & BalancedRpcChannel failover\n";
}

}  // namespace

int main() {
    test_server_rate_limiting();
    test_server_idempotency_cache();
    test_balanced_round_robin();
    test_balanced_smooth_weighted_round_robin();
    test_balanced_p2c();
    test_balanced_failover_ejection_and_recovery();
    test_balanced_concurrent_async_shutdown_stress();
    test_balanced_multi_failure_and_cancellation();
    test_metadata_idempotency_replay_and_balanced_failover();
    std::cout << "test_rpc_e2e_reliability: ALL TESTS PASSED\n";
    return 0;
}

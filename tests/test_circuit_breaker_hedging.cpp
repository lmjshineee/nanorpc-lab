#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "kv_service.pb.h"
#include "nanorpc/net/event_loop.hpp"
#include "nanorpc/rpc/balanced_rpc_channel.hpp"
#include "nanorpc/rpc/circuit_breaker.hpp"
#include "nanorpc/rpc/conn_pool.hpp"
#include "nanorpc/rpc/frame_codec.hpp"
#include "nanorpc/rpc/interceptor.hpp"
#include "nanorpc/rpc/load_balancer.hpp"
#include "nanorpc/rpc/rpc_channel.hpp"
#include "nanorpc/rpc/rpc_context.hpp"
#include "nanorpc/rpc/rpc_controller.hpp"
#include "nanorpc/rpc/rpc_server.hpp"
#include "rpc_meta.pb.h"

using namespace std::chrono_literals;

using nanorpc::example::EchoRequest;
using nanorpc::example::EchoResponse;
using nanorpc::example::KvService;
using nanorpc::example::KvService_Stub;
using nanorpc::net::EventLoop;
using nanorpc::rpc::BalancedChannelOptions;
using nanorpc::rpc::BalancedRpcChannel;
using nanorpc::rpc::CircuitBreaker;
using nanorpc::rpc::CircuitBreakerOptions;
using nanorpc::rpc::CircuitState;
using nanorpc::rpc::ClientInterceptorContext;
using nanorpc::rpc::ClientNext;
using nanorpc::rpc::ConnPoolOptions;
using nanorpc::rpc::EndpointConfig;
using nanorpc::rpc::ERR_BAD_REQUEST;
using nanorpc::rpc::ERR_DEADLINE_EXCEEDED;
using nanorpc::rpc::ERR_INTERNAL;
using nanorpc::rpc::ERR_NETWORK;
using nanorpc::rpc::ERR_OK;
using nanorpc::rpc::FrameCodec;
using nanorpc::rpc::NanoRpcChannel;
using nanorpc::rpc::NanoRpcController;
using nanorpc::rpc::RoundRobinBalancer;
using nanorpc::rpc::RpcServer;
using nanorpc::rpc::RpcServerOptions;
using nanorpc::rpc::deadline_after_ms;
using nanorpc::rpc::make_client_interceptor;

namespace {

class LambdaClosure final : public google::protobuf::Closure {
public:
    explicit LambdaClosure(std::function<void()> fn) : fn_(std::move(fn)) {}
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

struct SignalLatch {
    std::mutex mtx;
    std::condition_variable cv;
    bool ready{false};

    void signal() {
        std::lock_guard<std::mutex> lock(mtx);
        ready = true;
        cv.notify_all();
    }

    void wait() {
        std::unique_lock<std::mutex> lock(mtx);
        cv.wait(lock, [this] { return ready; });
    }

    template <typename Rep, typename Period>
    bool wait_for(std::chrono::duration<Rep, Period> dur) {
        std::unique_lock<std::mutex> lock(mtx);
        return cv.wait_for(lock, dur, [this] { return ready; });
    }
};

struct TestServerHandle {
    std::unique_ptr<EventLoop> loop;
    std::unique_ptr<RpcServer> server;
    std::thread thread;
    uint16_t port{0};

    void stop() {
        if (loop) {
            loop->quit();
        }
        if (thread.joinable()) {
            thread.join();
        }
        server.reset();
        loop.reset();
    }

    ~TestServerHandle() { stop(); }
};

std::unique_ptr<TestServerHandle> start_server(google::protobuf::Service* service,
                                               RpcServerOptions opts = {}) {
    auto handle = std::make_unique<TestServerHandle>();
    auto ready = std::make_shared<SignalLatch>();
    TestServerHandle* h = handle.get();

    handle->thread = std::thread([h, service, opts = std::move(opts), ready]() mutable {
        h->loop = std::make_unique<EventLoop>();
        opts.listen_ip = "127.0.0.1";
        opts.listen_port = 0;
        h->server = std::make_unique<RpcServer>(h->loop.get(), opts);
        h->server->register_service(service);
        h->server->start();
        h->port = h->server->port();
        ready->signal();
        h->loop->loop();
    });

    ready->wait();
    assert(handle->port > 0);
    return handle;
}

class ConfigurableEchoService final : public KvService {
public:
    explicit ConfigurableEchoService(std::string name, uint32_t default_delay_ms = 0)
        : name_(std::move(name)), default_delay_ms_(default_delay_ms) {}

    void set_fail_internal(bool v) noexcept {
        fail_internal_.store(v, std::memory_order_release);
    }
    void set_default_delay_ms(uint32_t ms) noexcept {
        default_delay_ms_.store(ms, std::memory_order_release);
    }
    void set_oversized_resp_header(bool v) noexcept {
        oversized_resp_header_.store(v, std::memory_order_release);
    }
    int total_calls() const noexcept {
        return total_calls_.load(std::memory_order_relaxed);
    }

    void Echo(google::protobuf::RpcController* controller,
              const EchoRequest* request,
              EchoResponse* response,
              google::protobuf::Closure* done) override {
        auto* nano_ctrl = dynamic_cast<NanoRpcController*>(controller);
        total_calls_.fetch_add(1, std::memory_order_relaxed);

        const uint32_t delay =
            request->simulated_delay_ms() > 0
                ? request->simulated_delay_ms()
                : default_delay_ms_.load(std::memory_order_acquire);
        if (delay > 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(delay));
        }

        if (nano_ctrl) {
            if (auto bad = nano_ctrl->get_request_header("x-bad-req"); bad && *bad == "1") {
                nano_ctrl->set_error(ERR_BAD_REQUEST, "client error");
                if (done) done->Run();
                return;
            }
            if (fail_internal_.load(std::memory_order_acquire)) {
                nano_ctrl->set_error(ERR_INTERNAL, name_ + " injected failure");
                if (done) done->Run();
                return;
            }
            nano_ctrl->set_response_header("x-svc", name_);
            if (oversized_resp_header_.load(std::memory_order_acquire)) {
                nano_ctrl->set_response_header(
                    "x-huge", std::string(FrameCodec::kMaxMetaSize + 1024, 'A'));
            }
        }

        response->set_payload(name_ + ":" + request->payload());
        if (done) {
            done->Run();
        }
    }

private:
    std::string name_;
    std::atomic<uint32_t> default_delay_ms_{0};
    std::atomic<bool> fail_internal_{false};
    std::atomic<bool> oversized_resp_header_{false};
    std::atomic<int> total_calls_{0};
};

// ---------------------------------------------------------------------------
// 1. CircuitBreaker unit test: sliding window, slow calls, HalfOpen probes
// ---------------------------------------------------------------------------
void test_circuit_breaker_state_machine() {
    CircuitBreakerOptions opts;
    opts.enabled = true;
    opts.window_ms = 1000;
    opts.min_request_volume = 6;
    opts.failure_rate_threshold = 0.5;
    opts.slow_call_threshold_ms = 50;
    opts.slow_call_rate_threshold = 0.5;
    opts.open_duration_ms = 500;
    opts.half_open_max_probes = 2;
    opts.half_open_success_threshold = 2;

    CircuitBreaker cb(opts);
    const auto t0 = CircuitBreaker::Clock::now();

    // Below min_request_volume (5 failures < 6): must remain Closed.
    for (int i = 0; i < 5; ++i) {
        uint64_t ep = 0;
        assert(cb.allow_request(&ep, t0));
        assert(ep == 0);
        assert(cb.record_result(false, 1000, ep, t0) == CircuitState::kClosed);
    }

    // 6th failure meets min_request_volume with 100% failure rate -> trips Open!
    assert(cb.record_result(false, 1000, 0, t0) == CircuitState::kOpen);
    auto m = cb.snapshot(t0);
    assert(m.state == CircuitState::kOpen);
    assert(m.open_transitions == 1);

    // Rejects requests during open_duration_ms.
    uint64_t rejected_ep = 99;
    assert(!cb.allow_request(&rejected_ep, t0 + 200ms));
    assert(rejected_ep == 0);
    assert(!cb.is_open_expired(t0 + 200ms));
    assert(cb.snapshot(t0 + 200ms).rejected_requests == 1);

    // Cooldown expires -> Open transitions to HalfOpen on first probe!
    const auto t_half = t0 + 550ms;
    assert(cb.is_open_expired(t_half));
    uint64_t p1 = 0, p2 = 0, p3 = 0;
    assert(cb.allow_request(&p1, t_half));
    assert(p1 != 0);
    assert(cb.allow_request(&p2, t_half));
    assert(p2 == p1);
    // 3rd concurrent probe exceeds half_open_max_probes=2 -> rejected.
    assert(!cb.allow_request(&p3, t_half));
    assert(p3 == 0);

    // Stale pre-open completion (epoch=0) must NOT disturb HalfOpen probe counts!
    assert(cb.record_result(true, 500, /*probe_epoch=*/0, t_half) == CircuitState::kHalfOpen);
    assert(cb.snapshot(t_half).half_open_in_flight == 2);
    assert(cb.snapshot(t_half).half_open_successes == 0);

    // Release one probe slot (e.g. client cancel) -> another probe can enter.
    cb.release_probe(p2);
    assert(cb.snapshot(t_half).half_open_in_flight == 1);
    assert(cb.allow_request(&p3, t_half));
    assert(p3 == p1);

    // Probe failure immediately re-opens the circuit!
    assert(cb.record_result(false, 500, p1, t_half + 10ms) == CircuitState::kOpen);
    assert(cb.snapshot(t_half + 10ms).open_transitions == 2);
    // Stale p3 from old HalfOpen epoch is ignored in Open / next HalfOpen.
    assert(cb.record_result(true, 500, p3, t_half + 20ms) == CircuitState::kOpen);

    // Wait second cooldown -> 2 consecutive fast probe successes close the circuit!
    const auto t_recover = t_half + 550ms;
    uint64_t r1 = 0, r2 = 0;
    assert(cb.allow_request(&r1, t_recover));
    assert(r1 != p1 && r1 != 0);
    assert(cb.allow_request(&r2, t_recover));
    assert(cb.record_result(true, 1000, r1, t_recover) == CircuitState::kHalfOpen);
    assert(cb.record_result(true, 1000, r2, t_recover) == CircuitState::kClosed);

    // Slow-call rate tripping: 3 fast + 3 slow (>=50ms) = 50% slow -> trips Open!
    const auto t_slow = t_recover + 100ms;
    for (int i = 0; i < 3; ++i) {
        assert(cb.record_result(true, 5000, 0, t_slow) == CircuitState::kClosed);
    }
    assert(cb.record_result(true, 60000, 0, t_slow) == CircuitState::kClosed);
    assert(cb.record_result(true, 60000, 0, t_slow) == CircuitState::kClosed);
    assert(cb.record_result(true, 60000, 0, t_slow) == CircuitState::kOpen);

    // Sliding window expiration test on fresh breaker: old failures expire after window_ms.
    cb.reset();
    const auto t_win = t_slow + 100ms;
    for (int i = 0; i < 4; ++i) {
        assert(cb.record_result(false, 1000, 0, t_win) == CircuitState::kClosed);
    }
    // Advance past entire 1000ms window -> old 4 failures slide out, 6 new successes stay Closed.
    const auto t_after_win = t_win + 1200ms;
    for (int i = 0; i < 6; ++i) {
        assert(cb.record_result(true, 1000, 0, t_after_win) == CircuitState::kClosed);
    }
    auto snap = cb.snapshot(t_after_win);
    assert(snap.state == CircuitState::kClosed);
    assert(snap.window_total == 6);
    assert(snap.window_failures == 0);

    std::cout << "[PASS] test_circuit_breaker_state_machine\n";
}

// ---------------------------------------------------------------------------
// 2. BalancedRpcChannel + CircuitBreaker E2E isolation & HalfOpen recovery
// ---------------------------------------------------------------------------
void test_balanced_channel_circuit_breaker_e2e() {
    ConfigurableEchoService flaky_svc("flaky");
    ConfigurableEchoService healthy_svc("healthy");

    RpcServerOptions sopts;
    sopts.io_threads = 1;
    sopts.worker_threads = 2;
    auto srv_flaky = start_server(&flaky_svc, sopts);
    auto srv_healthy = start_server(&healthy_svc, sopts);

    BalancedChannelOptions bopts;
    bopts.pool_opts.pool_size = 2;
    bopts.pool_opts.io_threads = 1;
    bopts.circuit_breaker.enabled = true;
    bopts.circuit_breaker.window_ms = 5000;
    bopts.circuit_breaker.min_request_volume = 4;
    bopts.circuit_breaker.failure_rate_threshold = 0.5;
    bopts.circuit_breaker.open_duration_ms = 200;
    bopts.circuit_breaker.half_open_max_probes = 1;
    bopts.circuit_breaker.half_open_success_threshold = 2;

    BalancedRpcChannel bch(
        std::make_shared<RoundRobinBalancer>(),
        {
            EndpointConfig{"flaky", "127.0.0.1", srv_flaky->port, 1},
            EndpointConfig{"healthy", "127.0.0.1", srv_healthy->port, 1},
        },
        bopts);
    KvService_Stub stub(&bch);

    // Client-side ERR_BAD_REQUEST must NOT trip the circuit breaker.
    for (int i = 0; i < 10; ++i) {
        NanoRpcController ctrl;
        ctrl.set_request_header("x-bad-req", "1");
        EchoRequest req;
        req.set_payload("bad-" + std::to_string(i));
        EchoResponse resp;
        stub.Echo(&ctrl, &req, &resp, nullptr);
        assert(ctrl.Failed());
        assert(ctrl.error_code() == ERR_BAD_REQUEST);
    }
    assert(bch.circuit_state("flaky") == std::optional<CircuitState>(CircuitState::kClosed));
    assert(bch.circuit_state("healthy") == std::optional<CircuitState>(CircuitState::kClosed));

    // Inject backend ERR_INTERNAL on flaky -> must trip flaky to Open.
    flaky_svc.set_fail_internal(true);
    for (int i = 0; i < 10; ++i) {
        NanoRpcController ctrl;
        EchoRequest req;
        req.set_payload("trip-" + std::to_string(i));
        EchoResponse resp;
        stub.Echo(&ctrl, &req, &resp, nullptr);
    }
    assert(bch.circuit_state("flaky") == std::optional<CircuitState>(CircuitState::kOpen));
    assert(bch.circuit_state("healthy") == std::optional<CircuitState>(CircuitState::kClosed));

    // While flaky is Open, all requests route exclusively to healthy.
    const int flaky_calls_while_open = flaky_svc.total_calls();
    for (int i = 0; i < 6; ++i) {
        NanoRpcController ctrl;
        EchoRequest req;
        req.set_payload("isolated-" + std::to_string(i));
        EchoResponse resp;
        stub.Echo(&ctrl, &req, &resp, nullptr);
        assert(!ctrl.Failed());
        assert(ctrl.get_response_header("x-svc") == std::optional<std::string>("healthy"));
    }
    assert(flaky_svc.total_calls() == flaky_calls_while_open);

    // Recover flaky backend and wait past open_duration_ms -> HalfOpen probes close circuit.
    flaky_svc.set_fail_internal(false);
    std::this_thread::sleep_for(240ms);
    for (int i = 0; i < 8; ++i) {
        NanoRpcController ctrl;
        EchoRequest req;
        req.set_payload("recover-" + std::to_string(i));
        EchoResponse resp;
        stub.Echo(&ctrl, &req, &resp, nullptr);
        assert(!ctrl.Failed());
    }
    assert(bch.circuit_state("flaky") == std::optional<CircuitState>(CircuitState::kClosed));
    assert(flaky_svc.total_calls() > flaky_calls_while_open);

    bch.shutdown();
    std::cout << "[PASS] test_balanced_channel_circuit_breaker_e2e\n";
}

// ---------------------------------------------------------------------------
// 3. Hedged / Backup Requests: tail-latency cut, loser cancel, concurrent stress
// ---------------------------------------------------------------------------
void test_hedged_requests_tail_latency() {
    ConfigurableEchoService slow_svc("slow", /*default_delay_ms=*/600);
    ConfigurableEchoService fast_svc("fast", /*default_delay_ms=*/5);

    RpcServerOptions sopts;
    sopts.io_threads = 1;
    sopts.worker_threads = 4;
    auto srv_slow = start_server(&slow_svc, sopts);
    auto srv_fast = start_server(&fast_svc, sopts);

    BalancedChannelOptions bopts;
    bopts.pool_opts.pool_size = 2;
    bopts.pool_opts.io_threads = 1;
    bopts.hedge_budget_max_tokens = 20.0;
    bopts.hedge_budget_ratio = 0.5;
    bopts.max_hedged_attempts = 1;

    BalancedRpcChannel bch(
        std::make_shared<RoundRobinBalancer>(),
        {
            EndpointConfig{"slow", "127.0.0.1", srv_slow->port, 1},
            EndpointConfig{"fast", "127.0.0.1", srv_fast->port, 1},
        },
        bopts);
    KvService_Stub stub(&bch);

    // Call 1 (RoundRobin starts on "slow"): hedge fires at 50ms on "fast" and wins!
    {
        NanoRpcController ctrl;
        ctrl.set_timeout_ms(2000);
        ctrl.set_idempotent(true);
        ctrl.set_backup_request_ms(50);
        EchoRequest req;
        req.set_payload("hedge-me");
        EchoResponse resp;

        const auto t0 = std::chrono::steady_clock::now();
        stub.Echo(&ctrl, &req, &resp, nullptr);
        const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                    std::chrono::steady_clock::now() - t0)
                                    .count();

        assert(!ctrl.Failed());
        assert(resp.payload() == "fast:hedge-me");
        assert(ctrl.get_response_header("x-svc") == std::optional<std::string>("fast"));
        assert(elapsed_ms < 400);
        assert(bch.hedged_requests_sent() >= 1);
        assert(bch.hedged_requests_won() >= 1);
    }

    // Non-idempotent calls must NEVER fire backup requests even when hitting "slow".
    {
        const uint64_t hedges_before = bch.hedged_requests_sent();
        bool hit_slow = false;
        for (int i = 0; i < 2; ++i) {
            NanoRpcController non_idem;
            non_idem.set_timeout_ms(2000);
            non_idem.set_idempotent(false);
            non_idem.set_backup_request_ms(40);
            EchoRequest req2;
            req2.set_payload("no-hedge-non-idem-" + std::to_string(i));
            EchoResponse resp2;
            stub.Echo(&non_idem, &req2, &resp2, nullptr);
            assert(!non_idem.Failed());
            if (resp2.payload() == "slow:no-hedge-non-idem-" + std::to_string(i)) {
                hit_slow = true;
            }
        }
        assert(hit_slow);
        assert(bch.hedged_requests_sent() == hedges_before);
    }

    // Concurrent hedged stress (8 threads) to validate scratch_response & loser cancellation under TSan/ASan.
    {
        std::vector<std::thread> workers;
        for (int t = 0; t < 8; ++t) {
            workers.emplace_back([&, t] {
                NanoRpcController ctrl;
                ctrl.set_timeout_ms(2000);
                ctrl.set_idempotent(true);
                ctrl.set_backup_request_ms(40);
                EchoRequest req;
                req.set_payload("concurrent-" + std::to_string(t));
                EchoResponse resp;
                stub.Echo(&ctrl, &req, &resp, nullptr);
                assert(!ctrl.Failed());
                assert(resp.payload() == "fast:concurrent-" + std::to_string(t));
            });
        }
        for (auto& w : workers) {
            w.join();
        }
    }

    bch.shutdown();
    std::cout << "[PASS] test_hedged_requests_tail_latency\n";
}

// ---------------------------------------------------------------------------
// 4. Anti-storm hedge token bucket throttling + cancel/deadline with active hedges
// ---------------------------------------------------------------------------
void test_hedged_budget_cancel_and_deadline() {
    ConfigurableEchoService slow1("slow1", /*default_delay_ms=*/200);
    ConfigurableEchoService slow2("slow2", /*default_delay_ms=*/200);

    RpcServerOptions sopts;
    sopts.io_threads = 1;
    sopts.worker_threads = 4;
    auto srv1 = start_server(&slow1, sopts);
    auto srv2 = start_server(&slow2, sopts);

    // 4a: Anti-storm token bucket caps hedges at 2 when ratio=0.0, max_tokens=2.0.
    {
        BalancedChannelOptions bopts;
        bopts.pool_opts.pool_size = 2;
        bopts.pool_opts.io_threads = 1;
        bopts.hedge_budget_max_tokens = 2.0;
        bopts.hedge_budget_ratio = 0.0;
        bopts.max_hedged_attempts = 1;

        BalancedRpcChannel bch(
            std::make_shared<RoundRobinBalancer>(),
            {
                EndpointConfig{"s1", "127.0.0.1", srv1->port, 1},
                EndpointConfig{"s2", "127.0.0.1", srv2->port, 1},
            },
            bopts);
        KvService_Stub stub(&bch);

        for (int i = 0; i < 4; ++i) {
            NanoRpcController ctrl;
            ctrl.set_timeout_ms(1000);
            ctrl.set_idempotent(true);
            ctrl.set_backup_request_ms(40);
            EchoRequest req;
            req.set_payload("budget-" + std::to_string(i));
            EchoResponse resp;
            stub.Echo(&ctrl, &req, &resp, nullptr);
            assert(!ctrl.Failed());
        }
        assert(bch.hedged_requests_sent() == 2);
        assert(bch.hedged_requests_throttled() == 2);
        bch.shutdown();
    }

    // 4b: Active StartCancel() & deadline expiry while BOTH primary and hedge legs are in flight.
    {
        slow1.set_default_delay_ms(2000);
        slow2.set_default_delay_ms(2000);

        BalancedChannelOptions bopts;
        bopts.pool_opts.pool_size = 2;
        bopts.pool_opts.io_threads = 1;
        bopts.hedge_budget_max_tokens = 10.0;
        bopts.max_hedged_attempts = 1;

        BalancedRpcChannel bch(
            std::make_shared<RoundRobinBalancer>(),
            {
                EndpointConfig{"s1", "127.0.0.1", srv1->port, 1},
                EndpointConfig{"s2", "127.0.0.1", srv2->port, 1},
            },
            bopts);
        KvService_Stub stub(&bch);

        // Active cancel after hedge leg is already launched.
        {
            NanoRpcController ctrl;
            ctrl.set_timeout_ms(5000);
            ctrl.set_idempotent(true);
            ctrl.set_backup_request_ms(40);
            EchoRequest req;
            req.set_payload("cancel-hedged");
            EchoResponse resp;

            std::thread canceler([&] {
                std::this_thread::sleep_for(120ms);
                ctrl.StartCancel();
            });
            const auto t0 = std::chrono::steady_clock::now();
            stub.Echo(&ctrl, &req, &resp, nullptr);
            const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                        std::chrono::steady_clock::now() - t0)
                                        .count();
            canceler.join();

            assert(ctrl.Failed());
            assert(ctrl.IsCanceled());
            assert(ctrl.error_code() == ERR_INTERNAL);
            assert(elapsed_ms < 800);
            assert(bch.hedged_requests_sent() >= 1);
        }

        // Deadline expiry while both legs are in flight.
        {
            NanoRpcController ctrl;
            ctrl.set_deadline(deadline_after_ms(140));
            ctrl.set_idempotent(true);
            ctrl.set_backup_request_ms(40);
            EchoRequest req;
            req.set_payload("deadline-hedged");
            EchoResponse resp;

            const auto t0 = std::chrono::steady_clock::now();
            stub.Echo(&ctrl, &req, &resp, nullptr);
            const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                        std::chrono::steady_clock::now() - t0)
                                        .count();

            assert(ctrl.Failed());
            assert(ctrl.error_code() == ERR_DEADLINE_EXCEEDED);
            assert(elapsed_ms < 800);
        }

        bch.shutdown();
    }

    std::cout << "[PASS] test_hedged_budget_cancel_and_deadline\n";
}

// ---------------------------------------------------------------------------
// 5. Codex P2 regression tests (PR #4 & PR #5 findings)
// ---------------------------------------------------------------------------
void test_codex_p2_regressions() {
    ConfigurableEchoService svc("p2-svc");
    RpcServerOptions sopts;
    sopts.io_threads = 1;
    sopts.worker_threads = 2;
    sopts.enable_idempotency_cache = true;
    auto srv = start_server(&svc, sopts);

    // 5a (PR #5 P2): Client interceptor throwing before next() must convert to ERR_INTERNAL
    // and invoke done->Run() for both sync and async calls on NanoRpcChannel & BalancedRpcChannel.
    auto throwing_ic = make_client_interceptor(
        [](ClientInterceptorContext&, google::protobuf::Closure*, const ClientNext&) {
            throw std::runtime_error("client ic boom");
        });

    auto verify_client_ic_exception = [&](google::protobuf::RpcChannel& ch) {
        KvService_Stub stub(&ch);
        // Sync
        {
            NanoRpcController ctrl;
            EchoRequest req;
            req.set_payload("sync-throw");
            EchoResponse resp;
            stub.Echo(&ctrl, &req, &resp, nullptr);
            assert(ctrl.Failed());
            assert(ctrl.error_code() == ERR_INTERNAL);
            assert(ctrl.ErrorText().find("client ic boom") != std::string::npos);
        }
        // Async
        {
            NanoRpcController ctrl;
            EchoRequest req;
            req.set_payload("async-throw");
            EchoResponse resp;
            auto done = std::make_shared<SignalLatch>();
            stub.Echo(&ctrl, &req, &resp, new LambdaClosure([done] { done->signal(); }));
            assert(done->wait_for(2s));
            assert(ctrl.Failed());
            assert(ctrl.error_code() == ERR_INTERNAL);
            assert(ctrl.ErrorText().find("client ic boom") != std::string::npos);
        }
    };

    {
        ConnPoolOptions popts;
        popts.pool_size = 1;
        popts.io_threads = 1;
        NanoRpcChannel ch("127.0.0.1", srv->port, popts);
        ch.add_interceptor(throwing_ic);
        verify_client_ic_exception(ch);
        ch.shutdown();
    }
    {
        BalancedChannelOptions bopts;
        bopts.pool_opts.pool_size = 1;
        bopts.pool_opts.io_threads = 1;
        BalancedRpcChannel bch(
            std::make_shared<RoundRobinBalancer>(),
            {EndpointConfig{"n1", "127.0.0.1", srv->port, 1}},
            bopts);
        bch.add_interceptor(throwing_ic);
        verify_client_ic_exception(bch);
        bch.shutdown();
    }

    // 5b (PR #4 P2 #3): Re-entrant NanoRpcChannel::shutdown() inside completion callback
    // during shutdown() must never deadlock.
    {
        ConnPoolOptions popts;
        popts.pool_size = 1;
        popts.io_threads = 1;
        NanoRpcChannel ch("127.0.0.1", srv->port, popts);
        KvService_Stub stub(&ch);

        // Warm connection.
        {
            NanoRpcController warm;
            EchoRequest req;
            req.set_payload("warm");
            EchoResponse resp;
            stub.Echo(&warm, &req, &resp, nullptr);
            assert(!warm.Failed());
        }

        NanoRpcController ctrl;
        ctrl.set_timeout_ms(5000);
        EchoRequest req;
        req.set_payload("shutdown-reenter");
        req.set_simulated_delay_ms(1500);
        EchoResponse resp;

        auto cb_done = std::make_shared<SignalLatch>();
        stub.Echo(&ctrl, &req, &resp, new LambdaClosure([&ch, cb_done] {
            ch.shutdown();  // Re-entrant shutdown from inside shutdown()'s fail_call callback!
            cb_done->signal();
        }));
        std::this_thread::sleep_for(50ms);
        ch.shutdown();
        assert(cb_done->wait_for(2s));
        assert(ctrl.Failed());
        assert(ctrl.error_code() == ERR_NETWORK);
    }

    // 5c (PR #4 P2 #2): Oversized response metadata must NOT be stored as unencodable
    // entry in IdempotencyCache, and connection remains healthy afterward.
    {
        ConnPoolOptions popts;
        popts.pool_size = 1;
        popts.io_threads = 1;
        NanoRpcChannel ch("127.0.0.1", srv->port, popts);
        KvService_Stub stub(&ch);

        svc.set_oversized_resp_header(true);
        {
            NanoRpcController ctrl;
            ctrl.set_idempotent(true);
            EchoRequest req;
            req.set_payload("huge-meta");
            EchoResponse resp;
            stub.Echo(&ctrl, &req, &resp, nullptr);
            assert(ctrl.Failed());
            assert(ctrl.error_code() == ERR_INTERNAL);
        }
        assert(srv->server->idempotency_cache_hits() == 0);

        svc.set_oversized_resp_header(false);
        {
            NanoRpcController ctrl;
            ctrl.set_idempotent(true);
            EchoRequest req;
            req.set_payload("normal-after-huge");
            EchoResponse resp;
            stub.Echo(&ctrl, &req, &resp, nullptr);
            assert(!ctrl.Failed());
            assert(resp.payload() == "p2-svc:normal-after-huge");
        }
        ch.shutdown();
    }

    std::cout << "[PASS] test_codex_p2_regressions\n";
}

}  // namespace

int main() {
    test_circuit_breaker_state_machine();
    test_balanced_channel_circuit_breaker_e2e();
    test_hedged_requests_tail_latency();
    test_hedged_budget_cancel_and_deadline();
    test_codex_p2_regressions();
    std::cout << "ALL CIRCUIT BREAKER, HEDGING & REGRESSION TESTS PASSED!\n";
    return 0;
}

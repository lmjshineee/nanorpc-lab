#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "kv_service.pb.h"
#include "nanorpc/net/event_loop.hpp"
#include "nanorpc/rpc/balanced_rpc_channel.hpp"
#include "nanorpc/rpc/conn_pool.hpp"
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
using nanorpc::rpc::ClientInterceptorContext;
using nanorpc::rpc::ClientNext;
using nanorpc::rpc::ConnPoolOptions;
using nanorpc::rpc::Deadline;
using nanorpc::rpc::EndpointConfig;
using nanorpc::rpc::ERR_BAD_REQUEST;
using nanorpc::rpc::ERR_DEADLINE_EXCEEDED;
using nanorpc::rpc::ERR_INTERNAL;
using nanorpc::rpc::ERR_OK;
using nanorpc::rpc::NanoRpcChannel;
using nanorpc::rpc::NanoRpcController;
using nanorpc::rpc::RoundRobinBalancer;
using nanorpc::rpc::RpcServer;
using nanorpc::rpc::RpcServerOptions;
using nanorpc::rpc::ScopedDeadline;
using nanorpc::rpc::ServerInterceptorContext;
using nanorpc::rpc::ServerNext;
using nanorpc::rpc::current_deadline;
using nanorpc::rpc::current_remaining_deadline_ms;
using nanorpc::rpc::deadline_after_ms;
using nanorpc::rpc::is_current_deadline_expired;
using nanorpc::rpc::make_client_interceptor;
using nanorpc::rpc::make_server_interceptor;
using nanorpc::rpc::remaining_ms_until;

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

std::unique_ptr<TestServerHandle> start_server(
    google::protobuf::Service* service,
    RpcServerOptions opts = {},
    const std::vector<std::shared_ptr<nanorpc::rpc::ServerInterceptor>>& interceptors = {}) {
    auto handle = std::make_unique<TestServerHandle>();
    std::mutex mtx;
    std::condition_variable cv;
    bool ready = false;

    handle->thread = std::thread([&] {
        handle->loop = std::make_unique<EventLoop>();
        opts.listen_ip = "127.0.0.1";
        opts.listen_port = 0;
        handle->server = std::make_unique<RpcServer>(handle->loop.get(), opts);
        handle->server->register_service(service);
        for (const auto& interceptor : interceptors) {
            handle->server->add_interceptor(interceptor);
        }
        handle->server->start();
        handle->port = handle->server->port();
        {
            std::lock_guard<std::mutex> lock(mtx);
            ready = true;
        }
        cv.notify_one();
        handle->loop->loop();
    });

    std::unique_lock<std::mutex> lock(mtx);
    cv.wait(lock, [&] { return ready; });
    assert(handle->port > 0);
    return handle;
}

class EchoTestService final : public KvService {
public:
    explicit EchoTestService(std::string name) : name_(std::move(name)) {}

    void Echo(google::protobuf::RpcController* controller,
              const EchoRequest* request,
              EchoResponse* response,
              google::protobuf::Closure* done) override {
        auto* nano_ctrl = dynamic_cast<NanoRpcController*>(controller);
        total_calls_.fetch_add(1, std::memory_order_relaxed);
        {
            std::lock_guard<std::mutex> lock(mtx_);
            seen_payloads_.push_back(request->payload());
            if (auto rem = current_remaining_deadline_ms()) {
                last_seen_remaining_ms_ = *rem;
                saw_deadline_ = true;
            } else {
                saw_deadline_ = false;
            }
            if (nano_ctrl) {
                last_req_headers_ = nano_ctrl->request_headers();
            }
        }

        if (request->simulated_delay_ms() > 0) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(request->simulated_delay_ms()));
        }

        response->set_payload(name_ + ":" + request->payload());
        response->set_server_attempt_seen(nano_ctrl ? nano_ctrl->attempts_used() : 0);
        if (nano_ctrl) {
            nano_ctrl->set_response_header("x-svc", name_);
            if (request->fail_until_attempt() > 0 &&
                nano_ctrl->attempts_used() < request->fail_until_attempt()) {
                nano_ctrl->set_drop_response_for_test(true);
                return;
            }
        }
        if (done) {
            done->Run();
        }
    }

    int total_calls() const noexcept {
        return total_calls_.load(std::memory_order_relaxed);
    }

    bool saw_deadline() const {
        std::lock_guard<std::mutex> lock(mtx_);
        return saw_deadline_;
    }

    uint64_t last_seen_remaining_ms() const {
        std::lock_guard<std::mutex> lock(mtx_);
        return last_seen_remaining_ms_;
    }

    std::string last_req_header(const std::string& key) const {
        std::lock_guard<std::mutex> lock(mtx_);
        auto it = last_req_headers_.find(key);
        return it == last_req_headers_.end() ? std::string() : it->second;
    }

private:
    std::string name_;
    std::atomic<int> total_calls_{0};
    mutable std::mutex mtx_;
    std::vector<std::string> seen_payloads_;
    bool saw_deadline_{false};
    uint64_t last_seen_remaining_ms_{0};
    NanoRpcController::HeaderMap last_req_headers_;
};

// Gateway service that sleeps locally (simulated_delay_ms) and forwards to a downstream
// KvService backend via NanoRpcChannel, relying on thread-local ScopedDeadline inheritance.
class GatewayService final : public KvService {
public:
    explicit GatewayService(std::shared_ptr<NanoRpcChannel> downstream)
        : downstream_(std::move(downstream)) {}

    void Echo(google::protobuf::RpcController* controller,
              const EchoRequest* request,
              EchoResponse* response,
              google::protobuf::Closure* done) override {
        auto* in_ctrl = dynamic_cast<NanoRpcController*>(controller);
        // Gateway burns local CPU/sleep time from request->simulated_delay_ms().
        if (request->simulated_delay_ms() > 0) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(request->simulated_delay_ms()));
        }

        // Forward to downstream using a fresh default NanoRpcController (inherits ScopedDeadline
        // and ScopedTraceId automatically).
        KvService_Stub stub(downstream_.get());
        NanoRpcController out_ctrl;
        EchoRequest down_req;
        down_req.set_payload("gw->" + request->payload());
        if (in_ctrl) {
            if (auto down_delay = in_ctrl->get_request_header("x-downstream-delay-ms")) {
                down_req.set_simulated_delay_ms(
                    static_cast<uint32_t>(std::stoul(*down_delay)));
            }
        }
        EchoResponse down_resp;
        stub.Echo(&out_ctrl, &down_req, &down_resp, nullptr);

        if (out_ctrl.Failed()) {
            if (in_ctrl) {
                in_ctrl->set_error(out_ctrl.error_code(),
                                   "downstream failed: " + out_ctrl.ErrorText());
            } else if (controller) {
                controller->SetFailed(out_ctrl.ErrorText());
            }
        } else {
            response->set_payload(down_resp.payload());
            if (in_ctrl) {
                in_ctrl->set_response_header("x-hop", "gateway");
            }
        }
        if (done) {
            done->Run();
        }
    }

private:
    std::shared_ptr<NanoRpcChannel> downstream_;
};

// ---------------------------------------------------------------------------
// 1. ScopedDeadline monotonic tightening & overflow clamping
// ---------------------------------------------------------------------------
void test_scoped_deadline_monotonic_tightening() {
    assert(!current_deadline().has_value());
    assert(!current_remaining_deadline_ms().has_value());
    assert(!is_current_deadline_expired());

    const Deadline now = std::chrono::steady_clock::now();
    const Deadline outer_dl = deadline_after_ms(500, now);
    const Deadline looser_dl = deadline_after_ms(5000, now);
    const Deadline tighter_dl = deadline_after_ms(100, now);

    {
        ScopedDeadline outer(outer_dl);
        assert(current_deadline().has_value());
        assert(*current_deadline() == outer_dl);
        assert(current_remaining_deadline_ms().has_value());
        assert(*current_remaining_deadline_ms() > 0);
        assert(!is_current_deadline_expired());

        {
            // Cannot loosen beyond outer deadline.
            ScopedDeadline looser(looser_dl);
            assert(*current_deadline() == outer_dl);
        }
        assert(*current_deadline() == outer_dl);

        {
            // Can monotonically tighten.
            ScopedDeadline tighter(tighter_dl);
            assert(*current_deadline() == tighter_dl);
        }
        assert(*current_deadline() == outer_dl);
    }

    assert(!current_deadline().has_value());

    // Already-expired deadline returns 0 remaining ms.
    const Deadline past = now - 50ms;
    assert(remaining_ms_until(past, now) == 0);
    {
        ScopedDeadline expired(past);
        assert(is_current_deadline_expired());
        assert(*current_remaining_deadline_ms() == 0);
    }

    // Saturation check (must not overflow steady_clock::time_point::max()).
    const Deadline sat = deadline_after_ms(std::numeric_limits<uint64_t>::max(), now);
    assert(sat > now);

    std::cout << "[PASS] test_scoped_deadline_monotonic_tightening\n";
}

// ---------------------------------------------------------------------------
// 2. NanoRpcController::NotifyOnCancel & Reset semantics
// ---------------------------------------------------------------------------
void test_controller_notify_on_cancel() {
    NanoRpcController ctrl;
    int pre_fired = 0;
    int post_fired = 0;

    ctrl.NotifyOnCancel(new LambdaClosure([&] { ++pre_fired; }));
    assert(pre_fired == 0);
    assert(!ctrl.IsCanceled());

    ctrl.StartCancel();
    assert(ctrl.IsCanceled());
    assert(pre_fired == 1);

    // Registering NotifyOnCancel after StartCancel fires immediately.
    ctrl.NotifyOnCancel(new LambdaClosure([&] { ++post_fired; }));
    assert(post_fired == 1);

    ctrl.set_deadline(deadline_after_ms(1000));
    assert(ctrl.has_deadline());
    assert(ctrl.propagate_deadline());

    ctrl.Reset();
    assert(!ctrl.IsCanceled());
    assert(!ctrl.has_deadline());
    assert(!ctrl.propagate_deadline());

    std::cout << "[PASS] test_controller_notify_on_cancel\n";
}

// ---------------------------------------------------------------------------
// 3. Server interceptor chain: onion order, mutation, short-circuit, exceptions
// ---------------------------------------------------------------------------
void test_server_interceptors() {
    EchoTestService svc("backend");
    std::mutex log_mtx;
    std::vector<std::string> trace_order;
    std::atomic<int> s2_calls{0};

    auto record = [&](const std::string& s) {
        std::lock_guard<std::mutex> lock(log_mtx);
        trace_order.push_back(s);
    };

    // S1: outer interceptor — auth check + header inspection + exception test
    auto s1 = make_server_interceptor([&](ServerInterceptorContext& ctx, const ServerNext& next) {
        record("S1.before");
        assert(ctx.service_name == "KvService");
        assert(ctx.method_name == "Echo");
        assert(!ctx.peer_addr.empty());

        if (auto should_throw = ctx.controller->get_request_header("x-throw");
            should_throw && *should_throw == "1") {
            throw std::runtime_error("interceptor boom");
        }
        auto auth = ctx.controller->get_request_header("x-auth");
        if (!auth || *auth != "secret") {
            ctx.controller->set_response_header("x-auth-err", "missing_or_invalid");
            ctx.controller->set_error(ERR_BAD_REQUEST, "unauthorized");
            record("S1.short_circuit");
            return;
        }
        ctx.controller->set_response_header("x-s1", "ok");
        next();
        record("S1.after");
    });

    // S2: inner interceptor — mutates response payload after next()
    auto s2 = make_server_interceptor([&](ServerInterceptorContext& ctx, const ServerNext& next) {
        s2_calls.fetch_add(1, std::memory_order_relaxed);
        record("S2.before");
        ctx.controller->set_response_header("x-s2", "ok");
        next();
        if (!ctx.controller->Failed()) {
            auto* resp = dynamic_cast<EchoResponse*>(ctx.response);
            if (resp) {
                resp->set_payload(resp->payload() + "+s2");
            }
        }
        record("S2.after");
    });

    RpcServerOptions sopts;
    sopts.io_threads = 2;
    sopts.worker_threads = 2;
    auto srv = start_server(&svc, sopts, {s1, s2});

    ConnPoolOptions popts;
    popts.pool_size = 2;
    popts.io_threads = 1;
    NanoRpcChannel ch("127.0.0.1", srv->port, popts);
    KvService_Stub stub(&ch);

    // Case A: Unauthorized request short-circuits at S1 (S2 and service skipped).
    {
        NanoRpcController ctrl;
        ctrl.set_trace_id("trace-auth-deny");
        EchoRequest req;
        req.set_payload("denied");
        EchoResponse resp;
        stub.Echo(&ctrl, &req, &resp, nullptr);

        assert(ctrl.Failed());
        assert(ctrl.error_code() == ERR_BAD_REQUEST);
        assert(ctrl.ErrorText() == "unauthorized");
        assert(ctrl.trace_id() == "trace-auth-deny");
        assert(ctrl.get_response_header("x-auth-err") == std::optional<std::string>("missing_or_invalid"));
        assert(s2_calls.load() == 0);
        assert(svc.total_calls() == 0);
    }

    // Case B: Authorized request traverses S1 -> S2 -> Service -> S2 -> S1.
    {
        {
            std::lock_guard<std::mutex> lock(log_mtx);
            trace_order.clear();
        }
        NanoRpcController ctrl;
        ctrl.set_request_header("x-auth", "secret");
        EchoRequest req;
        req.set_payload("hello");
        EchoResponse resp;
        stub.Echo(&ctrl, &req, &resp, nullptr);

        assert(!ctrl.Failed());
        assert(resp.payload() == "backend:hello+s2");
        assert(ctrl.get_response_header("x-s1") == std::optional<std::string>("ok"));
        assert(ctrl.get_response_header("x-s2") == std::optional<std::string>("ok"));
        assert(ctrl.get_response_header("x-svc") == std::optional<std::string>("backend"));
        assert(s2_calls.load() == 1);
        assert(svc.total_calls() == 1);

        std::lock_guard<std::mutex> lock(log_mtx);
        assert((trace_order == std::vector<std::string>{"S1.before", "S2.before", "S2.after", "S1.after"}));
    }

    // Case C: Exception thrown in server interceptor is isolated as ERR_INTERNAL.
    {
        NanoRpcController ctrl;
        ctrl.set_request_header("x-throw", "1");
        EchoRequest req;
        req.set_payload("boom");
        EchoResponse resp;
        stub.Echo(&ctrl, &req, &resp, nullptr);

        assert(ctrl.Failed());
        assert(ctrl.error_code() == ERR_INTERNAL);
        assert(ctrl.ErrorText().find("interceptor boom") != std::string::npos);
    }

    // Verify connection remains healthy after interceptor exception.
    {
        NanoRpcController ctrl;
        ctrl.set_request_header("x-auth", "secret");
        EchoRequest req;
        req.set_payload("still-alive");
        EchoResponse resp;
        stub.Echo(&ctrl, &req, &resp, nullptr);
        assert(!ctrl.Failed());
        assert(resp.payload() == "backend:still-alive+s2");
    }

    ch.shutdown();
    std::cout << "[PASS] test_server_interceptors\n";
}

// ---------------------------------------------------------------------------
// 4. Client interceptor chain (sync & async, NanoRpcChannel & BalancedRpcChannel)
// ---------------------------------------------------------------------------
template <typename ChannelT>
void run_client_interceptor_suite(ChannelT& channel, EchoTestService& svc, const std::string& expected_ep_prefix) {
    std::mutex log_mtx;
    std::vector<std::string> events;
    auto record = [&](const std::string& e) {
        std::lock_guard<std::mutex> lock(log_mtx);
        events.push_back(e);
    };

    channel.add_interceptor(make_client_interceptor(
        [&](ClientInterceptorContext& ctx, google::protobuf::Closure* done, const ClientNext& next) {
            record("C1.before");
            assert(ctx.endpoint.find(expected_ep_prefix) != std::string_view::npos);
            if (ctx.controller) {
                ctx.controller->set_request_header("x-c1", "v1");
                if (ctx.controller->trace_id().empty()) {
                    ctx.controller->set_trace_id("trace-from-c1");
                }
            }
            NanoRpcController* ctrl = ctx.controller;
            auto* wrapped = new LambdaClosure([&, ctrl, done] {
                if (ctrl && !ctrl->Failed()) {
                    assert(ctrl->get_response_header("x-svc") == std::optional<std::string>("client-ic-svc"));
                }
                record("C1.after");
                done->Run();
            });
            next(wrapped);
        }));

    channel.add_interceptor(make_client_interceptor(
        [&](ClientInterceptorContext& ctx, google::protobuf::Closure* done, const ClientNext& next) {
            record("C2.before");
            if (ctx.controller) {
                if (auto blk = ctx.controller->get_request_header("x-block");
                    blk && *blk == "1") {
                    ctx.controller->set_error(ERR_BAD_REQUEST, "blocked_by_c2");
                    record("C2.short");
                    done->Run();
                    return;
                }
                ctx.controller->set_request_header("x-c2", "v2");
            }
            auto* wrapped = new LambdaClosure([&, done] {
                record("C2.after");
                done->Run();
            });
            next(wrapped);
        }));

    KvService_Stub stub(&channel);

    // Sync normal call
    {
        {
            std::lock_guard<std::mutex> lock(log_mtx);
            events.clear();
        }
        NanoRpcController ctrl;
        EchoRequest req;
        req.set_payload("sync-msg");
        EchoResponse resp;
        stub.Echo(&ctrl, &req, &resp, nullptr);

        assert(!ctrl.Failed());
        assert(resp.payload() == "client-ic-svc:sync-msg");
        assert(ctrl.trace_id() == "trace-from-c1");
        assert(svc.last_req_header("x-c1") == "v1");
        assert(svc.last_req_header("x-c2") == "v2");
        std::lock_guard<std::mutex> lock(log_mtx);
        assert((events == std::vector<std::string>{"C1.before", "C2.before", "C2.after", "C1.after"}));
    }

    // Async normal call
    {
        {
            std::lock_guard<std::mutex> lock(log_mtx);
            events.clear();
        }
        NanoRpcController ctrl;
        EchoRequest req;
        req.set_payload("async-msg");
        EchoResponse resp;
        std::mutex wm;
        std::condition_variable wcv;
        bool done_flag = false;

        stub.Echo(&ctrl, &req, &resp, new LambdaClosure([&] {
            {
                std::lock_guard<std::mutex> lock(wm);
                done_flag = true;
            }
            wcv.notify_one();
        }));
        {
            std::unique_lock<std::mutex> lock(wm);
            assert(wcv.wait_for(lock, 3s, [&] { return done_flag; }));
        }
        assert(!ctrl.Failed());
        assert(resp.payload() == "client-ic-svc:async-msg");
        std::lock_guard<std::mutex> lock(log_mtx);
        assert((events == std::vector<std::string>{"C1.before", "C2.before", "C2.after", "C1.after"}));
    }

    // Short-circuit call (must NOT hit network)
    {
        const int before_calls = svc.total_calls();
        {
            std::lock_guard<std::mutex> lock(log_mtx);
            events.clear();
        }
        NanoRpcController ctrl;
        ctrl.set_request_header("x-block", "1");
        EchoRequest req;
        req.set_payload("never-sent");
        EchoResponse resp;
        stub.Echo(&ctrl, &req, &resp, nullptr);

        assert(ctrl.Failed());
        assert(ctrl.error_code() == ERR_BAD_REQUEST);
        assert(ctrl.ErrorText() == "blocked_by_c2");
        assert(svc.total_calls() == before_calls);
        std::lock_guard<std::mutex> lock(log_mtx);
        assert((events == std::vector<std::string>{"C1.before", "C2.before", "C2.short", "C1.after"}));
    }
}

void test_client_interceptors() {
    EchoTestService svc("client-ic-svc");
    RpcServerOptions sopts;
    sopts.io_threads = 2;
    sopts.worker_threads = 2;
    auto srv = start_server(&svc, sopts);

    {
        ConnPoolOptions popts;
        popts.pool_size = 2;
        popts.io_threads = 1;
        NanoRpcChannel ch("127.0.0.1", srv->port, popts);
        run_client_interceptor_suite(ch, svc, "127.0.0.1:");
        ch.shutdown();
    }
    {
        BalancedChannelOptions bopts;
        bopts.pool_opts.pool_size = 2;
        bopts.pool_opts.io_threads = 1;
        BalancedRpcChannel bch(
            std::make_shared<RoundRobinBalancer>(),
            {EndpointConfig{"n1", "127.0.0.1", srv->port, 1}},
            bopts);
        run_client_interceptor_suite(bch, svc, "balanced");
        bch.shutdown();
    }

    std::cout << "[PASS] test_client_interceptors\n";
}

// ---------------------------------------------------------------------------
// 5. Multi-hop deadline propagation (Client -> Gateway A -> Backend B)
// ---------------------------------------------------------------------------
void test_multihop_deadline_propagation() {
    EchoTestService backend_svc("hopB");
    RpcServerOptions b_sopts;
    b_sopts.io_threads = 1;
    b_sopts.worker_threads = 2;
    auto backend_srv = start_server(&backend_svc, b_sopts);

    ConnPoolOptions gw_pool_opts;
    gw_pool_opts.pool_size = 2;
    gw_pool_opts.io_threads = 1;
    auto gw_to_backend = std::make_shared<NanoRpcChannel>("127.0.0.1", backend_srv->port, gw_pool_opts);

    GatewayService gw_svc(gw_to_backend);
    RpcServerOptions gw_sopts;
    gw_sopts.io_threads = 1;
    gw_sopts.worker_threads = 2;
    auto gw_srv = start_server(&gw_svc, gw_sopts);

    NanoRpcChannel client_ch("127.0.0.1", gw_srv->port, gw_pool_opts);
    KvService_Stub stub(&client_ch);

    // Subcase A: 2000ms explicit deadline (> default 1000ms timeout_ms) must propagate intact
    // across Gateway A -> Backend B without getting chopped to 1000ms.
    {
        NanoRpcController ctrl;
        ctrl.set_deadline(deadline_after_ms(2000));
        EchoRequest req;
        req.set_payload("two-hop-ok");
        req.set_simulated_delay_ms(40);
        EchoResponse resp;
        stub.Echo(&ctrl, &req, &resp, nullptr);

        assert(!ctrl.Failed());
        assert(resp.payload() == "hopB:gw->two-hop-ok");
        assert(ctrl.get_response_header("x-hop") == std::optional<std::string>("gateway"));
        assert(backend_svc.saw_deadline());
        assert(backend_svc.last_seen_remaining_ms() > 1100);
        assert(backend_svc.last_seen_remaining_ms() <= 2000);
    }

    // Subcase B: Gateway A burns the entire 120ms budget before calling Backend B ->
    // Gateway A's outbound channel short-circuits immediately; Backend B is never called!
    {
        const int backend_calls_before = backend_svc.total_calls();
        NanoRpcController ctrl;
        ctrl.set_timeout_ms(120);
        ctrl.set_propagate_deadline(true);
        EchoRequest req;
        req.set_payload("burn-in-gw");
        req.set_simulated_delay_ms(180);
        EchoResponse resp;
        const auto t0 = std::chrono::steady_clock::now();
        stub.Echo(&ctrl, &req, &resp, nullptr);
        const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                    std::chrono::steady_clock::now() - t0)
                                    .count();

        assert(ctrl.Failed());
        assert(ctrl.error_code() == ERR_DEADLINE_EXCEEDED);
        assert(elapsed_ms < 600);
        // Wait briefly for gateway's sleep to complete and verify backend was never touched.
        std::this_thread::sleep_for(120ms);
        assert(backend_svc.total_calls() == backend_calls_before);
    }

    // Subcase C: Gateway A burns 60ms of a 220ms budget, Backend B takes 300ms ->
    // Deadline expires across hops and Backend B records deadline_exceeded_requests.
    {
        const uint64_t backend_dl_before = backend_srv->server->deadline_exceeded_requests();
        NanoRpcController ctrl;
        ctrl.set_deadline(deadline_after_ms(220));
        ctrl.set_request_header("x-downstream-delay-ms", "300");
        EchoRequest req;
        req.set_payload("slow-backend");
        req.set_simulated_delay_ms(60);
        EchoResponse resp;
        const auto t0 = std::chrono::steady_clock::now();
        stub.Echo(&ctrl, &req, &resp, nullptr);
        const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                    std::chrono::steady_clock::now() - t0)
                                    .count();

        assert(ctrl.Failed());
        assert(ctrl.error_code() == ERR_DEADLINE_EXCEEDED);
        assert(elapsed_ms < 600);

        // Wait for slow backend handler to finish and observe post-handler deadline expiry.
        for (int i = 0; i < 40 &&
                        backend_srv->server->deadline_exceeded_requests() == backend_dl_before;
             ++i) {
            std::this_thread::sleep_for(20ms);
        }
        assert(backend_srv->server->deadline_exceeded_requests() > backend_dl_before);
    }

    client_ch.shutdown();
    gw_srv->stop();
    gw_to_backend->shutdown();
    backend_srv->stop();
    std::cout << "[PASS] test_multihop_deadline_propagation\n";
}

// ---------------------------------------------------------------------------
// 6. Server worker-queue wait expiry short-circuit & non-cacheable deadline errors
// ---------------------------------------------------------------------------
void test_server_queue_wait_deadline_short_circuit() {
    EchoTestService svc("single-worker");
    RpcServerOptions sopts;
    sopts.io_threads = 1;
    sopts.worker_threads = 1;  // Deliberately serialize requests to force queue wait.
    sopts.enable_idempotency_cache = true;
    auto srv = start_server(&svc, sopts);

    ConnPoolOptions popts;
    popts.pool_size = 1;
    popts.io_threads = 1;
    NanoRpcChannel ch("127.0.0.1", srv->port, popts);
    KvService_Stub stub(&ch);

    // Warm up connection first.
    {
        NanoRpcController warm_ctrl;
        EchoRequest warm_req;
        warm_req.set_payload("warmup");
        EchoResponse warm_resp;
        stub.Echo(&warm_ctrl, &warm_req, &warm_resp, nullptr);
        assert(!warm_ctrl.Failed());
    }
    const int calls_after_warmup = svc.total_calls();

    // Launch req #1 that occupies the single worker for 280ms.
    NanoRpcController c1;
    c1.set_timeout_ms(2000);
    EchoRequest r1;
    r1.set_payload("blocker");
    r1.set_simulated_delay_ms(280);
    EchoResponse resp1;
    std::mutex m1;
    std::condition_variable cv1;
    bool d1 = false;
    stub.Echo(&c1, &r1, &resp1, new LambdaClosure([&] {
        {
            std::lock_guard<std::mutex> lock(m1);
            d1 = true;
        }
        cv1.notify_one();
    }));

    // Give req #1 time to enter the single worker thread.
    std::this_thread::sleep_for(40ms);

    // Launch req #2 with an 80ms deadline: it will wait ~240ms in the worker queue
    // and must be short-circuited before invoking svc.Echo!
    NanoRpcController c2;
    c2.set_deadline(deadline_after_ms(80));
    EchoRequest r2;
    r2.set_payload("queued-expired");
    EchoResponse resp2;
    stub.Echo(&c2, &r2, &resp2, nullptr);

    assert(c2.Failed());
    assert(c2.error_code() == ERR_DEADLINE_EXCEEDED);

    // Wait for req #1 to complete and for worker to drain req #2.
    {
        std::unique_lock<std::mutex> lock(m1);
        assert(cv1.wait_for(lock, 3s, [&] { return d1; }));
    }
    assert(!c1.Failed());

    for (int i = 0; i < 30 && srv->server->deadline_exceeded_requests() == 0; ++i) {
        std::this_thread::sleep_for(10ms);
    }
    assert(srv->server->deadline_exceeded_requests() >= 1);
    // Only req #1 executed in svc; req #2 was short-circuited before handler execution!
    assert(svc.total_calls() == calls_after_warmup + 1);
    // Deadline errors must not populate idempotency cache hits.
    assert(srv->server->idempotency_cache_hits() == 0);

    ch.shutdown();
    std::cout << "[PASS] test_server_queue_wait_deadline_short_circuit\n";
}

// ---------------------------------------------------------------------------
// 7. Deadline stops retries & BalancedRpcChannel does not eject on ERR_DEADLINE_EXCEEDED
// ---------------------------------------------------------------------------
void test_deadline_stops_retries_and_preserves_health() {
    EchoTestService svc("retry-target");
    RpcServerOptions sopts;
    sopts.io_threads = 1;
    sopts.worker_threads = 2;
    auto srv = start_server(&svc, sopts);

    // NanoRpcChannel: retries stop when deadline budget is exhausted.
    {
        ConnPoolOptions popts;
        popts.pool_size = 1;
        popts.io_threads = 1;
        NanoRpcChannel ch("127.0.0.1", srv->port, popts);
        KvService_Stub stub(&ch);

        NanoRpcController ctrl;
        ctrl.set_timeout_ms(50);
        ctrl.set_max_retries(5);
        ctrl.set_retry_backoff_ms(60);
        ctrl.set_idempotent(true);
        ctrl.set_deadline(deadline_after_ms(140));

        EchoRequest req;
        req.set_payload("drop-all");
        req.set_fail_until_attempt(10);
        EchoResponse resp;

        const auto t0 = std::chrono::steady_clock::now();
        stub.Echo(&ctrl, &req, &resp, nullptr);
        const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                    std::chrono::steady_clock::now() - t0)
                                    .count();

        assert(ctrl.Failed());
        assert(ctrl.error_code() == ERR_DEADLINE_EXCEEDED);
        assert(ctrl.attempts_used() >= 1 && ctrl.attempts_used() <= 3);
        assert(elapsed_ms < 500);
        ch.shutdown();
    }

    // BalancedRpcChannel: repeated ERR_DEADLINE_EXCEEDED must NOT eject healthy backend.
    {
        BalancedChannelOptions bopts;
        bopts.unhealthy_failure_threshold = 2;
        bopts.unhealthy_cooldown_ms = 60000;
        bopts.pool_opts.pool_size = 1;
        bopts.pool_opts.io_threads = 1;
        BalancedRpcChannel bch(
            std::make_shared<RoundRobinBalancer>(),
            {EndpointConfig{"only-node", "127.0.0.1", srv->port, 1}},
            bopts);
        KvService_Stub stub(&bch);

        // Warm connection.
        {
            NanoRpcController warm;
            EchoRequest req;
            req.set_payload("warm");
            EchoResponse resp;
            stub.Echo(&warm, &req, &resp, nullptr);
            assert(!warm.Failed());
        }

        // Trigger 3 deadline exceedances (> unhealthy_failure_threshold=2).
        for (int i = 0; i < 3; ++i) {
            NanoRpcController ctrl;
            ctrl.set_deadline(deadline_after_ms(50));
            ctrl.set_max_retries(2);
            EchoRequest req;
            req.set_payload("slow-" + std::to_string(i));
            req.set_simulated_delay_ms(140);
            EchoResponse resp;
            stub.Echo(&ctrl, &req, &resp, nullptr);
            assert(ctrl.Failed());
            assert(ctrl.error_code() == ERR_DEADLINE_EXCEEDED);
        }

        // Endpoint must remain healthy (not ejected) for a normal fast call.
        {
            NanoRpcController ctrl;
            ctrl.set_timeout_ms(1000);
            EchoRequest req;
            req.set_payload("healthy-check");
            EchoResponse resp;
            stub.Echo(&ctrl, &req, &resp, nullptr);
            assert(!ctrl.Failed());
            assert(resp.payload() == "retry-target:healthy-check");
        }
        bch.shutdown();
    }

    std::cout << "[PASS] test_deadline_stops_retries_and_preserves_health\n";
}

// ---------------------------------------------------------------------------
// 8. Active in-flight StartCancel() on NanoRpcChannel & BalancedRpcChannel
// ---------------------------------------------------------------------------
void test_active_inflight_cancellation() {
    EchoTestService svc("slow-cancel");
    RpcServerOptions sopts;
    sopts.io_threads = 1;
    sopts.worker_threads = 4;
    auto srv = start_server(&svc, sopts);

    // 8a: NanoRpcChannel sync in-flight cancel
    {
        ConnPoolOptions popts;
        popts.pool_size = 1;
        popts.io_threads = 1;
        NanoRpcChannel ch("127.0.0.1", srv->port, popts);
        KvService_Stub stub(&ch);

        NanoRpcController ctrl;
        ctrl.set_timeout_ms(5000);
        std::atomic<bool> cancel_cb_ran{false};
        ctrl.NotifyOnCancel(new LambdaClosure([&] {
            cancel_cb_ran.store(true, std::memory_order_release);
        }));

        EchoRequest req;
        req.set_payload("cancel-sync");
        req.set_simulated_delay_ms(2500);
        EchoResponse resp;

        std::thread canceler([&] {
            std::this_thread::sleep_for(70ms);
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
        assert(cancel_cb_ran.load(std::memory_order_acquire));
        assert(elapsed_ms < 800);

        // 8b: NanoRpcChannel async in-flight cancel
        NanoRpcController actrl;
        actrl.set_timeout_ms(5000);
        EchoRequest areq;
        areq.set_payload("cancel-async");
        areq.set_simulated_delay_ms(2500);
        EchoResponse aresp;

        std::mutex am;
        std::condition_variable acv;
        bool adone = false;
        const auto at0 = std::chrono::steady_clock::now();
        stub.Echo(&actrl, &areq, &aresp, new LambdaClosure([&] {
            {
                std::lock_guard<std::mutex> lock(am);
                adone = true;
            }
            acv.notify_one();
        }));
        std::this_thread::sleep_for(70ms);
        actrl.StartCancel();
        {
            std::unique_lock<std::mutex> lock(am);
            assert(acv.wait_for(lock, 1s, [&] { return adone; }));
        }
        const auto aelapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                     std::chrono::steady_clock::now() - at0)
                                     .count();
        assert(actrl.Failed());
        assert(actrl.IsCanceled());
        assert(actrl.error_code() == ERR_INTERNAL);
        assert(aelapsed_ms < 800);

        // 8c: Pre-canceled controller fails immediately without hitting server.
        const int before = svc.total_calls();
        NanoRpcController pctrl;
        pctrl.StartCancel();
        EchoRequest preq;
        preq.set_payload("pre-canceled");
        EchoResponse presp;
        stub.Echo(&pctrl, &preq, &presp, nullptr);
        assert(pctrl.Failed());
        assert(pctrl.error_code() == ERR_INTERNAL);
        assert(svc.total_calls() == before);

        ch.shutdown();
    }

    // 8d & 8e: BalancedRpcChannel active cancel (in-flight AND during retry backoff sleep)
    {
        BalancedChannelOptions bopts;
        bopts.pool_opts.pool_size = 1;
        bopts.pool_opts.io_threads = 1;
        BalancedRpcChannel bch(
            std::make_shared<RoundRobinBalancer>(),
            {EndpointConfig{"n1", "127.0.0.1", srv->port, 1}},
            bopts);
        KvService_Stub stub(&bch);

        // Active in-flight attempt cancel
        {
            NanoRpcController ctrl;
            ctrl.set_timeout_ms(5000);
            EchoRequest req;
            req.set_payload("bal-cancel-inflight");
            req.set_simulated_delay_ms(2500);
            EchoResponse resp;

            std::thread canceler([&] {
                std::this_thread::sleep_for(70ms);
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
        }

        // Cancel during long retry backoff sleep (must wake immediately, not wait 2500ms)
        {
            NanoRpcController ctrl;
            ctrl.set_timeout_ms(60);
            ctrl.set_max_retries(3);
            ctrl.set_retry_backoff_ms(2500);
            ctrl.set_idempotent(true);
            EchoRequest req;
            req.set_payload("bal-cancel-backoff");
            req.set_fail_until_attempt(10);
            EchoResponse resp;

            std::thread canceler([&] {
                std::this_thread::sleep_for(150ms);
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
        }

        bch.shutdown();
    }

    std::cout << "[PASS] test_active_inflight_cancellation\n";
}

}  // namespace

int main() {
    test_scoped_deadline_monotonic_tightening();
    test_controller_notify_on_cancel();
    test_server_interceptors();
    test_client_interceptors();
    test_multihop_deadline_propagation();
    test_server_queue_wait_deadline_short_circuit();
    test_deadline_stops_retries_and_preserves_health();
    test_active_inflight_cancellation();
    std::cout << "ALL INTERCEPTOR, DEADLINE & CANCELLATION TESTS PASSED!\n";
    return 0;
}

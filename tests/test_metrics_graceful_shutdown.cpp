#include <arpa/inet.h>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <functional>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <netinet/in.h>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include "kv_service.pb.h"
#include "nanorpc/net/event_loop.hpp"
#include "nanorpc/rpc/balanced_rpc_channel.hpp"
#include "nanorpc/rpc/conn_pool.hpp"
#include "nanorpc/rpc/load_balancer.hpp"
#include "nanorpc/rpc/metrics.hpp"
#include "nanorpc/rpc/rpc_channel.hpp"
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
using nanorpc::rpc::ConnPoolOptions;
using nanorpc::rpc::EndpointConfig;
using nanorpc::rpc::ERR_BAD_REQUEST;
using nanorpc::rpc::ERR_INTERNAL;
using nanorpc::rpc::ERR_OK;
using nanorpc::rpc::ERR_TIMEOUT;
using nanorpc::rpc::ErrorCode;
using nanorpc::rpc::HistogramSnapshot;
using nanorpc::rpc::LatencyHistogram;
using nanorpc::rpc::MetricRole;
using nanorpc::rpc::MetricsRegistry;
using nanorpc::rpc::NanoRpcChannel;
using nanorpc::rpc::NanoRpcController;
using nanorpc::rpc::RoundRobinBalancer;
using nanorpc::rpc::RpcServer;
using nanorpc::rpc::RpcServerOptions;
using nanorpc::rpc::WorkerPoolType;
using nanorpc::rpc::make_client_metrics_interceptor;
using nanorpc::rpc::make_server_metrics_interceptor;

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

    void quit_loop_and_join() {
        if (loop) {
            loop->quit();
        }
        if (thread.joinable()) {
            thread.join();
        }
    }

    void stop() {
        quit_loop_and_join();
        server.reset();
        loop.reset();
    }

    ~TestServerHandle() { stop(); }
};

std::unique_ptr<TestServerHandle> start_server(
    google::protobuf::Service* service,
    RpcServerOptions opts = {},
    std::vector<std::shared_ptr<nanorpc::rpc::ServerInterceptor>> interceptors = {}) {
    auto handle = std::make_unique<TestServerHandle>();
    auto ready = std::make_shared<SignalLatch>();
    TestServerHandle* h = handle.get();

    handle->thread = std::thread(
        [h, service, opts = std::move(opts), interceptors = std::move(interceptors),
         ready]() mutable {
            h->loop = std::make_unique<EventLoop>();
            if (opts.listen_ip.empty()) {
                opts.listen_ip = "127.0.0.1";
            }
            h->server = std::make_unique<RpcServer>(h->loop.get(), opts);
            h->server->register_service(service);
            for (const auto& ic : interceptors) {
                h->server->add_interceptor(ic);
            }
            h->server->start();
            h->port = h->server->port();
            ready->signal();
            h->loop->loop();
        });

    ready->wait();
    return handle;
}

class MetricsEchoService final : public KvService {
public:
    void Echo(google::protobuf::RpcController* controller,
              const EchoRequest* request,
              EchoResponse* response,
              google::protobuf::Closure* done) override {
        auto* nano_ctrl = dynamic_cast<NanoRpcController*>(controller);
        if (request->simulated_delay_ms() > 0) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(request->simulated_delay_ms()));
        }
        if (nano_ctrl) {
            if (auto mode = nano_ctrl->get_request_header("x-mode")) {
                if (*mode == "bad") {
                    nano_ctrl->set_error(ERR_BAD_REQUEST, "invalid payload");
                    if (done) done->Run();
                    return;
                }
                if (*mode == "throw") {
                    throw std::runtime_error("service boom");
                }
            }
        }
        response->set_payload("ok:" + request->payload());
        if (done) {
            done->Run();
        }
    }
};

bool can_tcp_connect(uint16_t port) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        return false;
    }
    struct sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    const int rc = ::connect(fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr));
    ::close(fd);
    return rc == 0;
}

// ---------------------------------------------------------------------------
// 1. LatencyHistogram & MetricsRegistry unit + concurrency + Prometheus test
// ---------------------------------------------------------------------------
void test_histogram_and_prometheus_export() {
    LatencyHistogram hist;
    assert(hist.snapshot().count == 0);
    assert(hist.snapshot().quantile_us(0.5) == 0.0);

    const std::vector<uint64_t> samples = {5, 30, 80, 400, 2000, 100000, 80000000};
    uint64_t expected_sum = 0;
    for (uint64_t s : samples) {
        hist.observe_us(s);
        expected_sum += s;
    }

    const HistogramSnapshot snap = hist.snapshot();
    assert(snap.count == samples.size());
    assert(snap.sum_us == expected_sum);
    assert(snap.min_us == 5);
    assert(snap.max_us == 80000000);
    assert(snap.cumulative_buckets[HistogramSnapshot::kNumBuckets - 1] == samples.size());
    for (std::size_t i = 1; i < HistogramSnapshot::kNumBuckets; ++i) {
        assert(snap.cumulative_buckets[i] >= snap.cumulative_buckets[i - 1]);
    }
    assert(snap.quantile_us(0.0) == 5.0);
    assert(snap.quantile_us(1.0) == 80000000.0);
    assert(snap.quantile_us(std::numeric_limits<double>::quiet_NaN()) == 5.0);
    const double p50 = snap.quantile_us(0.5);
    const double p90 = snap.quantile_us(0.9);
    assert(p50 >= 5.0 && p50 <= p90 && p90 <= 80000000.0);

    // Concurrent multi-thread registry stress + Prometheus label escaping.
    MetricsRegistry reg;
    std::vector<std::thread> threads;
    for (int t = 0; t < 4; ++t) {
        threads.emplace_back([&reg, t] {
            for (int i = 0; i < 500; ++i) {
                const ErrorCode code = (i % 10 == 0) ? ERR_TIMEOUT : ERR_OK;
                reg.record_rpc(MetricRole::kServer, "Svc\"A\\B", "Call\n1", code,
                               static_cast<uint64_t>(50 + t * 10 + (i % 100)));
            }
        });
    }
    for (auto& th : threads) {
        th.join();
    }

    auto ms = reg.snapshot(MetricRole::kServer, "Svc\"A\\B", "Call\n1");
    assert(ms.has_value());
    assert(ms->requests_total == 2000);
    assert(ms->errors_total == 200);
    assert(ms->count_for(ERR_OK) == 1800);
    assert(ms->count_for(ERR_TIMEOUT) == 200);
    assert(ms->latency.count == 2000);

    const std::string prom = reg.export_prometheus();
    assert(prom.find("# TYPE nanorpc_requests_total counter") != std::string::npos);
    assert(prom.find("# TYPE nanorpc_requests_in_flight gauge") != std::string::npos);
    assert(prom.find("# TYPE nanorpc_request_duration_microseconds histogram") != std::string::npos);
    assert(prom.find("service=\"Svc\\\"A\\\\B\",method=\"Call\\n1\"") != std::string::npos);
    assert(prom.find("code=\"ERR_OK\"} 1800") != std::string::npos);
    assert(prom.find("code=\"ERR_TIMEOUT\"} 200") != std::string::npos);
    assert(prom.find("le=\"+Inf\"} 2000") != std::string::npos);
    assert(prom.find("nanorpc_request_duration_microseconds_count{") != std::string::npos);

    std::cout << "[PASS] test_histogram_and_prometheus_export\n";
}

// ---------------------------------------------------------------------------
// 2. End-to-end Server + Client Metrics Interceptors (sync, async, errors, throw)
// ---------------------------------------------------------------------------
void test_metrics_interceptors_e2e() {
    auto reg = std::make_shared<MetricsRegistry>();
    MetricsEchoService svc;

    RpcServerOptions sopts;
    sopts.listen_ip = "127.0.0.1";
    sopts.listen_port = 0;
    sopts.io_threads = 2;
    sopts.worker_threads = 2;
    auto srv = start_server(&svc, sopts, {make_server_metrics_interceptor(reg)});

    ConnPoolOptions popts;
    popts.pool_size = 2;
    popts.io_threads = 1;
    NanoRpcChannel ch("127.0.0.1", srv->port, popts);
    ch.add_interceptor(make_client_metrics_interceptor(reg));
    KvService_Stub stub(&ch);

    // 2 sync OK calls
    for (int i = 0; i < 2; ++i) {
        NanoRpcController ctrl;
        EchoRequest req;
        req.set_payload("sync-" + std::to_string(i));
        EchoResponse resp;
        stub.Echo(&ctrl, &req, &resp, nullptr);
        assert(!ctrl.Failed());
        assert(resp.payload() == "ok:sync-" + std::to_string(i));
    }

    // 1 async OK call with mid-flight gauge observation
    {
        NanoRpcController ctrl;
        EchoRequest req;
        req.set_payload("async-slow");
        req.set_simulated_delay_ms(120);
        EchoResponse resp;
        auto done = std::make_shared<SignalLatch>();
        stub.Echo(&ctrl, &req, &resp, new LambdaClosure([done] { done->signal(); }));

        std::this_thread::sleep_for(40ms);
        auto c_mid = reg->snapshot(MetricRole::kClient, "KvService", "Echo");
        auto s_mid = reg->snapshot(MetricRole::kServer, "KvService", "Echo");
        assert(c_mid.has_value() && c_mid->in_flight >= 1);
        assert(s_mid.has_value() && s_mid->in_flight >= 1);

        assert(done->wait_for(2s));
        assert(!ctrl.Failed());
    }

    // 1 business error (ERR_BAD_REQUEST)
    {
        NanoRpcController ctrl;
        ctrl.set_request_header("x-mode", "bad");
        EchoRequest req;
        req.set_payload("bad");
        EchoResponse resp;
        stub.Echo(&ctrl, &req, &resp, nullptr);
        assert(ctrl.Failed());
        assert(ctrl.error_code() == ERR_BAD_REQUEST);
    }

    // 1 unhandled exception inside service handler -> server interceptor must record ERR_INTERNAL
    {
        NanoRpcController ctrl;
        ctrl.set_request_header("x-mode", "throw");
        EchoRequest req;
        req.set_payload("throw");
        EchoResponse resp;
        stub.Echo(&ctrl, &req, &resp, nullptr);
        assert(ctrl.Failed());
        assert(ctrl.error_code() == ERR_INTERNAL);
    }

    // Also verify BalancedRpcChannel with client metrics interceptor (+1 OK)
    {
        BalancedChannelOptions bopts;
        bopts.pool_opts.pool_size = 1;
        bopts.pool_opts.io_threads = 1;
        BalancedRpcChannel bch(
            std::make_shared<RoundRobinBalancer>(),
            {EndpointConfig{"n1", "127.0.0.1", srv->port, 1}},
            bopts);
        bch.add_interceptor(make_client_metrics_interceptor(reg));
        KvService_Stub bstub(&bch);
        NanoRpcController ctrl;
        EchoRequest req;
        req.set_payload("balanced");
        EchoResponse resp;
        bstub.Echo(&ctrl, &req, &resp, nullptr);
        assert(!ctrl.Failed());
        bch.shutdown();
    }

    auto server_snap = reg->snapshot(MetricRole::kServer, "KvService", "Echo");
    auto client_snap = reg->snapshot(MetricRole::kClient, "KvService", "Echo");
    assert(server_snap.has_value());
    assert(client_snap.has_value());

    assert(server_snap->requests_total == 6);
    assert(server_snap->errors_total == 2);
    assert(server_snap->in_flight == 0);
    assert(server_snap->count_for(ERR_OK) == 4);
    assert(server_snap->count_for(ERR_BAD_REQUEST) == 1);
    assert(server_snap->count_for(ERR_INTERNAL) == 1);
    assert(server_snap->latency.count == 6);
    assert(server_snap->latency.max_us >= 100000);

    assert(client_snap->requests_total == 6);
    assert(client_snap->errors_total == 2);
    assert(client_snap->in_flight == 0);
    assert(client_snap->count_for(ERR_OK) == 4);
    assert(client_snap->count_for(ERR_BAD_REQUEST) == 1);
    assert(client_snap->count_for(ERR_INTERNAL) == 1);

    const std::string prom = reg->export_prometheus();
    assert(prom.find("role=\"server\",service=\"KvService\",method=\"Echo\",code=\"ERR_OK\"} 4") !=
           std::string::npos);
    assert(prom.find("role=\"client\",service=\"KvService\",method=\"Echo\",code=\"ERR_INTERNAL\"} 1") !=
           std::string::npos);

    ch.shutdown();
    std::cout << "[PASS] test_metrics_interceptors_e2e\n";
}

// ---------------------------------------------------------------------------
// 3. RpcServer::graceful_stop drains all in-flight RPCs & rejects new traffic
// ---------------------------------------------------------------------------
void test_graceful_shutdown_drain_and_reject() {
    MetricsEchoService svc;
    RpcServerOptions sopts;
    sopts.listen_ip = "127.0.0.1";
    sopts.listen_port = 0;
    sopts.io_threads = 2;
    sopts.worker_threads = 4;
    auto srv = start_server(&svc, sopts);

    ConnPoolOptions popts;
    popts.pool_size = 2;
    popts.io_threads = 1;
    NanoRpcChannel ch("127.0.0.1", srv->port, popts);
    KvService_Stub stub(&ch);

    // Warm connections before draining.
    for (int i = 0; i < 2; ++i) {
        NanoRpcController warm;
        EchoRequest req;
        req.set_payload("warm-" + std::to_string(i));
        EchoResponse resp;
        stub.Echo(&warm, &req, &resp, nullptr);
        assert(!warm.Failed());
    }

    // Launch 3 slow in-flight RPCs (280ms each).
    constexpr int kInFlight = 3;
    std::vector<NanoRpcController> ctrls(kInFlight);
    std::vector<EchoRequest> reqs(kInFlight);
    std::vector<EchoResponse> resps(kInFlight);
    std::vector<std::shared_ptr<SignalLatch>> latches;
    for (int i = 0; i < kInFlight; ++i) {
        latches.push_back(std::make_shared<SignalLatch>());
        ctrls[i].set_timeout_ms(3000);
        reqs[i].set_payload("inflight-" + std::to_string(i));
        reqs[i].set_simulated_delay_ms(280);
        auto latch = latches[i];
        stub.Echo(&ctrls[i], &reqs[i], &resps[i], new LambdaClosure([latch] { latch->signal(); }));
    }

    // Wait until all 3 requests are actively in flight on the server.
    for (int i = 0; i < 50 && srv->server->in_flight_requests() < kInFlight; ++i) {
        std::this_thread::sleep_for(10ms);
    }
    assert(srv->server->in_flight_requests() == kInFlight);

    // Initiate graceful shutdown on a separate thread while the 3 RPCs are still executing.
    std::atomic<bool> drain_result{false};
    auto stop_done = std::make_shared<SignalLatch>();
    std::thread stopper([&] {
        drain_result.store(srv->server->graceful_stop(3000), std::memory_order_release);
        stop_done->signal();
    });

    // Wait until server enters draining state.
    for (int i = 0; i < 50 && !srv->server->is_draining(); ++i) {
        std::this_thread::sleep_for(5ms);
    }
    assert(srv->server->is_draining());
    std::this_thread::sleep_for(30ms);

    // New TCP connections to the listening port must be refused immediately.
    assert(!can_tcp_connect(srv->port));

    // A new RPC on the ALREADY-OPEN connection must be rejected immediately with "Server shutting down".
    {
        NanoRpcController late_ctrl;
        late_ctrl.set_timeout_ms(1000);
        EchoRequest late_req;
        late_req.set_payload("late-arrival");
        EchoResponse late_resp;
        stub.Echo(&late_ctrl, &late_req, &late_resp, nullptr);
        assert(late_ctrl.Failed());
        assert(late_ctrl.error_code() == ERR_INTERNAL);
        assert(late_ctrl.ErrorText().find("shutting down") != std::string::npos);
        assert(srv->server->rejected_during_drain() >= 1);
    }

    // All 3 original in-flight RPCs MUST succeed with complete responses flushed before close!
    for (int i = 0; i < kInFlight; ++i) {
        assert(latches[i]->wait_for(3s));
        assert(!ctrls[i].Failed());
        assert(resps[i].payload() == "ok:inflight-" + std::to_string(i));
    }

    assert(stop_done->wait_for(3s));
    stopper.join();
    assert(drain_result.load(std::memory_order_acquire));
    assert(srv->server->in_flight_requests() == 0);

    ch.shutdown();
    srv->stop();
    std::cout << "[PASS] test_graceful_shutdown_drain_and_reject\n";
}

// ---------------------------------------------------------------------------
// 4. Graceful shutdown drain timeout + UDS unlink + WorkStealing/Inline modes
// ---------------------------------------------------------------------------
void test_graceful_shutdown_timeout_uds_and_pools() {
    // 4a: Timeout returns false cleanly & unlinks UDS socket on stop_accepting().
    {
        char dir_tmpl[] = "/tmp/nanorpc_graceful_XXXXXX";
        char* dir = ::mkdtemp(dir_tmpl);
        assert(dir != nullptr);
        const std::string sock_path = std::string(dir) + "/srv.sock";
        const std::string uds_ep = "unix://" + sock_path;

        MetricsEchoService svc;
        RpcServerOptions sopts;
        sopts.listen_ip = uds_ep;
        sopts.listen_port = 0;
        sopts.io_threads = 1;
        sopts.worker_threads = 2;
        auto srv = start_server(&svc, sopts);

        struct stat st{};
        assert(::lstat(sock_path.c_str(), &st) == 0);

        ConnPoolOptions popts;
        popts.pool_size = 1;
        popts.io_threads = 1;
        NanoRpcChannel ch(uds_ep, 0, popts);
        KvService_Stub stub(&ch);

        NanoRpcController ctrl;
        ctrl.set_timeout_ms(2000);
        EchoRequest req;
        req.set_payload("too-slow");
        req.set_simulated_delay_ms(500);
        EchoResponse resp;
        auto done = std::make_shared<SignalLatch>();
        stub.Echo(&ctrl, &req, &resp, new LambdaClosure([done] { done->signal(); }));

        for (int i = 0; i < 50 && srv->server->in_flight_requests() == 0; ++i) {
            std::this_thread::sleep_for(10ms);
        }
        assert(srv->server->in_flight_requests() == 1);

        // Drain timeout (60ms) < handler sleep (500ms) -> graceful_stop returns false.
        const bool drained = srv->server->graceful_stop(60);
        assert(!drained);
        // Socket file was cleaned up when stop_accepting() ran.
        assert(::lstat(sock_path.c_str(), &st) != 0);

        assert(done->wait_for(3s));
        ch.shutdown();
        srv->stop();
        ::rmdir(dir);
    }

    // 4b: WorkStealingPool & inline (worker_threads=0) modes drain cleanly.
    for (int mode = 0; mode < 2; ++mode) {
        MetricsEchoService svc;
        RpcServerOptions sopts;
        sopts.listen_ip = "127.0.0.1";
        sopts.listen_port = 0;
        sopts.io_threads = 2;
        if (mode == 0) {
            sopts.worker_threads = 2;
            sopts.worker_pool_type = WorkerPoolType::kWorkStealingPool;
        } else {
            sopts.worker_threads = 0;
        }
        auto srv = start_server(&svc, sopts);

        ConnPoolOptions popts;
        popts.pool_size = 1;
        popts.io_threads = 1;
        NanoRpcChannel ch("127.0.0.1", srv->port, popts);
        KvService_Stub stub(&ch);

        NanoRpcController ctrl;
        ctrl.set_timeout_ms(2000);
        EchoRequest req;
        req.set_payload("mode-" + std::to_string(mode));
        req.set_simulated_delay_ms(120);
        EchoResponse resp;
        auto done = std::make_shared<SignalLatch>();
        stub.Echo(&ctrl, &req, &resp, new LambdaClosure([done] { done->signal(); }));

        for (int i = 0; i < 50 && srv->server->in_flight_requests() == 0; ++i) {
            std::this_thread::sleep_for(10ms);
        }
        assert(srv->server->graceful_stop(2000));
        assert(done->wait_for(2s));
        assert(!ctrl.Failed());
        assert(resp.payload() == "ok:mode-" + std::to_string(mode));

        ch.shutdown();
        srv->stop();
    }

    std::cout << "[PASS] test_graceful_shutdown_timeout_uds_and_pools\n";
}

}  // namespace

int main() {
    test_histogram_and_prometheus_export();
    test_metrics_interceptors_e2e();
    test_graceful_shutdown_drain_and_reject();
    test_graceful_shutdown_timeout_uds_and_pools();
    std::cout << "ALL METRICS & GRACEFUL SHUTDOWN TESTS PASSED!\n";
    return 0;
}

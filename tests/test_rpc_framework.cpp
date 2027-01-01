#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <fstream>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>
#include <unordered_map>
#include <vector>

#include "kv_service.pb.h"
#include "nanorpc/log/async_logger.hpp"
#include "nanorpc/net/buffer.hpp"
#include "nanorpc/net/event_loop.hpp"
#include "nanorpc/rpc/conn_pool.hpp"
#include "nanorpc/rpc/frame_codec.hpp"
#include "nanorpc/rpc/rpc_channel.hpp"
#include "nanorpc/rpc/rpc_controller.hpp"
#include "nanorpc/rpc/rpc_server.hpp"
#include "rpc_meta.pb.h"

using nanorpc::example::EchoRequest;
using nanorpc::example::EchoResponse;
using nanorpc::example::GetRequest;
using nanorpc::example::GetResponse;
using nanorpc::example::KvService_Stub;
using nanorpc::example::PutRequest;
using nanorpc::example::PutResponse;
using nanorpc::net::Buffer;
using nanorpc::net::EventLoop;
using nanorpc::rpc::ConnPoolOptions;
using nanorpc::rpc::DecodeStatus;
using nanorpc::rpc::DecodedFrame;
using nanorpc::rpc::FrameCodec;
using nanorpc::rpc::NanoRpcChannel;
using nanorpc::rpc::NanoRpcController;
using nanorpc::rpc::RpcMeta;
using nanorpc::rpc::RpcServer;
using nanorpc::rpc::RpcServerOptions;

namespace {

class KvServiceImpl final : public nanorpc::example::KvService {
public:
    void Echo(google::protobuf::RpcController* controller,
              const EchoRequest* request,
              EchoResponse* response,
              google::protobuf::Closure* done) override {
        auto* nano_ctrl = dynamic_cast<NanoRpcController*>(controller);
        uint32_t attempt = nano_ctrl ? nano_ctrl->attempts_used() : 1;

        if (request->fail_until_attempt() > 0 && attempt < request->fail_until_attempt()) {
            if (nano_ctrl) {
                nano_ctrl->set_drop_response_for_test(true);
            }
            return;
        }

        if (request->simulated_delay_ms() > 0) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(request->simulated_delay_ms()));
        }

        response->set_payload(request->payload());
        response->set_server_attempt_seen(attempt);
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

private:
    std::mutex mtx_;
    std::unordered_map<std::string, std::string> store_;
};

void verify_frame(const DecodedFrame& frame,
                  uint64_t expected_id,
                  const std::string& expected_service,
                  const std::string& expected_method,
                  uint32_t expected_attempt,
                  bool expected_idempotent,
                  const std::string& expected_body) {
    assert(frame.request_id == expected_id);
    assert(frame.meta.msg_type() == nanorpc::rpc::MSG_REQUEST);
    assert(frame.meta.service_name() == expected_service);
    assert(frame.meta.method_name() == expected_method);
    assert(frame.meta.attempt() == expected_attempt);
    assert(frame.meta.idempotent() == expected_idempotent);
    assert(frame.body == expected_body);
}

void test_frame_codec() {
    const uint64_t ids[3] = {11, 22, 33};
    const uint32_t attempts[3] = {1, 2, 3};
    const std::string services[3] = {"KvService", "KvService", "KvService"};
    const std::string methods[3] = {"Echo", "Put", "Get"};
    const bool idempotents[3] = {true, false, true};
    const std::string payloads[3] = {"alpha", "beta-payload", "gamma"};

    std::string wire_all;
    for (int i = 0; i < 3; ++i) {
        RpcMeta meta;
        meta.set_msg_type(nanorpc::rpc::MSG_REQUEST);
        meta.set_service_name(services[i]);
        meta.set_method_name(methods[i]);
        meta.set_attempt(attempts[i]);
        meta.set_idempotent(idempotents[i]);
        wire_all += FrameCodec::encode(ids[i], meta, payloads[i], true);
    }

    // Sticky packet: all three frames decoded from a single buffer.
    {
        Buffer sticky;
        sticky.append(wire_all);
        for (int i = 0; i < 3; ++i) {
            DecodedFrame frame;
            const DecodeStatus st = FrameCodec::try_decode(&sticky, &frame);
            assert(st == DecodeStatus::kOk);
            verify_frame(frame, ids[i], services[i], methods[i], attempts[i],
                         idempotents[i], payloads[i]);
        }
        DecodedFrame empty_frame;
        const DecodeStatus st = FrameCodec::try_decode(&sticky, &empty_frame);
        assert(st == DecodeStatus::kNeedMoreData);
        assert(sticky.readable_bytes() == 0);
    }

    // Partial packet: feed 5 bytes at a time.
    {
        Buffer partial;
        std::size_t offset = 0;
        std::size_t decoded = 0;
        std::size_t need_more_hits = 0;
        while (offset < wire_all.size()) {
            const std::size_t chunk = std::min<std::size_t>(5, wire_all.size() - offset);
            partial.append(wire_all.data() + offset, chunk);
            offset += chunk;

            while (true) {
                DecodedFrame frame;
                const DecodeStatus st = FrameCodec::try_decode(&partial, &frame);
                if (st == DecodeStatus::kOk) {
                    assert(decoded < 3);
                    const std::size_t idx = decoded;
                    verify_frame(frame, ids[idx], services[idx], methods[idx], attempts[idx],
                                 idempotents[idx], payloads[idx]);
                    ++decoded;
                } else {
                    assert(st == DecodeStatus::kNeedMoreData);
                    ++need_more_hits;
                    break;
                }
            }
        }
        assert(decoded == 3);
        assert(partial.readable_bytes() == 0);
        assert(need_more_hits > 0);
    }

    // Corrupt one payload byte -> CRC32 mismatch.
    {
        RpcMeta meta;
        meta.set_msg_type(nanorpc::rpc::MSG_REQUEST);
        meta.set_service_name("KvService");
        meta.set_method_name("Echo");
        meta.set_attempt(1);
        meta.set_idempotent(true);

        std::string corrupted = FrameCodec::encode(77, meta, "crc-check-body", true);
        assert(corrupted.size() > FrameCodec::kHeaderSize);
        corrupted.back() = static_cast<char>(corrupted.back() ^ 0x01);

        Buffer bad_crc_buf;
        bad_crc_buf.append(corrupted);
        DecodedFrame out;
        const DecodeStatus st = FrameCodec::try_decode(&bad_crc_buf, &out);
        assert(st == DecodeStatus::kCrcMismatch);
        assert(out.request_id == 77);
        assert(bad_crc_buf.readable_bytes() == 0);
    }

    // Corrupt magic byte -> bad magic.
    {
        RpcMeta meta;
        meta.set_msg_type(nanorpc::rpc::MSG_REQUEST);
        meta.set_service_name("KvService");
        meta.set_method_name("Echo");
        meta.set_attempt(1);
        meta.set_idempotent(true);

        std::string bad_magic = FrameCodec::encode(88, meta, "magic-check", true);
        assert(!bad_magic.empty());
        bad_magic[0] = static_cast<char>(bad_magic[0] ^ 0xFF);

        Buffer bad_magic_buf;
        bad_magic_buf.append(bad_magic);
        DecodedFrame out;
        const DecodeStatus st = FrameCodec::try_decode(&bad_magic_buf, &out);
        assert(st == DecodeStatus::kBadMagic);
    }

    std::cout << "[PASS] FrameCodec sticky/partial feed, CRC mismatch, bad magic\n";
}

void test_rpc_put_get_multiplexed(NanoRpcChannel& channel, KvService_Stub& stub) {
    constexpr int kThreads = 8;
    constexpr int kOpsPerThread = 100;
    std::atomic<int> errors{0};

    std::vector<std::thread> clients;
    clients.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        clients.emplace_back([&stub, &errors, t] {
            for (int i = 0; i < kOpsPerThread; ++i) {
                const std::string key =
                    "key_" + std::to_string(t) + "_" + std::to_string(i);
                const std::string value =
                    "value_" + std::to_string(t) + "_" + std::to_string(i);

                {
                    PutRequest req;
                    req.set_key(key);
                    req.set_value(value);
                    PutResponse resp;
                    NanoRpcController ctrl;
                    ctrl.set_timeout_ms(5000);
                    stub.Put(&ctrl, &req, &resp, nullptr);
                    if (ctrl.Failed() || resp.replaced()) {
                        errors.fetch_add(1, std::memory_order_relaxed);
                    }
                }

                {
                    GetRequest req;
                    req.set_key(key);
                    GetResponse resp;
                    NanoRpcController ctrl;
                    ctrl.set_timeout_ms(5000);
                    stub.Get(&ctrl, &req, &resp, nullptr);
                    if (ctrl.Failed() || !resp.found() || resp.value() != value) {
                        errors.fetch_add(1, std::memory_order_relaxed);
                    }
                }
            }
        });
    }
    for (auto& thread : clients) {
        thread.join();
    }

    assert(errors.load(std::memory_order_relaxed) == 0);
    assert(channel.pool()->active_connections() > 0);

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (channel.pool()->heartbeat_pongs() == 0 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    assert(channel.pool()->heartbeat_pongs() > 0);

    std::cout << "[PASS] 8 threads / 1600 multiplexed Put+Get RPCs over "
              << channel.pool()->active_connections() << " conn(s), heartbeat pongs="
              << channel.pool()->heartbeat_pongs() << "\n";
}

void test_timeout_and_auto_retry(KvService_Stub& stub) {
    // Case 1: Automatic retry recovery after dropped responses.
    {
        EchoRequest req;
        req.set_payload("retry_ok");
        req.set_fail_until_attempt(3);
        EchoResponse resp;

        NanoRpcController ctrl;
        ctrl.set_timeout_ms(50);
        ctrl.set_max_retries(3);
        ctrl.set_retry_backoff_ms(10);
        ctrl.set_idempotent(true);

        stub.Echo(&ctrl, &req, &resp, nullptr);

        assert(!ctrl.Failed());
        assert(ctrl.error_code() == nanorpc::rpc::ERR_OK);
        assert(resp.payload() == "retry_ok");
        assert(resp.server_attempt_seen() == 3);
        assert(ctrl.attempts_used() == 3);
    }

    // Case 2: Terminal timeout after max retries are exhausted.
    {
        EchoRequest req;
        req.set_payload("retry_timeout");
        req.set_fail_until_attempt(10);
        EchoResponse resp;

        NanoRpcController ctrl;
        ctrl.set_timeout_ms(40);
        ctrl.set_max_retries(1);
        ctrl.set_retry_backoff_ms(10);
        ctrl.set_idempotent(true);

        stub.Echo(&ctrl, &req, &resp, nullptr);

        assert(ctrl.Failed());
        assert(ctrl.error_code() == nanorpc::rpc::ERR_TIMEOUT);
        assert(ctrl.attempts_used() == 2);
    }

    std::cout << "[PASS] Timeout + automatic retry recovery and terminal timeout\n";
}

void test_work_stealing_rpc_server() {
    std::promise<EventLoop*> base_ready;
    auto base_ready_fut = base_ready.get_future();
    std::thread base_thread([&base_ready] {
        EventLoop loop;
        base_ready.set_value(&loop);
        loop.loop();
    });
    EventLoop* base_loop = base_ready_fut.get();

    // Case 1: High-concurrency multiplexed RPCs on WorkStealingPool worker executor.
    {
        RpcServerOptions server_opts;
        server_opts.listen_ip = "127.0.0.1";
        server_opts.listen_port = 0;
        server_opts.io_threads = 2;
        server_opts.worker_threads = 4;
        server_opts.worker_pool_type = nanorpc::rpc::WorkerPoolType::kWorkStealingPool;
        server_opts.enable_crc = true;

        KvServiceImpl service;
        RpcServer server(base_loop, server_opts);
        server.register_service(&service);
        server.start();

        ConnPoolOptions pool_opts;
        pool_opts.pool_size = 2;
        pool_opts.io_threads = 1;
        pool_opts.connect_timeout_ms = 1000;
        pool_opts.heartbeat_interval_ms = 80;
        pool_opts.enable_crc = true;

        NanoRpcChannel channel("127.0.0.1", server.port(), pool_opts);
        KvService_Stub stub(&channel);

        test_rpc_put_get_multiplexed(channel, stub);
        test_timeout_and_auto_retry(stub);
        assert(server.handled_requests() > 0);

        channel.shutdown();
        server.stop();
    }

    // Case 2: Bounded max_worker_queue overload returns ERR_INTERNAL without hanging.
    {
        RpcServerOptions server_opts;
        server_opts.listen_ip = "127.0.0.1";
        server_opts.listen_port = 0;
        server_opts.io_threads = 1;
        server_opts.worker_threads = 1;
        server_opts.max_worker_queue = 2;
        server_opts.worker_pool_type = nanorpc::rpc::WorkerPoolType::kWorkStealingPool;
        server_opts.enable_crc = true;

        KvServiceImpl service;
        RpcServer server(base_loop, server_opts);
        server.register_service(&service);
        server.start();

        ConnPoolOptions pool_opts;
        pool_opts.pool_size = 1;
        pool_opts.io_threads = 1;
        pool_opts.connect_timeout_ms = 1000;
        pool_opts.heartbeat_interval_ms = 5000;
        pool_opts.enable_crc = true;

        NanoRpcChannel channel("127.0.0.1", server.port(), pool_opts);
        KvService_Stub stub(&channel);

        const auto connect_deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (channel.pool()->active_connections() == 0 &&
               std::chrono::steady_clock::now() < connect_deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        assert(channel.pool()->active_connections() == 1);

        constexpr int kBurst = 16;
        std::atomic<int> completed{0};
        std::atomic<int> succeeded{0};
        std::atomic<int> overloaded{0};

        struct BurstCall final : public google::protobuf::Closure {
            EchoRequest req;
            EchoResponse resp;
            NanoRpcController ctrl;
            std::atomic<int>* completed{nullptr};
            std::atomic<int>* succeeded{nullptr};
            std::atomic<int>* overloaded{nullptr};

            void Run() override {
                if (!ctrl.Failed()) {
                    succeeded->fetch_add(1, std::memory_order_relaxed);
                } else if (ctrl.error_code() == nanorpc::rpc::ERR_INTERNAL) {
                    overloaded->fetch_add(1, std::memory_order_relaxed);
                }
                completed->fetch_add(1, std::memory_order_release);
                delete this;
            }
        };

        for (int i = 0; i < kBurst; ++i) {
            auto* call = new BurstCall();
            call->req.set_payload("ws_burst_" + std::to_string(i));
            call->req.set_simulated_delay_ms(60);
            call->ctrl.set_timeout_ms(2000);
            call->ctrl.set_max_retries(0);
            call->completed = &completed;
            call->succeeded = &succeeded;
            call->overloaded = &overloaded;
            stub.Echo(&call->ctrl, &call->req, &call->resp, call);
        }

        const auto wait_deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (completed.load(std::memory_order_acquire) < kBurst &&
               std::chrono::steady_clock::now() < wait_deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }

        assert(completed.load() == kBurst);
        assert(succeeded.load() >= 1);
        assert(overloaded.load() >= 1);
        assert(succeeded.load() + overloaded.load() == kBurst);

        channel.shutdown();
        server.stop();
    }

    base_loop->quit();
    base_thread.join();

    std::cout << "[PASS] RpcServer with WorkStealingPool (multiplexed + bounded overload)\n";
}

void test_rpc_over_uds_ipv6_and_dns() {
    std::promise<EventLoop*> base_ready;
    auto base_ready_fut = base_ready.get_future();
    std::thread base_thread([&base_ready] {
        EventLoop loop;
        base_ready.set_value(&loop);
        loop.loop();
    });
    EventLoop* base_loop = base_ready_fut.get();

    auto run_rpc_case = [base_loop](const std::string& listen_host,
                                    const std::string& connect_host,
                                    const std::string& tag) {
        RpcServerOptions server_opts;
        server_opts.listen_ip = listen_host;
        server_opts.listen_port = 0;
        server_opts.io_threads = 2;
        server_opts.worker_threads = 2;
        server_opts.enable_crc = true;

        KvServiceImpl service;
        RpcServer server(base_loop, server_opts);
        server.register_service(&service);
        server.start();

        ConnPoolOptions pool_opts;
        pool_opts.pool_size = 2;
        pool_opts.io_threads = 1;
        pool_opts.connect_timeout_ms = 1000;
        pool_opts.heartbeat_interval_ms = 5000;
        pool_opts.enable_crc = true;

        NanoRpcChannel channel(connect_host, server.port(), pool_opts);
        KvService_Stub stub(&channel);

        {
            PutRequest req;
            req.set_key("k:" + tag);
            req.set_value("v:" + tag);
            PutResponse resp;
            NanoRpcController ctrl;
            ctrl.set_timeout_ms(2000);
            stub.Put(&ctrl, &req, &resp, nullptr);
            assert(!ctrl.Failed());
            assert(!resp.replaced());
        }
        {
            GetRequest req;
            req.set_key("k:" + tag);
            GetResponse resp;
            NanoRpcController ctrl;
            ctrl.set_timeout_ms(2000);
            stub.Get(&ctrl, &req, &resp, nullptr);
            assert(!ctrl.Failed());
            assert(resp.found());
            assert(resp.value() == "v:" + tag);
        }

        channel.shutdown();
        server.stop();
    };

    const std::string uds_path =
        "/tmp/nanorpc_rpc_test_" + std::to_string(::getpid()) + ".sock";
    const std::string uds_ep = "unix://" + uds_path;
    run_rpc_case(uds_ep, uds_ep, "uds");
    struct stat st{};
    assert(::lstat(uds_path.c_str(), &st) != 0);

    run_rpc_case("::1", "[::1]", "ipv6");
    run_rpc_case("127.0.0.1", "localhost", "dns_localhost");

    base_loop->quit();
    base_thread.join();

    std::cout << "[PASS] End-to-end RPC over UDS (AF_UNIX), IPv6 ([::1]), and DNS (localhost)\n";
}

class TraceAwareKvService final : public nanorpc::example::KvService {
public:
    explicit TraceAwareKvService(std::string node_name, KvService_Stub* downstream = nullptr)
        : node_name_(std::move(node_name)), downstream_(downstream) {}

    void Echo(google::protobuf::RpcController* controller,
              const EchoRequest* request,
              EchoResponse* response,
              google::protobuf::Closure* done) override {
        auto* nano_ctrl = dynamic_cast<NanoRpcController*>(controller);
        assert(nano_ctrl != nullptr);

        // Thread-local logger trace context must match inbound trace_id.
        assert(nanorpc::log::current_trace_id() == nano_ctrl->trace_id());
        LOG_INFO("node=%s handling payload=%s",
                 node_name_.c_str(), request->payload().c_str());

        if (request->fail_until_attempt() > 0 &&
            nano_ctrl->attempts_used() < request->fail_until_attempt()) {
            nano_ctrl->set_drop_response_for_test(true);
            return;
        }

        if (request->payload() == "force_error") {
            nano_ctrl->set_response_header("x-error-node", node_name_);
            nano_ctrl->set_error(nanorpc::rpc::ERR_BAD_REQUEST, "rejected by policy");
            if (done) {
                done->Run();
            }
            return;
        }

        std::string tenant = nano_ctrl->get_request_header("x-tenant").value_or("none");
        nano_ctrl->set_response_header("x-handled-by", node_name_);
        nano_ctrl->set_response_header("x-seen-tenant", tenant);

        if (downstream_ && request->payload() == "hop") {
            // Do NOT set trace_id manually on downstream_ctrl: it must inherit
            // automatically from ScopedTraceId bound on this worker thread!
            EchoRequest sub_req;
            sub_req.set_payload("leaf");
            EchoResponse sub_resp;
            NanoRpcController sub_ctrl;
            sub_ctrl.set_timeout_ms(2000);
            sub_ctrl.set_request_header("x-tenant", tenant + "->forwarded");
            downstream_->Echo(&sub_ctrl, &sub_req, &sub_resp, nullptr);
            assert(!sub_ctrl.Failed());
            assert(sub_ctrl.trace_id() == nano_ctrl->trace_id());
            nano_ctrl->set_response_header(
                "x-downstream-node",
                sub_ctrl.get_response_header("x-handled-by").value_or(""));
            nano_ctrl->set_response_header(
                "x-downstream-tenant",
                sub_ctrl.get_response_header("x-seen-tenant").value_or(""));
            response->set_payload(sub_resp.payload());
        } else {
            response->set_payload(node_name_ + ":" + request->payload());
        }

        response->set_server_attempt_seen(nano_ctrl->attempts_used());
        if (done) {
            done->Run();
        }
    }

private:
    std::string node_name_;
    KvService_Stub* downstream_{nullptr};
};

void test_trace_and_headers_propagation() {
    // 1. W3C 32-hex trace_id generation + Reset() cleanup.
    const std::string tid1 = NanoRpcController::generate_trace_id();
    const std::string tid2 = NanoRpcController::generate_trace_id();
    assert(tid1.size() == 32 && tid2.size() == 32 && tid1 != tid2);
    for (char c : tid1) {
        assert((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'));
    }
    {
        NanoRpcController tmp;
        tmp.set_trace_id(tid1);
        tmp.set_request_header("k", "v");
        tmp.set_response_header("rk", "rv");
        tmp.Reset();
        assert(tmp.trace_id().empty());
        assert(tmp.request_headers().empty());
        assert(tmp.response_headers().empty());
    }

    const std::string log_path =
        "/tmp/nanorpc_trace_e2e_" + std::to_string(::getpid()) + ".log";
    std::remove(log_path.c_str());

    auto& logger = nanorpc::log::AsyncLogger::instance();
    logger.set_level(nanorpc::log::LogLevel::kInfo);
    logger.set_console_echo(false);
    logger.start(log_path);

    std::promise<EventLoop*> base_ready;
    auto base_ready_fut = base_ready.get_future();
    std::thread base_thread([&base_ready] {
        EventLoop loop;
        base_ready.set_value(&loop);
        loop.loop();
    });
    EventLoop* base_loop = base_ready_fut.get();

    // Downstream Server B
    RpcServerOptions opts_b;
    opts_b.listen_ip = "127.0.0.1";
    opts_b.listen_port = 0;
    opts_b.io_threads = 1;
    opts_b.worker_threads = 2;
    TraceAwareKvService svc_b("node-B");
    RpcServer srv_b(base_loop, opts_b);
    srv_b.register_service(&svc_b);
    srv_b.start();

    ConnPoolOptions pool_opts;
    pool_opts.pool_size = 2;
    pool_opts.io_threads = 1;
    pool_opts.connect_timeout_ms = 1000;
    pool_opts.heartbeat_interval_ms = 5000;

    NanoRpcChannel ch_to_b("127.0.0.1", srv_b.port(), pool_opts);
    KvService_Stub stub_b(&ch_to_b);

    // Upstream Server A calling Server B
    RpcServerOptions opts_a = opts_b;
    TraceAwareKvService svc_a("node-A", &stub_b);
    RpcServer srv_a(base_loop, opts_a);
    srv_a.register_service(&svc_a);
    srv_a.start();

    NanoRpcChannel ch_to_a("127.0.0.1", srv_a.port(), pool_opts);
    KvService_Stub stub_a(&ch_to_a);

    // 2. Two-hop trace propagation + request/response headers.
    {
        EchoRequest req;
        req.set_payload("hop");
        EchoResponse resp;
        NanoRpcController ctrl;
        ctrl.set_timeout_ms(2000);
        ctrl.set_trace_id(tid1);
        ctrl.set_request_header("x-tenant", "acme");

        stub_a.Echo(&ctrl, &req, &resp, nullptr);
        assert(!ctrl.Failed());
        assert(resp.payload() == "node-B:leaf");
        assert(ctrl.trace_id() == tid1);
        assert(ctrl.get_response_header("x-handled-by") == "node-A");
        assert(ctrl.get_response_header("x-seen-tenant") == "acme");
        assert(ctrl.get_response_header("x-downstream-node") == "node-B");
        assert(ctrl.get_response_header("x-downstream-tenant") == "acme->forwarded");
    }

    // 3. Error responses still carry response headers and trace_id.
    {
        EchoRequest req;
        req.set_payload("force_error");
        EchoResponse resp;
        NanoRpcController ctrl;
        ctrl.set_timeout_ms(2000);
        ctrl.set_trace_id(tid2);
        stub_a.Echo(&ctrl, &req, &resp, nullptr);
        assert(ctrl.Failed());
        assert(ctrl.error_code() == nanorpc::rpc::ERR_BAD_REQUEST);
        assert(ctrl.trace_id() == tid2);
        assert(ctrl.get_response_header("x-error-node") == "node-A");
    }

    // 4. Automatic retries preserve trace_id and request headers across attempts.
    {
        EchoRequest req;
        req.set_payload("retry_meta");
        req.set_fail_until_attempt(2);
        EchoResponse resp;
        NanoRpcController ctrl;
        ctrl.set_timeout_ms(60);
        ctrl.set_max_retries(2);
        ctrl.set_retry_backoff_ms(10);
        ctrl.set_idempotent(true);
        ctrl.set_trace_id(tid2);
        ctrl.set_request_header("x-tenant", "retry-corp");

        stub_a.Echo(&ctrl, &req, &resp, nullptr);
        assert(!ctrl.Failed());
        assert(resp.server_attempt_seen() == 2);
        assert(ctrl.get_response_header("x-seen-tenant") == "retry-corp");
    }

    ch_to_a.shutdown();
    srv_a.stop();
    ch_to_b.shutdown();
    srv_b.stop();
    base_loop->quit();
    base_thread.join();

    logger.flush_sync();
    logger.stop();

    // Verify AsyncLogger recorded both node-A and node-B log lines with [trace:<tid1>].
    std::ifstream ifs(log_path);
    assert(ifs.is_open());
    bool saw_node_a_trace = false;
    bool saw_node_b_trace = false;
    std::string line;
    const std::string tag1 = "[trace:" + tid1 + "]";
    while (std::getline(ifs, line)) {
        if (line.find(tag1) != std::string::npos && line.find("node=node-A") != std::string::npos) {
            saw_node_a_trace = true;
        }
        if (line.find(tag1) != std::string::npos && line.find("node=node-B") != std::string::npos) {
            saw_node_b_trace = true;
        }
    }
    assert(saw_node_a_trace);
    assert(saw_node_b_trace);
    std::remove(log_path.c_str());

    std::cout << "[PASS] trace_id & headers propagation (2-hop auto-inherit, AsyncLogger, errors, retries)\n";
}

class HardeningTestService final : public nanorpc::example::KvService {
public:
    std::atomic<bool> block_echo{false};
    std::promise<void> worker_entered;
    std::atomic<bool> worker_entered_set{false};

    void Echo(google::protobuf::RpcController* controller,
              const EchoRequest* request,
              EchoResponse* response,
              google::protobuf::Closure* done) override {
        auto* nano_ctrl = dynamic_cast<NanoRpcController*>(controller);
        if (request->payload() == "throw_me") {
            if (nano_ctrl) {
                nano_ctrl->set_response_header("x-before-throw", "yes");
            }
            throw std::runtime_error("service exploded");
        }
        if (request->payload() == "block_worker") {
            if (!worker_entered_set.exchange(true)) {
                worker_entered.set_value();
            }
            while (block_echo.load(std::memory_order_acquire)) {
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        }
        response->set_payload(request->payload());
        response->set_server_attempt_seen(1);
        if (done) {
            done->Run();
        }
    }

    void Put(google::protobuf::RpcController*, const PutRequest*, PutResponse*,
             google::protobuf::Closure* done) override {
        if (done) done->Run();
    }

    void Get(google::protobuf::RpcController*, const GetRequest*, GetResponse*,
             google::protobuf::Closure* done) override {
        if (done) done->Run();
    }
};

void test_rpc_hardening_regressions() {
    // 1. FrameCodec::encode rejects oversized body fail-closed.
    {
        RpcMeta meta;
        meta.set_msg_type(nanorpc::rpc::MSG_REQUEST);
        const std::string oversized(FrameCodec::kMaxBodySize + 1, 'a');
        bool threw = false;
        try {
            (void)FrameCodec::encode(1, meta, oversized, false);
        } catch (const std::length_error&) {
            threw = true;
        }
        assert(threw);
    }

    std::promise<EventLoop*> base_ready;
    auto base_fut = base_ready.get_future();
    std::thread base_thread([&base_ready] {
        EventLoop loop;
        base_ready.set_value(&loop);
        loop.loop();
    });
    EventLoop* base_loop = base_fut.get();

    HardeningTestService svc;
    RpcServerOptions opts;
    opts.listen_ip = "127.0.0.1";
    opts.listen_port = 0;
    opts.io_threads = 1;
    opts.worker_threads = 1;
    opts.max_worker_queue = 1;
    opts.enable_crc = true;

    RpcServer server(base_loop, opts);
    server.register_service(&svc);
    server.start();

    ConnPoolOptions popts;
    popts.pool_size = 1;
    popts.io_threads = 1;
    popts.connect_timeout_ms = 1000;
    popts.heartbeat_interval_ms = 1000;
    popts.enable_crc = true;

    // 2. Service handler exception returns ERR_INTERNAL with trace_id & headers, server survives.
    {
        auto shared_pool = std::make_shared<nanorpc::rpc::ConnPool>("127.0.0.1", server.port(), popts);
        {
            NanoRpcChannel channel(shared_pool);
            KvService_Stub stub(&channel);

            EchoRequest req;
            req.set_payload("throw_me");
            EchoResponse resp;
            NanoRpcController ctrl;
            ctrl.set_timeout_ms(2000);
            ctrl.set_trace_id("trace-exc-001");
            stub.Echo(&ctrl, &req, &resp, nullptr);
            assert(ctrl.Failed());
            assert(ctrl.error_code() == nanorpc::rpc::ERR_INTERNAL);
            assert(ctrl.trace_id() == "trace-exc-001");
            assert(ctrl.get_response_header("x-before-throw") == "yes");

            // Server stays healthy after handler exception.
            EchoRequest ok_req;
            ok_req.set_payload("still-alive");
            EchoResponse ok_resp;
            NanoRpcController ok_ctrl;
            ok_ctrl.set_timeout_ms(2000);
            stub.Echo(&ok_ctrl, &ok_req, &ok_resp, nullptr);
            assert(!ok_ctrl.Failed());
            assert(ok_resp.payload() == "still-alive");
        }
        // Destroying NanoRpcChannel with owns_pool_ == false while shared_pool stays alive must not UAF.
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        shared_pool->stop();
    }

    // 3. Overload rejection preserves request trace_id (PR #3 review regression).
    {
        NanoRpcChannel channel("127.0.0.1", server.port(), popts);
        KvService_Stub stub(&channel);

        svc.block_echo.store(true, std::memory_order_release);
        auto entered_fut = svc.worker_entered.get_future();

        std::thread blocker([&stub] {
            EchoRequest req;
            req.set_payload("block_worker");
            EchoResponse resp;
            NanoRpcController ctrl;
            ctrl.set_timeout_ms(5000);
            stub.Echo(&ctrl, &req, &resp, nullptr);
        });
        assert(entered_fut.wait_for(std::chrono::seconds(3)) == std::future_status::ready);

        // Fill the 1-slot worker queue, then overflow it and check that rejected response keeps trace_id.
        struct Probe {
            EchoRequest req;
            EchoResponse resp;
            NanoRpcController ctrl;
            std::promise<void> done_p;
            struct Closure final : public google::protobuf::Closure {
                std::promise<void>* p;
                explicit Closure(std::promise<void>* ptr) : p(ptr) {}
                void Run() override { p->set_value(); }
            } closure{&done_p};
        };

        std::vector<std::unique_ptr<Probe>> probes;
        for (int i = 0; i < 6; ++i) {
            auto pr = std::make_unique<Probe>();
            pr->req.set_payload("overload-" + std::to_string(i));
            pr->ctrl.set_timeout_ms(5000);
            pr->ctrl.set_trace_id("trace-ov-" + std::to_string(i));
            stub.Echo(&pr->ctrl, &pr->req, &pr->resp, &pr->closure);
            probes.push_back(std::move(pr));
        }

        // Release blocked worker so queued ones finish too.
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        svc.block_echo.store(false, std::memory_order_release);
        blocker.join();

        bool saw_overloaded_with_trace = false;
        for (int i = 0; i < 6; ++i) {
            auto f = probes[static_cast<std::size_t>(i)]->done_p.get_future();
            assert(f.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
            const auto& c = probes[static_cast<std::size_t>(i)]->ctrl;
            if (c.Failed() && c.error_code() == nanorpc::rpc::ERR_INTERNAL &&
                c.ErrorText().find("overloaded") != std::string::npos) {
                assert(c.trace_id() == "trace-ov-" + std::to_string(i));
                saw_overloaded_with_trace = true;
            }
        }
        assert(saw_overloaded_with_trace);
        channel.shutdown();
    }

    server.stop();
    base_loop->quit();
    base_thread.join();

    std::cout << "[PASS] RPC hardening regressions (FrameCodec bounds, handler exception, shared ConnPool, overload trace_id)\n";
}

}  // namespace

int main() {
    test_frame_codec();

    std::promise<EventLoop*> base_ready;
    auto base_ready_fut = base_ready.get_future();
    std::thread base_thread([&base_ready] {
        EventLoop loop;
        base_ready.set_value(&loop);
        loop.loop();
    });
    EventLoop* base_loop = base_ready_fut.get();

    {
        RpcServerOptions server_opts;
        server_opts.listen_ip = "127.0.0.1";
        server_opts.listen_port = 0;
        server_opts.io_threads = 2;
        server_opts.worker_threads = 4;
        server_opts.enable_crc = true;

        KvServiceImpl service;
        RpcServer server(base_loop, server_opts);
        server.register_service(&service);
        server.start();

        const uint16_t port = server.port();
        assert(port != 0);

        ConnPoolOptions pool_opts;
        pool_opts.pool_size = 2;
        pool_opts.io_threads = 1;
        pool_opts.connect_timeout_ms = 1000;
        pool_opts.heartbeat_interval_ms = 80;
        pool_opts.enable_crc = true;

        NanoRpcChannel channel("127.0.0.1", port, pool_opts);
        KvService_Stub stub(&channel);

        test_rpc_put_get_multiplexed(channel, stub);
        test_timeout_and_auto_retry(stub);

        channel.shutdown();
        server.stop();
        base_loop->quit();
        base_thread.join();
    }

    test_work_stealing_rpc_server();
    test_rpc_over_uds_ipv6_and_dns();
    test_trace_and_headers_propagation();
    test_rpc_hardening_regressions();

    std::cout << "All rpc_framework tests passed.\n";
    return 0;
}

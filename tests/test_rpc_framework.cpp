#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>
#include <unordered_map>
#include <vector>

#include "kv_service.pb.h"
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

    std::cout << "All rpc_framework tests passed.\n";
    return 0;
}

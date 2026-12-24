#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>

#include "kv_service.pb.h"
#include "nanorpc/log/async_logger.hpp"
#include "nanorpc/net/event_loop.hpp"
#include "nanorpc/rpc/rpc_controller.hpp"
#include "nanorpc/rpc/rpc_server.hpp"

namespace {

volatile sig_atomic_t g_stop_requested = 0;

void handle_signal(int) {
    g_stop_requested = 1;
}

bool parse_u64(const std::string& text, uint64_t& out) {
    if (text.empty()) {
        return false;
    }
    try {
        std::size_t pos = 0;
        const unsigned long long v = std::stoull(text, &pos, 10);
        if (pos != text.size()) {
            return false;
        }
        out = static_cast<uint64_t>(v);
        return true;
    } catch (...) {
        return false;
    }
}

class KvServiceImpl final : public nanorpc::example::KvService {
public:
    void Echo(google::protobuf::RpcController* controller,
              const nanorpc::example::EchoRequest* request,
              nanorpc::example::EchoResponse* response,
              google::protobuf::Closure* done) override {
        auto* nano_ctrl = dynamic_cast<nanorpc::rpc::NanoRpcController*>(controller);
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
             const nanorpc::example::PutRequest* request,
             nanorpc::example::PutResponse* response,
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
             const nanorpc::example::GetRequest* request,
             nanorpc::example::GetResponse* response,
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

}  // namespace

int main(int argc, char** argv) {
    if (argc > 4) {
        std::cerr << "Usage: " << argv[0] << " [port=9090] [io_threads=2] [worker_threads=4]\n";
        return 1;
    }

    uint16_t port = 9090;
    std::size_t io_threads = 2;
    std::size_t worker_threads = 4;

    if (argc > 1) {
        uint64_t v = 0;
        if (!parse_u64(argv[1], v) || v > 65535) {
            std::cerr << "Invalid port: " << argv[1] << "\n";
            return 1;
        }
        port = static_cast<uint16_t>(v);
    }
    if (argc > 2) {
        uint64_t v = 0;
        if (!parse_u64(argv[2], v)) {
            std::cerr << "Invalid io_threads: " << argv[2] << "\n";
            return 1;
        }
        io_threads = static_cast<std::size_t>(v);
    }
    if (argc > 3) {
        uint64_t v = 0;
        if (!parse_u64(argv[3], v)) {
            std::cerr << "Invalid worker_threads: " << argv[3] << "\n";
            return 1;
        }
        worker_threads = static_cast<std::size_t>(v);
    }

    auto& logger = nanorpc::log::AsyncLogger::instance();
    logger.set_console_echo(true);
    logger.start("/tmp/nanorpc_kv_server.log");

    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);

    nanorpc::net::EventLoop base_loop;

    nanorpc::rpc::RpcServerOptions opts;
    opts.listen_ip = "0.0.0.0";
    opts.listen_port = port;
    opts.io_threads = io_threads;
    opts.worker_threads = worker_threads;

    KvServiceImpl service;
    nanorpc::rpc::RpcServer server(&base_loop, opts);
    server.register_service(&service);
    server.start();

    LOG_INFO("kv_server listening on %s:%u (io_threads=%zu, worker_threads=%zu)",
             opts.listen_ip.c_str(),
             static_cast<unsigned>(server.port()),
             io_threads,
             worker_threads);

    base_loop.run_every(std::chrono::milliseconds(50), [&base_loop] {
        if (g_stop_requested != 0) {
            base_loop.quit();
        }
    });

    base_loop.loop();

    LOG_INFO("kv_server stopping");
    server.stop();
    logger.stop();
    return 0;
}

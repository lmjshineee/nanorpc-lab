#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <fcntl.h>
#include <iostream>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <unistd.h>
#include <unordered_map>

#include "kv_service.pb.h"
#include "nanorpc/log/async_logger.hpp"
#include "nanorpc/net/event_loop.hpp"
#include "nanorpc/rpc/rpc_controller.hpp"
#include "nanorpc/rpc/rpc_server.hpp"

namespace {

constexpr uint32_t kMaxSimulatedDelayMs = 5000;
constexpr std::size_t kMaxThreads = 256;

volatile sig_atomic_t g_stop_requested = 0;

void handle_signal(int) {
    g_stop_requested = 1;
}

void install_signal_handlers() {
    struct sigaction sa{};
    sa.sa_handler = handle_signal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    ::sigaction(SIGINT, &sa, nullptr);
    ::sigaction(SIGTERM, &sa, nullptr);
}

bool parse_u64(const std::string& text, uint64_t& out) {
    if (text.empty()) {
        return false;
    }
    for (unsigned char ch : text) {
        if (ch < '0' || ch > '9') {
            return false;
        }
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
            uint32_t remaining = std::min(request->simulated_delay_ms(), kMaxSimulatedDelayMs);
            while (remaining > 0 && g_stop_requested == 0) {
                const uint32_t step = std::min<uint32_t>(remaining, 20u);
                std::this_thread::sleep_for(std::chrono::milliseconds(step));
                remaining -= step;
            }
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
        if (!parse_u64(argv[2], v) || v > kMaxThreads) {
            std::cerr << "Invalid io_threads (0.." << kMaxThreads << "): " << argv[2] << "\n";
            return 1;
        }
        io_threads = static_cast<std::size_t>(v);
    }
    if (argc > 3) {
        uint64_t v = 0;
        if (!parse_u64(argv[3], v) || v > kMaxThreads) {
            std::cerr << "Invalid worker_threads (0.." << kMaxThreads << "): " << argv[3] << "\n";
            return 1;
        }
        worker_threads = static_cast<std::size_t>(v);
    }

    auto& logger = nanorpc::log::AsyncLogger::instance();
    std::string temp_dir;
    std::string log_path;
    bool owns_temp_dir = false;
    bool logger_started = false;

    auto cleanup_logger = [&] {
        if (logger_started) {
            logger.stop();
            logger_started = false;
        }
        if (owns_temp_dir) {
            if (!log_path.empty()) {
                std::remove(log_path.c_str());
                log_path.clear();
            }
            if (!temp_dir.empty()) {
                ::rmdir(temp_dir.c_str());
                temp_dir.clear();
            }
            owns_temp_dir = false;
        }
    };

    try {
        if (const char* env_log = std::getenv("NANORPC_KV_LOG_PATH");
            env_log != nullptr && env_log[0] != '\0') {
            log_path = env_log;
        } else {
            char tmpl[] = "/tmp/nanorpc_kv_XXXXXX";
            char* dir = ::mkdtemp(tmpl);
            if (dir != nullptr) {
                temp_dir = dir;
                log_path = temp_dir + "/kv_server.log";
                const int fd = ::open(
                    log_path.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
                if (fd >= 0) {
                    ::close(fd);
                    owns_temp_dir = true;
                } else {
                    ::rmdir(temp_dir.c_str());
                    temp_dir.clear();
                    log_path.clear();
                }
            }
        }

        logger.set_console_echo(true);
        logger.start(log_path);
        logger_started = true;

        install_signal_handlers();

        nanorpc::net::EventLoop base_loop;

        nanorpc::rpc::RpcServerOptions opts;
        const char* env_bind = std::getenv("NANORPC_KV_BIND");
        opts.listen_ip = (env_bind != nullptr && env_bind[0] != '\0') ? env_bind : "127.0.0.1";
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

        LOG_INFO("kv_server draining in-flight requests and stopping");
        server.graceful_stop(2000);
        cleanup_logger();
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "kv_server fatal error: " << e.what() << "\n";
        cleanup_logger();
        return 1;
    }
}

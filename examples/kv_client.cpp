#include <chrono>
#include <cstdint>
#include <exception>
#include <iostream>
#include <string>
#include <thread>

#include "kv_service.pb.h"
#include "nanorpc/net/socket_address.hpp"
#include "nanorpc/rpc/conn_pool.hpp"
#include "nanorpc/rpc/rpc_channel.hpp"
#include "nanorpc/rpc/rpc_controller.hpp"

namespace {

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

void print_status(const char* op,
                  const nanorpc::rpc::NanoRpcController& ctrl,
                  bool ok,
                  const std::string& detail) {
    std::cout << "[" << op << "] " << (ok ? "OK" : "FAILED")
              << " detail=" << detail
              << " latency_us=" << ctrl.latency_us()
              << " attempts=" << ctrl.attempts_used();
    if (!ok) {
        std::cout << " error_code=" << static_cast<int>(ctrl.error_code())
                  << " error=" << ctrl.ErrorText();
    }
    std::cout << "\n";
}

}  // namespace

int main(int argc, char** argv) {
    if (argc > 3) {
        std::cerr << "Usage: " << argv[0] << " [ip=127.0.0.1] [port=9090]\n";
        return 1;
    }

    std::string ip = "127.0.0.1";
    uint16_t port = 9090;
    if (argc > 1) {
        ip = argv[1];
    }
    if (argc > 2) {
        uint64_t v = 0;
        if (!parse_u64(argv[2], v) || v > 65535) {
            std::cerr << "Invalid port: " << argv[2] << "\n";
            return 1;
        }
        port = static_cast<uint16_t>(v);
    }
    if (!nanorpc::net::SocketAddress::is_unix_endpoint(ip) && port == 0) {
        std::cerr << "Port must be > 0 for TCP endpoints\n";
        return 1;
    }

    try {
        nanorpc::rpc::ConnPoolOptions pool_opts;
        pool_opts.pool_size = 1;
        pool_opts.io_threads = 1;
        pool_opts.connect_timeout_ms = 1000;
        pool_opts.heartbeat_interval_ms = 5000;
        pool_opts.enable_crc = true;

        nanorpc::rpc::NanoRpcChannel channel(ip, port, pool_opts);
        nanorpc::example::KvService_Stub stub(&channel);

        const auto connect_deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (channel.pool()->active_connections() == 0 &&
               std::chrono::steady_clock::now() < connect_deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        if (channel.pool()->active_connections() == 0) {
            std::cerr << "Failed to connect to " << ip << ":" << port << "\n";
            channel.shutdown();
            return 1;
        }

        bool all_ok = true;
        const std::string key = "demo:greeting";
        const std::string value = "hello-nanorpc";

        {
            nanorpc::example::PutRequest req;
            req.set_key(key);
            req.set_value(value);
            nanorpc::example::PutResponse resp;
            nanorpc::rpc::NanoRpcController ctrl;
            ctrl.set_timeout_ms(1000);

            stub.Put(&ctrl, &req, &resp, nullptr);
            const bool ok = !ctrl.Failed();
            all_ok = all_ok && ok;
            print_status("PUT", ctrl, ok,
                         "key=" + key + " replaced=" + (resp.replaced() ? "true" : "false"));
        }

        {
            nanorpc::example::GetRequest req;
            req.set_key(key);
            nanorpc::example::GetResponse resp;
            nanorpc::rpc::NanoRpcController ctrl;
            ctrl.set_timeout_ms(1000);

            stub.Get(&ctrl, &req, &resp, nullptr);
            const bool ok = !ctrl.Failed() && resp.found() && resp.value() == value;
            all_ok = all_ok && ok;
            print_status("GET", ctrl, ok,
                         "found=" + std::string(resp.found() ? "true" : "false") +
                             " value=" + resp.value());
        }

        {
            nanorpc::example::EchoRequest req;
            req.set_payload("hello echo");
            nanorpc::example::EchoResponse resp;
            nanorpc::rpc::NanoRpcController ctrl;
            ctrl.set_timeout_ms(1000);
            ctrl.set_max_retries(0);

            stub.Echo(&ctrl, &req, &resp, nullptr);
            const bool ok = !ctrl.Failed() && resp.payload() == req.payload();
            all_ok = all_ok && ok;
            print_status("ECHO", ctrl, ok,
                         "payload=" + resp.payload() +
                             " server_attempt=" + std::to_string(resp.server_attempt_seen()));
        }

        {
            nanorpc::example::EchoRequest req;
            req.set_payload("retry_demo");
            req.set_fail_until_attempt(2);
            nanorpc::example::EchoResponse resp;
            nanorpc::rpc::NanoRpcController ctrl;
            ctrl.set_timeout_ms(80);
            ctrl.set_max_retries(2);
            ctrl.set_idempotent(true);

            stub.Echo(&ctrl, &req, &resp, nullptr);
            const bool ok = !ctrl.Failed() && resp.payload() == req.payload() &&
                            resp.server_attempt_seen() == 2 && ctrl.attempts_used() == 2;
            all_ok = all_ok && ok;
            print_status("ECHO_RETRY", ctrl, ok,
                         "payload=" + resp.payload() +
                             " server_attempt=" + std::to_string(resp.server_attempt_seen()));
        }

        channel.shutdown();
        return all_ok ? 0 : 1;
    } catch (const std::exception& e) {
        std::cerr << "kv_client fatal error: " << e.what() << "\n";
        return 1;
    }
}

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <fcntl.h>
#include <future>
#include <iomanip>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <spawn.h>
#include <stdexcept>
#include <string>
#include <sys/stat.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

extern char** environ;

#include "kv_service.pb.h"
#include "nanorpc/log/async_logger.hpp"
#include "nanorpc/net/event_loop.hpp"
#include "nanorpc/net/socket_address.hpp"
#include "nanorpc/rpc/conn_pool.hpp"
#include "nanorpc/rpc/frame_codec.hpp"
#include "nanorpc/rpc/rpc_channel.hpp"
#include "nanorpc/rpc/rpc_controller.hpp"
#include "nanorpc/rpc/rpc_server.hpp"
#include "rpc_meta.pb.h"

namespace {

constexpr uint32_t kBenchTimeoutMs = 5000;

std::string create_private_temp_dir() {
    char tmpl[] = "/tmp/nanorpc_bench_XXXXXX";
    char* dir = ::mkdtemp(tmpl);
    if (!dir) {
        throw std::runtime_error(std::string("mkdtemp failed: ") + std::strerror(errno));
    }
    return std::string(dir);
}

std::FILE* open_private_log_file(const std::string& path) {
    const int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
    if (fd < 0) {
        throw std::runtime_error("Failed to create private log file '" + path + "': " +
                                 std::strerror(errno));
    }
    std::FILE* fp = ::fdopen(fd, "wb");
    if (!fp) {
        const int err = errno;
        ::close(fd);
        throw std::runtime_error("fdopen failed for '" + path + "': " + std::strerror(err));
    }
    return fp;
}

bool is_valid_profile_path(const std::string& path) {
    if (path.empty() || path[0] == '-') {
        return false;
    }
    for (unsigned char ch : path) {
        if (ch < 0x20u || ch == 0x7fu) {
            return false;
        }
    }
    return true;
}

#if defined(__APPLE__)
int run_macos_sample_profiler(pid_t target_pid, const std::string& out_file) {
    std::string bin = "/usr/bin/sample";
    std::string pid_arg = std::to_string(target_pid);
    std::string dur_arg = "1";
    std::string flag_arg = "-file";
    std::string file_arg = out_file;
    char* argv[] = {bin.data(), pid_arg.data(), dur_arg.data(), flag_arg.data(), file_arg.data(),
                    nullptr};

    posix_spawn_file_actions_t actions;
    if (posix_spawn_file_actions_init(&actions) != 0) {
        return -1;
    }
    const bool actions_ok =
        posix_spawn_file_actions_addopen(&actions, STDOUT_FILENO, "/dev/null", O_WRONLY, 0) == 0 &&
        posix_spawn_file_actions_addopen(&actions, STDERR_FILENO, "/dev/null", O_WRONLY, 0) == 0;
    pid_t child = -1;
    int spawn_rc = actions_ok
                       ? ::posix_spawn(&child, bin.c_str(), &actions, nullptr, argv, environ)
                       : EINVAL;
    posix_spawn_file_actions_destroy(&actions);
    if (spawn_rc != 0) {
        return spawn_rc;
    }

    int status = 0;
    while (::waitpid(child, &status, 0) < 0) {
        if (errno != EINTR) {
            return errno;
        }
    }
    return (WIFEXITED(status) && WEXITSTATUS(status) == 0) ? 0 : 1;
}
#endif

enum class BenchMode {
    kInproc,
    kRemote,
};

enum class BenchLogMode {
    kOff,
    kSyncSim,
    kAsync,
};

enum class BenchTransport {
    kTcp,
    kIpv6,
    kUnix,
};

struct BenchConfig {
    BenchMode mode{BenchMode::kInproc};
    BenchTransport transport{BenchTransport::kTcp};
    std::string unix_path;
    std::string host{"127.0.0.1"};
    uint16_t port{9090};
    std::size_t io_threads{2};
    std::size_t worker_threads{4};
    nanorpc::rpc::WorkerPoolType pool_type{nanorpc::rpc::WorkerPoolType::kThreadPool};
    std::size_t client_threads{4};
    std::size_t conns{4};
    std::size_t client_io{2};
    std::size_t pipeline{32};
    std::size_t requests{100000};
    std::size_t payload{64};
    std::size_t skew_pct{0};
    std::size_t skew_iters{0};
    bool crc{true};
    BenchLogMode log{BenchLogMode::kOff};
    std::string profile_out;
};

void print_usage(const char* prog) {
    std::cout
        << "Usage: " << prog << " [options]\n"
        << "  --mode=inproc|remote            (default: inproc)\n"
        << "  --transport=tcp|ipv6|unix       (default: tcp; inproc mode)\n"
        << "  --unix-path=/tmp/nanorpc.sock   (optional path when --transport=unix)\n"
        << "  --host=127.0.0.1                (supports IPv4/IPv6/DNS or unix:///path)\n"
        << "  --port=9090\n"
        << "  --io-threads=2\n"
        << "  --worker-threads=4              (0 = inline on I/O thread)\n"
        << "  --pool=thread_pool|work_stealing (default: thread_pool)\n"
        << "  --client-threads=4\n"
        << "  --conns=4\n"
        << "  --client-io=2\n"
        << "  --pipeline=32                   (1 = synchronous)\n"
        << "  --requests=100000\n"
        << "  --payload=64\n"
        << "  --skew-pct=0                    (0..100, % of requests with CPU work)\n"
        << "  --skew-iters=0                  (hash iterations for skewed requests)\n"
        << "  --crc=1|0\n"
        << "  --log=off|sync_sim|async\n"
        << "  --profile-out=/path/to/out.txt  (macOS only: capture /usr/bin/sample)\n";
}

bool parse_size(const std::string& text, std::size_t& out) {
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
        if (pos != text.size() || v > std::numeric_limits<std::size_t>::max()) {
            return false;
        }
        out = static_cast<std::size_t>(v);
        return true;
    } catch (...) {
        return false;
    }
}

enum class ParseResult {
    kOk,
    kHelp,
    kError,
};

ParseResult parse_config(int argc, char** argv, BenchConfig& cfg) {
    for (int i = 1; i < argc; ++i) {
        const std::string arg(argv[i]);
        if (arg == "--help" || arg == "-h") {
            print_usage(argv[0]);
            return ParseResult::kHelp;
        }
        if (arg.rfind("--", 0) != 0) {
            std::cerr << "Invalid argument: " << arg << "\n";
            return ParseResult::kError;
        }
        const std::size_t eq = arg.find('=');
        if (eq == std::string::npos) {
            std::cerr << "Expected --key=value: " << arg << "\n";
            return ParseResult::kError;
        }

        const std::string key = arg.substr(2, eq - 2);
        const std::string val = arg.substr(eq + 1);

        if (key == "mode") {
            if (val == "inproc") {
                cfg.mode = BenchMode::kInproc;
            } else if (val == "remote") {
                cfg.mode = BenchMode::kRemote;
            } else {
                std::cerr << "Invalid --mode: " << val << "\n";
                return ParseResult::kError;
            }
        } else if (key == "transport") {
            if (val == "tcp") {
                cfg.transport = BenchTransport::kTcp;
            } else if (val == "ipv6") {
                cfg.transport = BenchTransport::kIpv6;
            } else if (val == "unix") {
                cfg.transport = BenchTransport::kUnix;
            } else {
                std::cerr << "Invalid --transport: " << val << "\n";
                return ParseResult::kError;
            }
        } else if (key == "unix-path") {
            cfg.unix_path = val;
        } else if (key == "host") {
            cfg.host = val;
        } else if (key == "port") {
            std::size_t v = 0;
            if (!parse_size(val, v) || v > 65535) {
                std::cerr << "Invalid --port: " << val << "\n";
                return ParseResult::kError;
            }
            cfg.port = static_cast<uint16_t>(v);
        } else if (key == "io-threads") {
            if (!parse_size(val, cfg.io_threads)) {
                std::cerr << "Invalid --io-threads: " << val << "\n";
                return ParseResult::kError;
            }
        } else if (key == "worker-threads") {
            if (!parse_size(val, cfg.worker_threads)) {
                std::cerr << "Invalid --worker-threads: " << val << "\n";
                return ParseResult::kError;
            }
        } else if (key == "pool") {
            if (val == "thread_pool") {
                cfg.pool_type = nanorpc::rpc::WorkerPoolType::kThreadPool;
            } else if (val == "work_stealing") {
                cfg.pool_type = nanorpc::rpc::WorkerPoolType::kWorkStealingPool;
            } else {
                std::cerr << "Invalid --pool: " << val << "\n";
                return ParseResult::kError;
            }
        } else if (key == "client-threads") {
            if (!parse_size(val, cfg.client_threads)) {
                std::cerr << "Invalid --client-threads: " << val << "\n";
                return ParseResult::kError;
            }
        } else if (key == "conns") {
            if (!parse_size(val, cfg.conns)) {
                std::cerr << "Invalid --conns: " << val << "\n";
                return ParseResult::kError;
            }
        } else if (key == "client-io") {
            if (!parse_size(val, cfg.client_io)) {
                std::cerr << "Invalid --client-io: " << val << "\n";
                return ParseResult::kError;
            }
        } else if (key == "pipeline") {
            if (!parse_size(val, cfg.pipeline)) {
                std::cerr << "Invalid --pipeline: " << val << "\n";
                return ParseResult::kError;
            }
        } else if (key == "requests") {
            if (!parse_size(val, cfg.requests)) {
                std::cerr << "Invalid --requests: " << val << "\n";
                return ParseResult::kError;
            }
        } else if (key == "payload") {
            if (!parse_size(val, cfg.payload)) {
                std::cerr << "Invalid --payload: " << val << "\n";
                return ParseResult::kError;
            }
        } else if (key == "skew-pct") {
            if (!parse_size(val, cfg.skew_pct) || cfg.skew_pct > 100) {
                std::cerr << "Invalid --skew-pct: " << val << "\n";
                return ParseResult::kError;
            }
        } else if (key == "skew-iters") {
            if (!parse_size(val, cfg.skew_iters)) {
                std::cerr << "Invalid --skew-iters: " << val << "\n";
                return ParseResult::kError;
            }
        } else if (key == "crc") {
            if (val == "1") {
                cfg.crc = true;
            } else if (val == "0") {
                cfg.crc = false;
            } else {
                std::cerr << "Invalid --crc: " << val << "\n";
                return ParseResult::kError;
            }
        } else if (key == "log") {
            if (val == "off") {
                cfg.log = BenchLogMode::kOff;
            } else if (val == "sync_sim") {
                cfg.log = BenchLogMode::kSyncSim;
            } else if (val == "async") {
                cfg.log = BenchLogMode::kAsync;
            } else {
                std::cerr << "Invalid --log: " << val << "\n";
                return ParseResult::kError;
            }
        } else if (key == "profile-out") {
#if !defined(__APPLE__)
            std::cerr << "--profile-out is only supported on macOS\n";
            return ParseResult::kError;
#else
            if (!is_valid_profile_path(val)) {
                std::cerr << "Invalid --profile-out path: " << val << "\n";
                return ParseResult::kError;
            }
            cfg.profile_out = val;
#endif
        } else {
            std::cerr << "Unknown option: --" << key << "\n";
            return ParseResult::kError;
        }
    }

    if (cfg.mode == BenchMode::kRemote &&
        !nanorpc::net::SocketAddress::is_unix_endpoint(cfg.host) && cfg.port == 0) {
        std::cerr << "--port must be > 0 for TCP remote mode\n";
        return ParseResult::kError;
    }
    if (cfg.client_threads == 0 || cfg.conns == 0 || cfg.client_io == 0 ||
        cfg.pipeline == 0 || cfg.requests == 0) {
        std::cerr << "client-threads, conns, client-io, pipeline and requests must be > 0\n";
        return ParseResult::kError;
    }
    return ParseResult::kOk;
}

const char* mode_name(BenchMode mode) {
    return mode == BenchMode::kInproc ? "inproc" : "remote";
}

const char* transport_name(BenchTransport transport) {
    switch (transport) {
        case BenchTransport::kTcp:
            return "tcp";
        case BenchTransport::kIpv6:
            return "ipv6";
        case BenchTransport::kUnix:
            return "unix";
    }
    return "tcp";
}

const char* log_mode_name(BenchLogMode mode) {
    switch (mode) {
        case BenchLogMode::kOff:
            return "off";
        case BenchLogMode::kSyncSim:
            return "sync_sim";
        case BenchLogMode::kAsync:
            return "async";
    }
    return "off";
}

const char* pool_type_name(nanorpc::rpc::WorkerPoolType type) {
    return type == nanorpc::rpc::WorkerPoolType::kWorkStealingPool ? "work_stealing"
                                                                   : "thread_pool";
}

class BenchServiceImpl final : public nanorpc::example::KvService {
public:
    explicit BenchServiceImpl(BenchLogMode mode,
                              std::string sync_log_path = "",
                              std::size_t skew_pct = 0,
                              std::size_t skew_iters = 0)
        : mode_(mode), skew_pct_(skew_pct), skew_iters_(skew_iters) {
        if (mode_ == BenchLogMode::kSyncSim) {
            fp_ = open_private_log_file(sync_log_path);
        }
    }

    ~BenchServiceImpl() override {
        if (fp_) {
            std::fclose(fp_);
            fp_ = nullptr;
        }
    }

    void Echo(google::protobuf::RpcController*,
              const nanorpc::example::EchoRequest* request,
              nanorpc::example::EchoResponse* response,
              google::protobuf::Closure* done) override {
        const std::size_t payload_bytes = request->payload().size();

        if (skew_pct_ > 0 && skew_iters_ > 0) {
            const uint64_t idx = work_seq_.fetch_add(1, std::memory_order_relaxed);
            if ((idx % 100) < skew_pct_) {
                uint64_t x = idx + 0x9e3779b97f4a7c15ULL;
                for (std::size_t i = 0; i < skew_iters_; ++i) {
                    x ^= x >> 30;
                    x *= 0xbf58476d1ce4e5b9ULL;
                    x ^= x >> 27;
                    x *= 0x94d049bb133111ebULL;
                    x ^= x >> 31;
                }
                work_sink_.fetch_add(x, std::memory_order_relaxed);
            }
        }

        if (mode_ == BenchLogMode::kSyncSim) {
            const uint64_t seq = seq_.fetch_add(1, std::memory_order_relaxed);
            std::lock_guard<std::mutex> lock(log_mtx_);
            if (fp_) {
                char line[256];
                const int n = std::snprintf(
                    line, sizeof(line),
                    "2024-01-01 00:00:00.000000 [INFO ] sync_sim - seq=%llu payload_bytes=%zu\n",
                    static_cast<unsigned long long>(seq), payload_bytes);
                if (n > 0) {
                    const std::size_t len = std::min<std::size_t>(
                        static_cast<std::size_t>(n), sizeof(line) - 1);
                    (void)std::fwrite(line, 1, len, fp_);
                    (void)std::fflush(fp_);
                }
            }
        } else if (mode_ == BenchLogMode::kAsync) {
            const uint64_t seq = seq_.fetch_add(1, std::memory_order_relaxed);
            LOG_INFO("bench_request seq=%llu payload_bytes=%zu",
                     static_cast<unsigned long long>(seq), payload_bytes);
        }

        response->set_payload(request->payload());
        response->set_server_attempt_seen(1);
        if (done) {
            done->Run();
        }
    }

private:
    BenchLogMode mode_;
    std::size_t skew_pct_{0};
    std::size_t skew_iters_{0};
    std::FILE* fp_{nullptr};
    std::mutex log_mtx_;
    std::atomic<uint64_t> seq_{0};
    std::atomic<uint64_t> work_seq_{0};
    std::atomic<uint64_t> work_sink_{0};
};

struct ThreadContext {
    std::mutex mtx;
    std::condition_variable cv;
    std::size_t in_flight{0};
    std::vector<uint64_t> latency_us;
    std::vector<uint8_t> ok;
};

class AsyncEchoCall final : public google::protobuf::Closure {
public:
    AsyncEchoCall(ThreadContext* ctx,
                  std::size_t idx,
                  std::size_t expected_payload_size,
                  const std::string& payload)
        : ctx_(ctx), idx_(idx), expected_payload_size_(expected_payload_size) {
        req_.set_payload(payload);
        ctrl_.set_timeout_ms(kBenchTimeoutMs);
    }

    void start_now() { start_ = std::chrono::steady_clock::now(); }

    nanorpc::rpc::NanoRpcController* controller() { return &ctrl_; }
    nanorpc::example::EchoRequest* request() { return &req_; }
    nanorpc::example::EchoResponse* response() { return &resp_; }

    void Run() override {
        const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
                                 std::chrono::steady_clock::now() - start_)
                                 .count();
        const uint64_t us = elapsed > 0 ? static_cast<uint64_t>(elapsed) : 0;
        const bool success =
            !ctrl_.Failed() && resp_.payload().size() == expected_payload_size_;

        ctx_->latency_us[idx_] = us;
        ctx_->ok[idx_] = success ? 1u : 0u;

        {
            std::lock_guard<std::mutex> lock(ctx_->mtx);
            if (ctx_->in_flight > 0) {
                --ctx_->in_flight;
            }
        }
        ctx_->cv.notify_one();
        delete this;
    }

private:
    ThreadContext* ctx_;
    std::size_t idx_;
    std::size_t expected_payload_size_;
    std::chrono::steady_clock::time_point start_;
    nanorpc::rpc::NanoRpcController ctrl_;
    nanorpc::example::EchoRequest req_;
    nanorpc::example::EchoResponse resp_;
};

void run_client_thread(nanorpc::example::KvService_Stub* stub,
                       const BenchConfig& cfg,
                       const std::string& payload,
                       ThreadContext* ctx,
                       std::size_t request_count) {
    ctx->latency_us.resize(request_count);
    ctx->ok.resize(request_count);
    if (request_count == 0) {
        return;
    }

    if (cfg.pipeline <= 1) {
        for (std::size_t i = 0; i < request_count; ++i) {
            nanorpc::example::EchoRequest req;
            req.set_payload(payload);
            nanorpc::example::EchoResponse resp;
            nanorpc::rpc::NanoRpcController ctrl;
            ctrl.set_timeout_ms(kBenchTimeoutMs);

            const auto start = std::chrono::steady_clock::now();
            stub->Echo(&ctrl, &req, &resp, nullptr);
            const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
                                     std::chrono::steady_clock::now() - start)
                                     .count();

            const bool success = !ctrl.Failed() && resp.payload().size() == payload.size();
            ctx->latency_us[i] = elapsed > 0 ? static_cast<uint64_t>(elapsed) : 0;
            ctx->ok[i] = success ? 1u : 0u;
        }
        return;
    }

    const std::size_t pipeline = cfg.pipeline;
    std::size_t launched = 0;
    std::unique_lock<std::mutex> lock(ctx->mtx);

    while (launched < request_count || ctx->in_flight > 0) {
        if (launched < request_count && ctx->in_flight < pipeline) {
            const std::size_t idx = launched++;
            ++ctx->in_flight;
            lock.unlock();

            auto* call = new AsyncEchoCall(ctx, idx, payload.size(), payload);
            call->start_now();
            stub->Echo(call->controller(), call->request(), call->response(), call);

            lock.lock();
        } else {
            ctx->cv.wait(lock, [&] {
                return (launched < request_count && ctx->in_flight < pipeline) ||
                       ctx->in_flight == 0;
            });
        }
    }
}

std::size_t compute_wire_bytes_per_echo(std::size_t payload_size, bool enable_crc) {
    const std::string payload(payload_size, 'x');

    nanorpc::example::EchoRequest sample_req;
    sample_req.set_payload(payload);
    std::string req_body;
    (void)sample_req.SerializeToString(&req_body);

    nanorpc::rpc::RpcMeta req_meta;
    req_meta.set_msg_type(nanorpc::rpc::MSG_REQUEST);
    req_meta.set_service_name("KvService");
    req_meta.set_method_name("Echo");
    req_meta.set_attempt(1);
    req_meta.set_idempotent(true);
    const std::string req_wire =
        nanorpc::rpc::FrameCodec::encode(1, req_meta, req_body, enable_crc);

    nanorpc::example::EchoResponse sample_resp;
    sample_resp.set_payload(payload);
    sample_resp.set_server_attempt_seen(1);
    std::string resp_body;
    (void)sample_resp.SerializeToString(&resp_body);

    nanorpc::rpc::RpcMeta resp_meta;
    resp_meta.set_msg_type(nanorpc::rpc::MSG_RESPONSE);
    resp_meta.set_error_code(nanorpc::rpc::ERR_OK);
    resp_meta.set_attempt(1);
    const std::string resp_wire =
        nanorpc::rpc::FrameCodec::encode(1, resp_meta, resp_body, enable_crc);

    return req_wire.size() + resp_wire.size();
}

uint64_t percentile(const std::vector<uint64_t>& sorted, double p) {
    if (sorted.empty()) {
        return 0;
    }
    if (p <= 0.0) {
        return sorted.front();
    }
    if (p >= 1.0) {
        return sorted.back();
    }
    const double pos = p * static_cast<double>(sorted.size() - 1);
    std::size_t idx = static_cast<std::size_t>(pos + 0.5);
    if (idx >= sorted.size()) {
        idx = sorted.size() - 1;
    }
    return sorted[idx];
}

}  // namespace

int main(int argc, char** argv) {
    BenchConfig cfg;
    const ParseResult parsed = parse_config(argc, argv, cfg);
    if (parsed == ParseResult::kHelp) {
        return 0;
    }
    if (parsed == ParseResult::kError) {
        print_usage(argv[0]);
        return 1;
    }

    auto& logger = nanorpc::log::AsyncLogger::instance();
    std::string temp_dir;
    std::string async_log_path;
    std::string sync_log_path;
    std::string auto_unix_path;

    std::thread base_thread;
    nanorpc::net::EventLoop* base_loop = nullptr;
    std::unique_ptr<nanorpc::rpc::RpcServer> server;
    std::unique_ptr<BenchServiceImpl> service;
    std::unique_ptr<nanorpc::rpc::NanoRpcChannel> channel;
    std::thread profiler_thread;
    bool async_logger_started = false;

    auto cleanup = [&] {
        if (profiler_thread.joinable()) {
            profiler_thread.join();
        }
        if (channel) {
            channel->shutdown();
            channel.reset();
        }
        if (server) {
            server->stop();
            server.reset();
        }
        if (base_loop) {
            base_loop->quit();
        }
        if (base_thread.joinable()) {
            base_thread.join();
        }
        base_loop = nullptr;
        service.reset();
        if (async_logger_started) {
            logger.flush_sync();
            logger.stop();
            async_logger_started = false;
        }
        if (!async_log_path.empty()) {
            std::remove(async_log_path.c_str());
            async_log_path.clear();
        }
        if (!sync_log_path.empty()) {
            std::remove(sync_log_path.c_str());
            sync_log_path.clear();
        }
        if (!auto_unix_path.empty()) {
            std::remove(auto_unix_path.c_str());
            auto_unix_path.clear();
        }
        if (!temp_dir.empty()) {
            ::rmdir(temp_dir.c_str());
            temp_dir.clear();
        }
    };

    struct CleanupGuard {
        decltype(cleanup)& fn;
        ~CleanupGuard() { fn(); }
    } cleanup_guard{cleanup};

    try {
        const bool need_temp_dir =
            (cfg.mode == BenchMode::kInproc &&
             (cfg.log == BenchLogMode::kAsync || cfg.log == BenchLogMode::kSyncSim ||
              (cfg.transport == BenchTransport::kUnix && cfg.unix_path.empty())));
        if (need_temp_dir) {
            temp_dir = create_private_temp_dir();
        }

        if (cfg.mode == BenchMode::kInproc && cfg.log == BenchLogMode::kAsync) {
            async_log_path = temp_dir + "/bench_async.log";
            std::FILE* probe = open_private_log_file(async_log_path);
            std::fclose(probe);
            logger.set_level(nanorpc::log::LogLevel::kInfo);
            logger.set_console_echo(false);
            logger.start(async_log_path);
            async_logger_started = true;
        } else {
            logger.set_level(nanorpc::log::LogLevel::kOff);
            if (cfg.mode == BenchMode::kInproc && cfg.log == BenchLogMode::kSyncSim) {
                sync_log_path = temp_dir + "/bench_sync.log";
            }
        }

        uint16_t port = cfg.port;
        std::string connect_host = cfg.host;

        if (cfg.mode == BenchMode::kInproc) {
            if (cfg.transport == BenchTransport::kUnix) {
                if (cfg.unix_path.empty()) {
                    auto_unix_path = temp_dir + "/bench.sock";
                    connect_host = "unix://" + auto_unix_path;
                } else {
                    connect_host = "unix://" + cfg.unix_path;
                }
            } else if (cfg.transport == BenchTransport::kIpv6) {
                connect_host = "::1";
            } else {
                connect_host = "127.0.0.1";
            }

            std::promise<nanorpc::net::EventLoop*> loop_ready;
            auto loop_fut = loop_ready.get_future();
            base_thread = std::thread([p = std::move(loop_ready)]() mutable {
                try {
                    nanorpc::net::EventLoop loop;
                    p.set_value(&loop);
                    loop.loop();
                } catch (...) {
                    try {
                        p.set_exception(std::current_exception());
                    } catch (...) {
                    }
                }
            });
            base_loop = loop_fut.get();

            service = std::make_unique<BenchServiceImpl>(
                cfg.log, sync_log_path, cfg.skew_pct, cfg.skew_iters);

            nanorpc::rpc::RpcServerOptions server_opts;
            server_opts.listen_ip = connect_host;
            server_opts.listen_port = 0;
            server_opts.io_threads = cfg.io_threads;
            server_opts.worker_threads = cfg.worker_threads;
            server_opts.worker_pool_type = cfg.pool_type;
            server_opts.enable_crc = cfg.crc;

            server = std::make_unique<nanorpc::rpc::RpcServer>(base_loop, server_opts);
            server->register_service(service.get());
            server->start();
            port = server->port();
        } else if (cfg.log != BenchLogMode::kOff) {
            std::cerr << "[warn] --log applies to the embedded inproc server; ignored in remote mode\n";
        }

        std::cout << "Config: mode=" << mode_name(cfg.mode)
                  << " transport=" << transport_name(cfg.transport)
                  << " host=" << connect_host
                  << " port=" << port
                  << " io_threads=" << cfg.io_threads
                  << " worker_threads=" << cfg.worker_threads
                  << " pool=" << pool_type_name(cfg.pool_type)
                  << " client_threads=" << cfg.client_threads
                  << " conns=" << cfg.conns
                  << " client_io=" << cfg.client_io
                  << " pipeline=" << cfg.pipeline
                  << " requests=" << cfg.requests
                  << " payload=" << cfg.payload
                  << " skew_pct=" << cfg.skew_pct
                  << " skew_iters=" << cfg.skew_iters
                  << " crc=" << (cfg.crc ? 1 : 0)
                  << " log=" << log_mode_name(cfg.log) << "\n";

        nanorpc::rpc::ConnPoolOptions pool_opts;
        pool_opts.pool_size = cfg.conns;
        pool_opts.io_threads = cfg.client_io;
        pool_opts.connect_timeout_ms = 2000;
        pool_opts.heartbeat_interval_ms = 5000;
        pool_opts.enable_crc = cfg.crc;

        channel = std::make_unique<nanorpc::rpc::NanoRpcChannel>(connect_host, port, pool_opts);
        nanorpc::example::KvService_Stub stub(channel.get());

        const auto connect_deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (channel->pool()->active_connections() < cfg.conns &&
               std::chrono::steady_clock::now() < connect_deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        if (channel->pool()->active_connections() == 0) {
            std::cerr << "Failed to connect to RPC server at " << connect_host << ":" << port
                      << "\n";
            return 1;
        }

        const std::string payload(cfg.payload, 'x');
        const std::size_t wire_bytes_per_call = compute_wire_bytes_per_echo(cfg.payload, cfg.crc);

        std::vector<std::unique_ptr<ThreadContext>> contexts;
        contexts.reserve(cfg.client_threads);
        for (std::size_t i = 0; i < cfg.client_threads; ++i) {
            contexts.push_back(std::make_unique<ThreadContext>());
        }

        const std::size_t base_count = cfg.requests / cfg.client_threads;
        const std::size_t remainder = cfg.requests % cfg.client_threads;

        std::vector<std::thread> clients;
        clients.reserve(cfg.client_threads);

#if defined(__APPLE__)
        if (!cfg.profile_out.empty()) {
            const pid_t self_pid = ::getpid();
            const std::string out_file = cfg.profile_out;
            profiler_thread = std::thread([self_pid, out_file] {
                std::this_thread::sleep_for(std::chrono::milliseconds(150));
                const int rc = run_macos_sample_profiler(self_pid, out_file);
                if (rc != 0) {
                    std::cerr << "[warn] /usr/bin/sample exited with status " << rc << "\n";
                }
            });
        }
#endif

        const auto bench_start = std::chrono::steady_clock::now();
        try {
            for (std::size_t i = 0; i < cfg.client_threads; ++i) {
                const std::size_t count = base_count + (i < remainder ? 1 : 0);
                ThreadContext* ctx = contexts[i].get();
                clients.emplace_back([&stub, &cfg, &payload, ctx, count] {
                    run_client_thread(&stub, cfg, payload, ctx, count);
                });
            }
        } catch (...) {
            for (auto& thread : clients) {
                if (thread.joinable()) {
                    thread.join();
                }
            }
            throw;
        }
        for (auto& thread : clients) {
            thread.join();
        }
        const auto bench_end = std::chrono::steady_clock::now();
        if (profiler_thread.joinable()) {
            profiler_thread.join();
        }

        const uint64_t retries = channel->total_retries();
        const uint64_t worker_steals = server ? server->worker_steal_count() : 0;

        std::vector<uint64_t> latencies;
        latencies.reserve(cfg.requests);
        std::size_t successes = 0;
        std::size_t failures = 0;
        for (const auto& ctx : contexts) {
            for (std::size_t i = 0; i < ctx->latency_us.size(); ++i) {
                latencies.push_back(ctx->latency_us[i]);
                if (ctx->ok[i] != 0) {
                    ++successes;
                } else {
                    ++failures;
                }
            }
        }

        cleanup();

        std::sort(latencies.begin(), latencies.end());

        const double wall_ms =
            std::chrono::duration<double, std::milli>(bench_end - bench_start).count();
        const double wall_sec = wall_ms / 1000.0;
        const double qps = wall_sec > 0.0
                               ? static_cast<double>(latencies.size()) / wall_sec
                               : 0.0;
        const double throughput_mb_s =
            wall_sec > 0.0
                ? (static_cast<double>(successes) * static_cast<double>(wire_bytes_per_call)) /
                      (1024.0 * 1024.0) / wall_sec
                : 0.0;

        double avg_us = 0.0;
        if (!latencies.empty()) {
            double sum_us = 0.0;
            for (uint64_t v : latencies) {
                sum_us += static_cast<double>(v);
            }
            avg_us = sum_us / static_cast<double>(latencies.size());
        }

        const uint64_t min_us = latencies.empty() ? 0 : latencies.front();
        const uint64_t max_us = latencies.empty() ? 0 : latencies.back();
        const uint64_t p50 = percentile(latencies, 0.50);
        const uint64_t p90 = percentile(latencies, 0.90);
        const uint64_t p95 = percentile(latencies, 0.95);
        const uint64_t p99 = percentile(latencies, 0.99);
        const uint64_t p999 = percentile(latencies, 0.999);

        std::cout << std::fixed << std::setprecision(2);
        std::cout << "Total Requests: " << cfg.requests << "\n";
        if (cfg.mode == BenchMode::kInproc &&
            cfg.pool_type == nanorpc::rpc::WorkerPoolType::kWorkStealingPool &&
            cfg.worker_threads > 0) {
            std::cout << "Worker Steals: " << worker_steals << "\n";
        }
        std::cout << "Successes: " << successes << " Failures: " << failures
                  << " Retries: " << retries << "\n";
        std::cout << "Wall Time (ms): " << wall_ms << "\n";
        std::cout << "QPS (req/s): " << qps << "\n";
        std::cout << "Wire Throughput (MB/s): " << throughput_mb_s << "\n";
        std::cout << "Latency (us): avg=" << avg_us
                  << " min=" << min_us
                  << " p50=" << p50
                  << " p90=" << p90
                  << " p95=" << p95
                  << " p99=" << p99
                  << " p99.9=" << p999
                  << " max=" << max_us << "\n";

        return failures == 0 ? 0 : 1;
    } catch (const std::exception& e) {
        std::cerr << "rpc_bench fatal error: " << e.what() << "\n";
        return 1;
    }
}

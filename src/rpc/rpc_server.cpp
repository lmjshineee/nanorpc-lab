#include "nanorpc/rpc/rpc_server.hpp"
#include "nanorpc/log/async_logger.hpp"
#include "nanorpc/rpc/rpc_controller.hpp"

#include <algorithm>
#include <cmath>
#include <exception>
#include <utility>

#include <google/protobuf/arena.h>

namespace nanorpc::rpc {

namespace {

class NoopClosure final : public google::protobuf::Closure {
public:
    void Run() override {}
};

uint64_t splitmix64(uint64_t x) noexcept {
    x += 0x9e3779b97f4a7c15ULL;
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
}

uint64_t make_idempotency_key(uint64_t client_id, uint64_t req_id) noexcept {
    return splitmix64(req_id ^ splitmix64(client_id + 0x9e3779b97f4a7c15ULL));
}

bool is_non_cacheable_error(ErrorCode code) noexcept {
    return code == ERR_RATE_LIMITED || code == ERR_CRC_MISMATCH ||
           code == ERR_BAD_REQUEST || code == ERR_DEADLINE_EXCEEDED ||
           code == ERR_TIMEOUT;
}

}  // namespace

RpcServer::RpcServer(net::EventLoop* base_loop, RpcServerOptions opts)
    : opts_(std::move(opts)),
      tcp_server_(base_loop, opts_.listen_ip, opts_.listen_port, "NanoRpcServer") {
    tcp_server_.set_thread_num(opts_.io_threads);
    tcp_server_.set_message_callback(
        [this](const net::TcpConnectionPtr& conn, net::Buffer* buf) { on_message(conn, buf); });

    if (std::isfinite(opts_.rate_limit_qps) && opts_.rate_limit_qps > 0.0) {
        const double burst =
            (std::isfinite(opts_.rate_limit_burst) && opts_.rate_limit_burst > 0.0)
                ? opts_.rate_limit_burst
                : std::max(1.0, opts_.rate_limit_qps);
        rate_limiter_ = std::make_unique<TokenBucketLimiter>(opts_.rate_limit_qps, burst);
    }
    if (opts_.enable_idempotency_cache) {
        idempotency_cache_ = std::make_unique<IdempotencyCache>(
            opts_.idempotency_max_entries_per_shard, opts_.idempotency_ttl_ms);
    }

    if (opts_.worker_threads > 0) {
        if (opts_.worker_pool_type == WorkerPoolType::kWorkStealingPool) {
            work_stealing_pool_ = std::make_unique<concurrent::WorkStealingPool>(
                opts_.worker_threads, opts_.max_worker_queue);
        } else {
            worker_pool_ = std::make_unique<concurrent::ThreadPool>(
                opts_.worker_threads, opts_.max_worker_queue);
        }
    }
}

RpcServer::~RpcServer() {
    stop();
}

void RpcServer::register_service(google::protobuf::Service* service) {
    if (!service) {
        return;
    }
    const google::protobuf::ServiceDescriptor* desc = service->GetDescriptor();
    ServiceEntry entry;
    entry.service = service;
    for (int i = 0; i < desc->method_count(); ++i) {
        const google::protobuf::MethodDescriptor* m = desc->method(i);
        entry.methods[std::string(m->name())] = m;
    }
    services_[std::string(desc->name())] = std::move(entry);
}

void RpcServer::add_interceptor(std::shared_ptr<ServerInterceptor> interceptor) {
    if (interceptor) {
        interceptors_.push_back(std::move(interceptor));
    }
}

void RpcServer::invoke_interceptor_chain(std::size_t idx,
                                         ServerInterceptorContext& ctx,
                                         const ServerNext& terminal) const {
    if (idx >= interceptors_.size()) {
        terminal();
        return;
    }
    interceptors_[idx]->intercept(ctx, [this, idx, &ctx, &terminal] {
        invoke_interceptor_chain(idx + 1, ctx, terminal);
    });
}

void RpcServer::start() {
    tcp_server_.start();
}

void RpcServer::dec_in_flight(uint64_t delta) {
    const uint64_t prev = in_flight_requests_.fetch_sub(delta, std::memory_order_seq_cst);
    if (prev == delta && draining_.load(std::memory_order_seq_cst)) {
        std::lock_guard<std::mutex> lock(drain_mtx_);
        drain_cv_.notify_all();
    }
}

bool RpcServer::graceful_stop(uint32_t drain_timeout_ms) {
    draining_.store(true, std::memory_order_seq_cst);
    tcp_server_.stop_accepting();

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(drain_timeout_ms);
    bool drained = false;
    {
        std::unique_lock<std::mutex> lock(drain_mtx_);
        drained = drain_cv_.wait_until(lock, deadline, [this] {
            return in_flight_requests_.load(std::memory_order_seq_cst) == 0;
        });
    }
    if (!drained && in_flight_requests_.load(std::memory_order_seq_cst) == 0) {
        drained = true;
    }

    // Flush outbound response buffers on sub-reactors before closing connections.
    tcp_server_.drain_io_loops();
    stop();
    return drained;
}

void RpcServer::stop() {
    draining_.store(true, std::memory_order_release);
    tcp_server_.stop();
    if (worker_pool_) {
        worker_pool_->shutdown();
    }
    if (work_stealing_pool_) {
        work_stealing_pool_->shutdown();
    }
}

void RpcServer::on_message(const net::TcpConnectionPtr& conn, net::Buffer* buf) {
    const bool use_workers = (worker_pool_ != nullptr) || (work_stealing_pool_ != nullptr);
    struct QueuedRequestMeta {
        uint64_t req_id;
        std::string trace_id;
    };
    std::vector<concurrent::ThreadPool::Task> batch_tasks;
    std::vector<QueuedRequestMeta> batch_req_meta;

    while (true) {
        DecodedFrame frame;
        const DecodeStatus st = FrameCodec::try_decode(buf, &frame);
        if (st == DecodeStatus::kNeedMoreData) {
            break;
        }
        if (st == DecodeStatus::kBadMagic ||
            st == DecodeStatus::kUnsupportedVersion ||
            st == DecodeStatus::kFrameTooLarge) {
            LOG_ERROR("RpcServer closing malformed client [%s] status=%d",
                      conn->peer_addr().c_str(), static_cast<int>(st));
            conn->force_close();
            break;
        }
        if (st == DecodeStatus::kCrcMismatch) {
            send_error_response(conn, frame.request_id, ERR_CRC_MISMATCH, "CRC32 checksum mismatch");
            continue;
        }
        if (st != DecodeStatus::kOk) {
            send_error_response(conn, frame.request_id, ERR_BAD_REQUEST, "Malformed RpcMeta");
            continue;
        }

        if (frame.meta.msg_type() == MSG_HEARTBEAT_PING) {
            RpcMeta pong;
            pong.set_msg_type(MSG_HEARTBEAT_PONG);
            conn->send(FrameCodec::encode(frame.request_id, pong, "", opts_.enable_crc));
            continue;
        }

        if (frame.meta.msg_type() != MSG_REQUEST) {
            continue;
        }

        if (draining_.load(std::memory_order_acquire)) {
            rejected_during_drain_.fetch_add(1, std::memory_order_relaxed);
            send_error_response(conn, frame.request_id, ERR_INTERNAL, "Server shutting down",
                                frame.meta.trace_id());
            continue;
        }

        if (use_workers) {
            const uint64_t rid = frame.request_id;
            std::string tid = frame.meta.trace_id();
            const Deadline received_at = (frame.meta.timeout_ms() > 0)
                                             ? std::chrono::steady_clock::now()
                                             : Deadline{};
            auto shared_frame = std::make_shared<DecodedFrame>(std::move(frame));
            batch_req_meta.push_back(QueuedRequestMeta{rid, std::move(tid)});
            batch_tasks.emplace_back([this, conn, shared_frame, received_at] {
                struct InFlightGuard {
                    RpcServer* self;
                    ~InFlightGuard() { self->dec_in_flight(1); }
                } guard{this};
                execute_rpc_request(conn, std::move(*shared_frame), received_at);
            });
        } else {
            in_flight_requests_.fetch_add(1, std::memory_order_seq_cst);
            if (draining_.load(std::memory_order_seq_cst)) {
                dec_in_flight(1);
                rejected_during_drain_.fetch_add(1, std::memory_order_relaxed);
                send_error_response(conn, frame.request_id, ERR_INTERNAL, "Server shutting down",
                                    frame.meta.trace_id());
                continue;
            }
            struct InFlightGuard {
                RpcServer* self;
                ~InFlightGuard() { self->dec_in_flight(1); }
            } guard{this};
            const Deadline received_at = (frame.meta.timeout_ms() > 0)
                                             ? std::chrono::steady_clock::now()
                                             : Deadline{};
            execute_rpc_request(conn, std::move(frame), received_at);
        }
    }

    if (use_workers && !batch_tasks.empty()) {
        const std::size_t n = batch_tasks.size();
        in_flight_requests_.fetch_add(n, std::memory_order_seq_cst);
        if (draining_.load(std::memory_order_seq_cst)) {
            dec_in_flight(n);
            for (const auto& meta : batch_req_meta) {
                rejected_during_drain_.fetch_add(1, std::memory_order_relaxed);
                send_error_response(conn, meta.req_id, ERR_INTERNAL, "Server shutting down",
                                    meta.trace_id);
            }
        } else {
            const std::size_t accepted = work_stealing_pool_
                                             ? work_stealing_pool_->try_post_batch(batch_tasks)
                                             : worker_pool_->try_post_batch(batch_tasks);
            if (accepted < n) {
                dec_in_flight(n - accepted);
            }
            for (std::size_t i = accepted; i < batch_req_meta.size(); ++i) {
                send_error_response(conn, batch_req_meta[i].req_id, ERR_INTERNAL,
                                    "Server overloaded", batch_req_meta[i].trace_id);
            }
        }
    }
}

void RpcServer::execute_rpc_request(const net::TcpConnectionPtr& conn,
                                    DecodedFrame&& frame,
                                    Deadline received_at) {
    handled_requests_.fetch_add(1, std::memory_order_relaxed);
    const std::string& inbound_trace_id = frame.meta.trace_id();
    log::ScopedTraceId trace_guard(inbound_trace_id);

    // Propagated deadline enforcement: account for worker-queue wait time and
    // short-circuit already-expired requests before rate limiting or handler work.
    std::optional<Deadline> req_deadline;
    std::optional<ScopedDeadline> deadline_guard;
    if (frame.meta.timeout_ms() > 0) {
        req_deadline = deadline_after_ms(frame.meta.timeout_ms(), received_at);
        if (std::chrono::steady_clock::now() >= *req_deadline) {
            deadline_exceeded_requests_.fetch_add(1, std::memory_order_relaxed);
            send_error_response(conn, frame.request_id, ERR_DEADLINE_EXCEEDED,
                                "RPC deadline exceeded before execution", inbound_trace_id);
            return;
        }
        deadline_guard.emplace(*req_deadline);
    }

    // Rate limiting runs before any service execution or cache lookup so retry
    // storms cannot bypass admission control.
    if (rate_limiter_ && !rate_limiter_->try_acquire()) {
        rate_limited_requests_.fetch_add(1, std::memory_order_relaxed);
        send_error_response(conn, frame.request_id, ERR_RATE_LIMITED, "Rate limit exceeded",
                            inbound_trace_id);
        return;
    }

    const bool cache_eligible =
        idempotency_cache_ && frame.meta.idempotent() && frame.meta.client_id() != 0;
    uint64_t cache_key = 0;
    if (cache_eligible) {
        cache_key = make_idempotency_key(frame.meta.client_id(), frame.request_id);
        CachedRpcResult cached;
        if (idempotency_cache_->try_get(cache_key, &cached)) {
            if (cached.client_id == frame.meta.client_id() &&
                cached.raw_req_id == frame.request_id &&
                cached.service_name == frame.meta.service_name() &&
                cached.method_name == frame.meta.method_name()) {
                idempotency_cache_hits_.fetch_add(1, std::memory_order_relaxed);
                send_cached_response(conn, frame.request_id, cached, frame.meta.attempt(),
                                     inbound_trace_id);
                return;
            }
            // Hash collision: fall through and execute normally as a miss.
        }
        idempotency_cache_misses_.fetch_add(1, std::memory_order_relaxed);
    }

    auto svc_it = services_.find(frame.meta.service_name());
    if (svc_it == services_.end()) {
        send_error_response(
            conn, frame.request_id, ERR_SERVICE_NOT_FOUND,
            "Service not found: " + frame.meta.service_name(), inbound_trace_id);
        return;
    }

    const ServiceEntry& svc_entry = svc_it->second;
    auto method_it = svc_entry.methods.find(frame.meta.method_name());
    if (method_it == svc_entry.methods.end()) {
        send_error_response(
            conn, frame.request_id, ERR_METHOD_NOT_FOUND,
            "Method not found: " + frame.meta.method_name(), inbound_trace_id);
        return;
    }

    const google::protobuf::MethodDescriptor* method = method_it->second;
    alignas(8) char arena_buf[4096];
    google::protobuf::ArenaOptions arena_opts;
    arena_opts.initial_block = arena_buf;
    arena_opts.initial_block_size = sizeof(arena_buf);
    google::protobuf::Arena arena(arena_opts);

    google::protobuf::Message* req_msg =
        svc_entry.service->GetRequestPrototype(method).New(&arena);
    google::protobuf::Message* resp_msg =
        svc_entry.service->GetResponsePrototype(method).New(&arena);

    if (!req_msg->ParseFromString(frame.body)) {
        send_error_response(
            conn, frame.request_id, ERR_BAD_REQUEST, "Failed to parse request Protobuf body",
            inbound_trace_id);
        return;
    }

    NanoRpcController ctrl;
    ctrl.set_request_id(frame.request_id);
    ctrl.set_attempts_used(frame.meta.attempt());
    ctrl.set_idempotent(frame.meta.idempotent());
    if (req_deadline.has_value()) {
        ctrl.set_deadline(*req_deadline);
    }
    if (!inbound_trace_id.empty()) {
        ctrl.set_trace_id(inbound_trace_id);
    }
    if (frame.meta.headers_size() > 0) {
        for (const auto& kv : frame.meta.headers()) {
            ctrl.set_request_header(kv.first, kv.second);
        }
    }

    NoopClosure done;
    try {
        if (interceptors_.empty()) {
            svc_entry.service->CallMethod(method, &ctrl, req_msg, resp_msg, &done);
        } else {
            ServerInterceptorContext ictx{
                frame.meta.service_name(),
                frame.meta.method_name(),
                method,
                req_msg,
                resp_msg,
                &ctrl,
                conn->peer_addr(),
            };
            ServerNext terminal = [&] {
                svc_entry.service->CallMethod(method, &ctrl, req_msg, resp_msg, &done);
            };
            invoke_interceptor_chain(0, ictx, terminal);
        }
    } catch (const std::exception& e) {
        if (!ctrl.Failed()) {
            ctrl.set_error(ERR_INTERNAL, std::string("Unhandled service exception: ") + e.what());
        }
    } catch (...) {
        if (!ctrl.Failed()) {
            ctrl.set_error(ERR_INTERNAL, "Unhandled non-standard service exception");
        }
    }

    if (req_deadline.has_value() && !ctrl.Failed() &&
        std::chrono::steady_clock::now() >= *req_deadline) {
        deadline_exceeded_requests_.fetch_add(1, std::memory_order_relaxed);
        ctrl.set_error(ERR_DEADLINE_EXCEEDED, "RPC deadline exceeded during server execution");
    }

    const std::string& resp_trace_id =
        ctrl.trace_id().empty() ? inbound_trace_id : ctrl.trace_id();
    const NanoRpcController::HeaderMap& resp_headers = ctrl.response_headers();
    const NanoRpcController::HeaderMap* resp_headers_ptr =
        resp_headers.empty() ? nullptr : &resp_headers;

    const bool handler_failed = ctrl.Failed();
    ErrorCode result_code = ERR_OK;
    std::string result_text;
    if (handler_failed) {
        result_code = (ctrl.error_code() == ERR_OK) ? ERR_INTERNAL : ctrl.error_code();
        result_text = ctrl.ErrorText();
    }

    std::string resp_body;
    if (!handler_failed && !resp_msg->SerializeToString(&resp_body)) {
        send_error_response(conn, frame.request_id, ERR_INTERNAL, "Failed to serialize response",
                            resp_trace_id, resp_headers_ptr);
        return;
    }
    if (!handler_failed && resp_body.size() > FrameCodec::kMaxBodySize) {
        send_error_response(conn, frame.request_id, ERR_INTERNAL,
                            "Serialized response exceeds maximum frame body size",
                            resp_trace_id, resp_headers_ptr);
        return;
    }

    std::string encoded_resp;
    bool metadata_encodable = true;
    if (!handler_failed) {
        RpcMeta resp_meta;
        resp_meta.set_msg_type(MSG_RESPONSE);
        resp_meta.set_error_code(ERR_OK);
        resp_meta.set_attempt(frame.meta.attempt());
        if (!resp_trace_id.empty()) {
            resp_meta.set_trace_id(resp_trace_id);
        }
        if (!resp_headers.empty()) {
            auto* hdrs = resp_meta.mutable_headers();
            for (const auto& kv : resp_headers) {
                (*hdrs)[kv.first] = kv.second;
            }
        }
        try {
            encoded_resp =
                FrameCodec::encode(frame.request_id, resp_meta, resp_body, opts_.enable_crc);
        } catch (const std::exception& e) {
            send_error_response(conn, frame.request_id, ERR_INTERNAL, e.what(), resp_trace_id);
            return;
        }
    } else if (cache_eligible && !is_non_cacheable_error(result_code)) {
        RpcMeta check_meta;
        check_meta.set_msg_type(MSG_RESPONSE);
        check_meta.set_error_code(result_code);
        check_meta.set_error_text(result_text);
        check_meta.set_attempt(frame.meta.attempt());
        if (!resp_trace_id.empty()) {
            check_meta.set_trace_id(resp_trace_id);
        }
        if (!resp_headers.empty()) {
            auto* hdrs = check_meta.mutable_headers();
            for (const auto& kv : resp_headers) {
                (*hdrs)[kv.first] = kv.second;
            }
        }
        metadata_encodable = (check_meta.ByteSizeLong() <= FrameCodec::kMaxMetaSize);
    }

    // Store completed result AFTER validating frame encoding and BEFORE honoring
    // drop_response_for_test so a dropped wire response on attempt 1 is served from
    // cache on attempt 2, while unencodable metadata is never cached.
    if (cache_eligible && metadata_encodable && !is_non_cacheable_error(result_code)) {
        CachedRpcResult result;
        result.error_code = static_cast<int32_t>(result_code);
        result.error_text = result_text;
        result.payload = handler_failed ? std::string() : resp_body;
        result.trace_id = resp_trace_id;
        result.response_headers = resp_headers;
        result.client_id = frame.meta.client_id();
        result.raw_req_id = frame.request_id;
        result.service_name = frame.meta.service_name();
        result.method_name = frame.meta.method_name();
        idempotency_cache_->put(cache_key, std::move(result));
    }

    if (ctrl.drop_response_for_test()) {
        return;
    }

    if (handler_failed) {
        send_error_response(conn, frame.request_id, result_code, result_text,
                            resp_trace_id, resp_headers.empty() ? nullptr : &resp_headers);
        return;
    }

    conn->send(std::move(encoded_resp));
}

void RpcServer::send_error_response(const net::TcpConnectionPtr& conn,
                                    uint64_t req_id,
                                    ErrorCode code,
                                    const std::string& msg,
                                    const std::string& trace_id,
                                    const NanoRpcController::HeaderMap* headers) {
    RpcMeta resp_meta;
    resp_meta.set_msg_type(MSG_RESPONSE);
    resp_meta.set_error_code(code);
    resp_meta.set_error_text(msg);
    if (!trace_id.empty()) {
        resp_meta.set_trace_id(trace_id);
    }
    if (headers && !headers->empty()) {
        auto* hdrs = resp_meta.mutable_headers();
        for (const auto& kv : *headers) {
            (*hdrs)[kv.first] = kv.second;
        }
    }
    try {
        conn->send(FrameCodec::encode(req_id, resp_meta, "", opts_.enable_crc));
    } catch (const std::exception&) {
        // Fallback without oversized headers/trace so client always receives an error frame.
        RpcMeta minimal;
        minimal.set_msg_type(MSG_RESPONSE);
        minimal.set_error_code(code);
        minimal.set_error_text("Response metadata exceeded frame limit");
        conn->send(FrameCodec::encode(req_id, minimal, "", opts_.enable_crc));
    }
}

void RpcServer::send_cached_response(const net::TcpConnectionPtr& conn,
                                     uint64_t req_id,
                                     const CachedRpcResult& cached,
                                     uint32_t attempt,
                                     const std::string& fallback_trace_id) {
    RpcMeta resp_meta;
    resp_meta.set_msg_type(MSG_RESPONSE);
    resp_meta.set_error_code(static_cast<ErrorCode>(cached.error_code));
    resp_meta.set_error_text(cached.error_text);
    resp_meta.set_attempt(attempt);
    const std::string& tid = cached.trace_id.empty() ? fallback_trace_id : cached.trace_id;
    if (!tid.empty()) {
        resp_meta.set_trace_id(tid);
    }
    if (!cached.response_headers.empty()) {
        auto* hdrs = resp_meta.mutable_headers();
        for (const auto& kv : cached.response_headers) {
            (*hdrs)[kv.first] = kv.second;
        }
    }
    try {
        if (cached.error_code == static_cast<int32_t>(ERR_OK)) {
            conn->send(FrameCodec::encode(req_id, resp_meta, cached.payload, opts_.enable_crc));
        } else {
            conn->send(FrameCodec::encode(req_id, resp_meta, "", opts_.enable_crc));
        }
    } catch (const std::exception& e) {
        send_error_response(conn, req_id, ERR_INTERNAL, e.what(), tid);
    }
}

}  // namespace nanorpc::rpc

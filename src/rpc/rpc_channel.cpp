#include "nanorpc/rpc/rpc_channel.hpp"
#include "nanorpc/log/async_logger.hpp"

#include <algorithm>
#include <condition_variable>
#include <random>

namespace nanorpc::rpc {

namespace {

struct SyncState {
    std::mutex mtx;
    std::condition_variable cv;
    bool done{false};
};

// Stack-allocated Closure backed by reference-counted SyncState so notify_one() and
// mutex unlock on the I/O thread never race with stack frame teardown on the caller thread.
class SyncLatchClosure final : public google::protobuf::Closure {
public:
    explicit SyncLatchClosure(std::shared_ptr<SyncState> state) noexcept
        : state_(std::move(state)) {}

    void Run() override {
        // Copy shared_ptr before signaling; never touch `this` after `s->done = true`.
        std::shared_ptr<SyncState> s = state_;
        {
            std::lock_guard<std::mutex> lock(s->mtx);
            s->done = true;
            s->cv.notify_one();
        }
    }

    void wait() {
        std::unique_lock<std::mutex> lock(state_->mtx);
        state_->cv.wait(lock, [this] { return state_->done; });
    }

private:
    std::shared_ptr<SyncState> state_;
};

uint64_t generate_client_id() noexcept {
    static std::atomic<uint64_t> counter{1};
    static const uint64_t seed = []() noexcept {
        uint64_t x = static_cast<uint64_t>(
            std::chrono::high_resolution_clock::now().time_since_epoch().count());
        try {
            std::random_device rd;
            const uint64_t r = (static_cast<uint64_t>(rd()) << 32) ^
                               static_cast<uint64_t>(rd());
            x ^= r + 0x9e3779b97f4a7c15ULL + (x << 6) + (x >> 2);
        } catch (...) {
            // Fallback to clock + stack address + atomic counter below.
        }
        uint64_t probe = 0;
        x ^= reinterpret_cast<std::uintptr_t>(&probe);
        return x;
    }();
    const uint64_t seq = counter.fetch_add(1, std::memory_order_relaxed);
    uint64_t id = seed ^ (seq * 0x9e3779b97f4a7c15ULL);
    id ^= id >> 30;
    id *= 0xbf58476d1ce4e5b9ULL;
    id ^= id >> 27;
    id *= 0x94d049bb133111ebULL;
    id ^= id >> 31;
    if (id == 0) {
        id = 0x9e3779b97f4a7c15ULL ^ seq ^ 1ULL;
    }
    return id;
}

std::shared_ptr<SyncState> acquire_thread_local_sync_state() {
    thread_local std::shared_ptr<SyncState> tls_state = std::make_shared<SyncState>();
    if (tls_state.use_count() == 1) {
        tls_state->done = false;
        return tls_state;
    }
    return std::make_shared<SyncState>();
}

}  // namespace

struct NanoRpcChannel::CallbackGate {
    static constexpr uint64_t kClosedBit = uint64_t{1} << 63;
    std::atomic<uint64_t> state{0};

    bool try_enter() noexcept {
        uint64_t s = state.load(std::memory_order_acquire);
        while ((s & kClosedBit) == 0) {
            if (state.compare_exchange_weak(
                    s, s + 1, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
        return false;
    }

    void exit() noexcept {
        state.fetch_sub(1, std::memory_order_release);
    }

    void close_and_drain() noexcept {
        state.fetch_or(kClosedBit, std::memory_order_acq_rel);
        while ((state.load(std::memory_order_acquire) & ~kClosedBit) != 0) {
            std::this_thread::yield();
        }
    }
};

struct NanoRpcChannel::GateGuard {
    CallbackGate* gate{nullptr};
    bool active{false};

    explicit GateGuard(CallbackGate* g) noexcept : gate(g), active(g != nullptr) {}
    GateGuard(const GateGuard&) = delete;
    GateGuard& operator=(const GateGuard&) = delete;

    void release() noexcept {
        if (active) {
            active = false;
            gate->exit();
        }
    }
    ~GateGuard() noexcept { release(); }
};

void NanoRpcChannel::CallContext::on_cancel() {
    auto g = gate;
    if (!channel || !g || !g->try_enter()) {
        return;
    }
    channel->cancel_in_flight(req_id);
}

NanoRpcChannel::NanoRpcChannel(std::string server_ip,
                               uint16_t server_port,
                               ConnPoolOptions pool_opts)
    : client_id_(generate_client_id()),
      pool_(std::make_shared<ConnPool>(std::move(server_ip), server_port, pool_opts)),
      endpoint_(pool_->target_endpoint()),
      owns_pool_(true),
      gate_(std::make_shared<CallbackGate>()) {
    auto gate = gate_;
    pool_->set_frame_callback([this, gate](DecodedFrame&& frame) {
        if (!gate->try_enter()) {
            return;
        }
        on_inbound_frame(std::move(frame));
    });
    pool_->start();
}

NanoRpcChannel::NanoRpcChannel(std::shared_ptr<ConnPool> pool)
    : client_id_(generate_client_id()),
      pool_(std::move(pool)),
      endpoint_(pool_ ? pool_->target_endpoint() : std::string()),
      owns_pool_(false),
      gate_(std::make_shared<CallbackGate>()) {
    auto gate = gate_;
    pool_->set_frame_callback([this, gate](DecodedFrame&& frame) {
        if (!gate->try_enter()) {
            return;
        }
        on_inbound_frame(std::move(frame));
    });
    pool_->start();
}

NanoRpcChannel::~NanoRpcChannel() {
    shutdown();
}

void NanoRpcChannel::shutdown() {
    std::vector<std::shared_ptr<CallContext>> remaining;
    {
        std::lock_guard<std::mutex> shutdown_lock(shutdown_mtx_);
        if (stopped_.exchange(true, std::memory_order_acq_rel)) {
            return;
        }

        if (gate_) {
            gate_->close_and_drain();
        }
        if (!owns_pool_ && pool_) {
            pool_->set_frame_callback({});
        }

        // Extract remaining in-flight calls and cancel their timers while loops are alive.
        for (auto& shard : shards_) {
            std::lock_guard<std::mutex> lock(shard.mtx);
            for (auto& kv : shard.map) {
                remaining.push_back(std::move(kv.second));
            }
            shard.map.clear();
        }
        for (auto& ctx : remaining) {
            net::TimerId tid = 0;
            net::EventLoop* timer_loop = nullptr;
            {
                std::lock_guard<std::mutex> lock(ctx->mtx);
                tid = ctx->timer_id;
                ctx->timer_id = 0;
                timer_loop = ctx->timer_loop;
                ctx->timer_loop = nullptr;
            }
            if (tid != 0 && timer_loop) {
                timer_loop->cancel_timer(tid);
            }
        }

        if (owns_pool_ && pool_) {
            pool_->stop();
        }
    }

    // Invoke user completion callbacks AFTER releasing shutdown_mtx_ so callbacks
    // that re-enter shutdown() never deadlock.
    for (auto& ctx : remaining) {
        fail_call(ctx, ERR_NETWORK, "NanoRpcChannel shutting down");
    }
}

void NanoRpcChannel::add_interceptor(std::shared_ptr<ClientInterceptor> interceptor) {
    if (!interceptor) {
        return;
    }
    std::lock_guard<std::mutex> lock(interceptors_mtx_);
    interceptors_.push_back(std::move(interceptor));
    has_interceptors_.store(true, std::memory_order_release);
}

void NanoRpcChannel::invoke_client_interceptors(
    const std::vector<std::shared_ptr<ClientInterceptor>>& interceptors,
    std::size_t idx,
    ClientInterceptorContext& ictx,
    google::protobuf::Closure* done,
    const ClientNext& terminal) {
    if (idx >= interceptors.size()) {
        terminal(done);
        return;
    }
    bool forwarded = false;
    auto handle_exception = [&](const std::string& msg) {
        if (forwarded) {
            return;
        }
        if (ictx.controller) {
            if (!ictx.controller->Failed()) {
                ictx.controller->set_error(ERR_INTERNAL, msg);
            }
        } else if (ictx.raw_controller && !ictx.raw_controller->Failed()) {
            ictx.raw_controller->SetFailed(msg);
        }
        if (done) {
            done->Run();
        }
    };
    try {
        interceptors[idx]->intercept(
            ictx, done,
            [this, &interceptors, idx, &ictx, &terminal, &forwarded](
                google::protobuf::Closure* next_done) {
                forwarded = true;
                invoke_client_interceptors(interceptors, idx + 1, ictx, next_done, terminal);
            });
    } catch (const std::exception& e) {
        handle_exception(std::string("Unhandled client interceptor exception: ") + e.what());
    } catch (...) {
        handle_exception("Unhandled non-standard client interceptor exception");
    }
}

void NanoRpcChannel::CallMethod(const google::protobuf::MethodDescriptor* method,
                                google::protobuf::RpcController* controller,
                                const google::protobuf::Message* request,
                                google::protobuf::Message* response,
                                google::protobuf::Closure* done) {
    auto* nano_ctrl = dynamic_cast<NanoRpcController*>(controller);
    const bool use_interceptors = has_interceptors_.load(std::memory_order_acquire);

    auto invoke_call = [&](NanoRpcController* eff_ctrl, google::protobuf::Closure* eff_done) {
        if (!use_interceptors) {
            start_async_call(method, controller, eff_ctrl, request, response, eff_done);
            return;
        }
        std::vector<std::shared_ptr<ClientInterceptor>> snap;
        {
            std::lock_guard<std::mutex> lock(interceptors_mtx_);
            snap = interceptors_;
        }
        if (snap.empty()) {
            start_async_call(method, controller, eff_ctrl, request, response, eff_done);
            return;
        }
        ClientInterceptorContext ictx{method, request, response, eff_ctrl, controller, endpoint_};
        ClientNext terminal = [&](google::protobuf::Closure* final_done) {
            start_async_call(method, controller, eff_ctrl, request, response, final_done);
        };
        invoke_client_interceptors(snap, 0, ictx, eff_done, terminal);
    };

    if (done == nullptr) {
        NanoRpcController fallback_ctrl;
        if (!nano_ctrl) {
            nano_ctrl = &fallback_ctrl;
        }
        SyncLatchClosure latch(acquire_thread_local_sync_state());
        invoke_call(nano_ctrl, &latch);
        latch.wait();
        if (controller && controller != nano_ctrl && nano_ctrl->Failed()) {
            controller->SetFailed(nano_ctrl->ErrorText());
        }
    } else {
        invoke_call(nano_ctrl, done);
    }
}

void NanoRpcChannel::start_async_call(const google::protobuf::MethodDescriptor* method,
                                      google::protobuf::RpcController* raw_ctrl,
                                      NanoRpcController* ctrl,
                                      const google::protobuf::Message* request,
                                      google::protobuf::Message* response,
                                      google::protobuf::Closure* done) {
    total_calls_.fetch_add(1, std::memory_order_relaxed);

    auto fail_early = [&](ErrorCode code, const std::string& reason) {
        if (ctrl) {
            ctrl->set_error(code, reason);
        } else if (raw_ctrl) {
            raw_ctrl->SetFailed(reason);
        }
        done->Run();
    };

    if (!gate_ || !gate_->try_enter()) {
        fail_early(ERR_NETWORK, "Channel stopped");
        return;
    }

    GateGuard gate_guard(gate_.get());

    if (stopped_.load(std::memory_order_acquire)) {
        gate_guard.release();
        fail_early(ERR_NETWORK, "Channel stopped");
        return;
    }

    if ((ctrl && ctrl->IsCanceled()) || (raw_ctrl && raw_ctrl->IsCanceled())) {
        gate_guard.release();
        fail_early(ERR_INTERNAL, "RPC canceled");
        return;
    }

    const Deadline now = std::chrono::steady_clock::now();
    const std::optional<Deadline> inherited_deadline = current_deadline();
    std::optional<Deadline> eff_deadline = inherited_deadline;
    const uint32_t local_timeout_ms = ctrl ? std::max<uint32_t>(ctrl->timeout_ms(), 1u) : 1000u;
    const bool explicit_timeout = ctrl ? ctrl->has_explicit_timeout() : false;

    if (ctrl && ctrl->has_deadline()) {
        const Deadline explicit_dl = *ctrl->deadline();
        eff_deadline = eff_deadline.has_value() ? std::min(*eff_deadline, explicit_dl)
                                                : explicit_dl;
    } else if (ctrl && ctrl->propagate_deadline()) {
        const Deadline local_dl = deadline_after_ms(local_timeout_ms, now);
        eff_deadline = eff_deadline.has_value() ? std::min(*eff_deadline, local_dl) : local_dl;
    } else if (inherited_deadline.has_value() && explicit_timeout) {
        const Deadline local_dl = deadline_after_ms(local_timeout_ms, now);
        eff_deadline = std::min(*eff_deadline, local_dl);
    }

    if (eff_deadline.has_value()) {
        if (ctrl) {
            ctrl->set_deadline(*eff_deadline);
        }
        if (remaining_ms_until(*eff_deadline, now) == 0) {
            gate_guard.release();
            fail_early(ERR_DEADLINE_EXCEEDED, "RPC deadline already exceeded");
            return;
        }
    }

    std::string serialized_req;
    if (!request->SerializeToString(&serialized_req)) {
        gate_guard.release();
        fail_early(ERR_BAD_REQUEST, "Failed to serialize Protobuf request");
        return;
    }
    if (serialized_req.size() > FrameCodec::kMaxBodySize) {
        gate_guard.release();
        fail_early(ERR_BAD_REQUEST, "Serialized request exceeds maximum frame body size");
        return;
    }

    const uint64_t req_id = next_req_id_.fetch_add(1, std::memory_order_relaxed);
    if (ctrl) {
        ctrl->set_request_id(req_id);
    }

    auto ctx = std::make_shared<CallContext>();
    ctx->channel = this;
    ctx->gate = gate_;
    ctx->req_id = req_id;
    ctx->start_tp = now;
    ctx->service_name = std::string(method->service()->name());
    ctx->method_name = std::string(method->name());
    ctx->req_body = std::move(serialized_req);
    ctx->response = response;
    ctx->raw_ctrl = raw_ctrl;
    ctx->ctrl = ctrl;
    ctx->done = done;
    ctx->timeout_ms = local_timeout_ms;
    ctx->has_explicit_timeout = explicit_timeout;
    ctx->deadline = eff_deadline;

    if (ctrl) {
        ctx->max_retries = ctrl->max_retries();
        ctx->backoff_ms = ctrl->retry_backoff_ms();
        ctx->idempotent = ctrl->idempotent();
        ctrl->clear_response_headers();
        if (!ctrl->trace_id().empty()) {
            ctx->trace_id = ctrl->trace_id();
        } else {
            const std::string_view inherited = log::current_trace_id();
            if (!inherited.empty()) {
                ctx->trace_id.assign(inherited.data(), inherited.size());
                ctrl->set_trace_id(ctx->trace_id);
            }
        }
        if (!ctrl->request_headers().empty()) {
            ctx->request_headers = ctrl->request_headers();
        }
    } else {
        const std::string_view inherited = log::current_trace_id();
        if (!inherited.empty()) {
            ctx->trace_id.assign(inherited.data(), inherited.size());
        }
    }
    ctx->timer_loop = pool_->timer_loop(req_id);

    if (!ctx->timer_loop) {
        gate_guard.release();
        fail_early(ERR_NETWORK, "ConnPool has no active I/O loop");
        return;
    }

    {
        auto& shard = shard_for(req_id);
        std::lock_guard<std::mutex> lock(shard.mtx);
        shard.map[req_id] = ctx;
    }

    if (ctrl && !ctrl->bind_cancel_target(ctx)) {
        auto& shard = shard_for(req_id);
        bool erased = false;
        {
            std::lock_guard<std::mutex> lock(shard.mtx);
            erased = (shard.map.erase(req_id) > 0);
        }
        if (erased) {
            fail_call(ctx, ERR_INTERNAL, "RPC canceled", &gate_guard);
        }
        return;
    }

    dispatch_attempt(ctx, &gate_guard);
}

void NanoRpcChannel::dispatch_attempt(const std::shared_ptr<CallContext>& ctx,
                                      GateGuard* active_guard) {
    uint32_t prev_attempt = 0;
    {
        std::lock_guard<std::mutex> lock(ctx->mtx);
        if (ctx->completed) {
            return;
        }
        prev_attempt = ctx->attempt;
    }

    uint32_t wait_conn_ms = 0;
    const uint32_t approx_attempt = prev_attempt + 1;
    if (ctx->deadline.has_value()) {
        const uint64_t rem_ms = remaining_ms_until(*ctx->deadline);
        if (rem_ms == 0) {
            auto& shard = shard_for(ctx->req_id);
            bool erased = false;
            {
                std::lock_guard<std::mutex> lock(shard.mtx);
                erased = (shard.map.erase(ctx->req_id) > 0);
            }
            if (erased) {
                total_timeouts_.fetch_add(1, std::memory_order_relaxed);
                fail_call(ctx, ERR_DEADLINE_EXCEEDED, "RPC deadline exceeded before attempt",
                          active_guard);
            }
            return;
        }
        if (approx_attempt == 1) {
            const uint64_t base_ms = ctx->has_explicit_timeout
                                         ? std::min<uint64_t>(ctx->timeout_ms, rem_ms)
                                         : rem_ms;
            wait_conn_ms = static_cast<uint32_t>(std::min<uint64_t>(base_ms / 2, 200u));
        }
    } else if (approx_attempt == 1) {
        wait_conn_ms = std::min<uint32_t>(ctx->timeout_ms / 2, 200u);
    }

    auto conn = pool_->acquire_connection(wait_conn_ms);
    const bool has_conn = (conn && conn->connected());

    std::string wire;
    std::string encode_err;
    bool canceled = false;
    bool deadline_exceeded = false;
    uint32_t cur_attempt = 0;
    net::TimerId tid = 0;
    net::EventLoop* target_loop = nullptr;
    net::Timestamp exp{};

    {
        std::lock_guard<std::mutex> lock(ctx->mtx);
        if (ctx->completed) {
            return;
        }
        if ((ctx->ctrl && ctx->ctrl->IsCanceled()) ||
            (ctx->raw_ctrl && ctx->raw_ctrl->IsCanceled())) {
            ctx->completed = true;
            ctx->finished_fast.store(true, std::memory_order_release);
            canceled = true;
            cur_attempt = ctx->attempt;
        } else {
            const Deadline now = std::chrono::steady_clock::now();
            uint64_t wire_timeout_ms = 0;
            if (ctx->deadline.has_value()) {
                const uint64_t rem_ms = remaining_ms_until(*ctx->deadline, now);
                if (rem_ms == 0) {
                    ctx->completed = true;
                    ctx->finished_fast.store(true, std::memory_order_release);
                    deadline_exceeded = true;
                    cur_attempt = ctx->attempt;
                } else {
                    wire_timeout_ms = ctx->has_explicit_timeout
                                          ? std::min<uint64_t>(ctx->timeout_ms, rem_ms)
                                          : rem_ms;
                    wire_timeout_ms = std::max<uint64_t>(wire_timeout_ms, 1u);
                }
            }

            if (!deadline_exceeded) {
                cur_attempt = ++ctx->attempt;
                RpcMeta meta;
                meta.set_msg_type(MSG_REQUEST);
                meta.set_service_name(ctx->service_name);
                meta.set_method_name(ctx->method_name);
                meta.set_attempt(cur_attempt);
                meta.set_idempotent(ctx->idempotent);
                meta.set_client_id(client_id_);
                if (!ctx->trace_id.empty()) {
                    meta.set_trace_id(ctx->trace_id);
                }
                if (wire_timeout_ms > 0) {
                    meta.set_timeout_ms(wire_timeout_ms);
                }
                if (!ctx->request_headers.empty()) {
                    auto* hdrs = meta.mutable_headers();
                    for (const auto& kv : ctx->request_headers) {
                        (*hdrs)[kv.first] = kv.second;
                    }
                }

                try {
                    wire = FrameCodec::encode(
                        ctx->req_id, meta, ctx->req_body, pool_->options().enable_crc);
                } catch (const std::exception& e) {
                    ctx->completed = true;
                    ctx->finished_fast.store(true, std::memory_order_release);
                    encode_err = e.what();
                }

                if (encode_err.empty()) {
                    target_loop = has_conn ? conn->get_loop() : pool_->timer_loop(ctx->req_id);
                    ctx->timer_loop = target_loop;
                    tid = net::TimerQueue::allocate_id();
                    ctx->timer_id = tid;
                    if (ctx->deadline.has_value()) {
                        if (ctx->has_explicit_timeout) {
                            const net::Timestamp attempt_exp =
                                net::TimerQueue::add_duration_clamped(
                                    now, std::chrono::milliseconds(ctx->timeout_ms));
                            exp = std::min(attempt_exp, *ctx->deadline);
                        } else {
                            exp = *ctx->deadline;
                        }
                    } else {
                        exp = net::TimerQueue::add_duration_clamped(
                            now, std::chrono::milliseconds(ctx->timeout_ms));
                    }
                }
            }
        }
    }

    if (canceled || deadline_exceeded || !encode_err.empty()) {
        auto& shard = shard_for(ctx->req_id);
        {
            std::lock_guard<std::mutex> lock(shard.mtx);
            shard.map.erase(ctx->req_id);
        }
        ErrorCode code = ERR_BAD_REQUEST;
        std::string reason = encode_err;
        if (canceled) {
            code = ERR_INTERNAL;
            reason = "RPC canceled";
        } else if (deadline_exceeded) {
            total_timeouts_.fetch_add(1, std::memory_order_relaxed);
            code = ERR_DEADLINE_EXCEEDED;
            reason = "RPC deadline exceeded before attempt";
        }
        if (ctx->ctrl) {
            ctx->ctrl->clear_cancel_target();
            ctx->ctrl->set_attempts_used(cur_attempt);
            ctx->ctrl->set_error(code, reason);
        } else if (ctx->raw_ctrl) {
            ctx->raw_ctrl->SetFailed(reason);
        }
        if (active_guard) {
            active_guard->release();
        }
        ctx->done->Run();
        return;
    }

    if (cur_attempt > 1) {
        total_retries_.fetch_add(1, std::memory_order_relaxed);
    }

    auto gate = gate_;
    std::weak_ptr<CallContext> weak_ctx = ctx;
    if (has_conn && target_loop) {
        // Fused timer arming + socket send on conn's own EventLoop:
        // Cuts cross-thread queue_in_loop calls in half and ensures response-side cancel_timer runs in-loop!
        const uint64_t req_id = ctx->req_id;
        target_loop->run_in_loop(
            [this, gate, weak_ctx, conn, target_loop, tid, exp, req_id, cur_attempt,
             buf = std::move(wire)]() mutable {
                if (!gate->try_enter()) {
                    return;
                }
                auto live = weak_ctx.lock();
                if (!live || live->finished_fast.load(std::memory_order_acquire)) {
                    gate->exit();
                    return;
                }
                target_loop->add_timer_with_id_in_loop(
                    tid, exp, [this, gate, req_id, cur_attempt] {
                        if (!gate->try_enter()) {
                            return;
                        }
                        handle_timeout(req_id, cur_attempt);
                    });
                conn->send(std::move(buf));
                gate->exit();
            });
    } else if (ctx->max_retries == 0 || !ctx->idempotent || !target_loop) {
        auto& shard = shard_for(ctx->req_id);
        bool erased = false;
        {
            std::lock_guard<std::mutex> lock(shard.mtx);
            erased = (shard.map.erase(ctx->req_id) > 0);
        }
        if (erased) {
            fail_call(ctx, ERR_NETWORK, "No healthy connection to RPC server", active_guard);
        }
    } else {
        const uint64_t req_id = ctx->req_id;
        target_loop->run_in_loop(
            [this, gate, weak_ctx, target_loop, tid, exp, req_id, cur_attempt] {
                if (!gate->try_enter()) {
                    return;
                }
                auto live = weak_ctx.lock();
                if (!live || live->finished_fast.load(std::memory_order_acquire)) {
                    gate->exit();
                    return;
                }
                target_loop->add_timer_with_id_in_loop(
                    tid, exp, [this, gate, req_id, cur_attempt] {
                        if (!gate->try_enter()) {
                            return;
                        }
                        handle_timeout(req_id, cur_attempt);
                    });
                gate->exit();
            });
    }
}

void NanoRpcChannel::on_inbound_frame(DecodedFrame&& frame) {
    GateGuard gate_guard(gate_.get());

    if (frame.meta.msg_type() != MSG_RESPONSE) {
        return;
    }

    std::shared_ptr<CallContext> ctx;
    {
        auto& shard = shard_for(frame.request_id);
        std::lock_guard<std::mutex> lock(shard.mtx);
        auto it = shard.map.find(frame.request_id);
        if (it == shard.map.end()) {
            return;
        }
        ctx = std::move(it->second);
        shard.map.erase(it);
    }

    net::TimerId tid = 0;
    net::EventLoop* timer_loop = nullptr;
    uint32_t attempts = 0;
    {
        std::lock_guard<std::mutex> lock(ctx->mtx);
        if (ctx->completed) {
            return;
        }
        ctx->completed = true;
        ctx->finished_fast.store(true, std::memory_order_release);
        tid = ctx->timer_id;
        ctx->timer_id = 0;
        timer_loop = ctx->timer_loop;
        attempts = ctx->attempt;
    }

    if (tid != 0 && timer_loop) {
        timer_loop->cancel_timer(tid);
    }

    const auto elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(
                                std::chrono::steady_clock::now() - ctx->start_tp)
                                .count();

    if (ctx->ctrl) {
        ctx->ctrl->clear_cancel_target();
        ctx->ctrl->set_attempts_used(attempts);
        ctx->ctrl->set_latency_us(static_cast<uint64_t>(std::max<int64_t>(elapsed_us, 0)));
        if (!frame.meta.trace_id().empty() && ctx->ctrl->trace_id().empty()) {
            ctx->ctrl->set_trace_id(frame.meta.trace_id());
        }
        if (frame.meta.headers_size() > 0) {
            for (const auto& kv : frame.meta.headers()) {
                ctx->ctrl->set_response_header(kv.first, kv.second);
            }
        }
    }

    if (frame.meta.error_code() != ERR_OK) {
        if (ctx->ctrl) {
            ctx->ctrl->set_error(frame.meta.error_code(), frame.meta.error_text());
        } else if (ctx->raw_ctrl) {
            ctx->raw_ctrl->SetFailed(frame.meta.error_text());
        }
    } else if (!ctx->response->ParseFromString(frame.body)) {
        if (ctx->ctrl) {
            ctx->ctrl->set_error(ERR_BAD_REQUEST, "Failed to parse Protobuf response payload");
        } else if (ctx->raw_ctrl) {
            ctx->raw_ctrl->SetFailed("Failed to parse Protobuf response payload");
        }
    } else if (ctx->ctrl) {
        ctx->ctrl->set_error(ERR_OK, "");
    }

    // Release gate before invoking user callback so callback may safely call shutdown().
    gate_guard.release();
    ctx->done->Run();
}

void NanoRpcChannel::handle_timeout(uint64_t req_id, uint32_t expected_attempt) {
    GateGuard gate_guard(gate_.get());

    std::shared_ptr<CallContext> ctx;
    {
        auto& shard = shard_for(req_id);
        std::lock_guard<std::mutex> lock(shard.mtx);
        auto it = shard.map.find(req_id);
        if (it == shard.map.end()) {
            return;
        }
        ctx = it->second;
    }

    bool retry_immediately = false;
    bool terminal_timeout = false;
    ErrorCode terminal_code = ERR_TIMEOUT;
    uint32_t attempts = 0;
    auto gate = gate_;

    {
        std::lock_guard<std::mutex> lock(ctx->mtx);
        if (ctx->completed || ctx->attempt != expected_attempt) {
            return;
        }
        ctx->timer_id = 0;
        const Deadline now = std::chrono::steady_clock::now();
        const bool deadline_expired =
            ctx->deadline.has_value() && remaining_ms_until(*ctx->deadline, now) == 0;
        const bool can_retry =
            !deadline_expired && (ctx->attempt <= ctx->max_retries) && ctx->idempotent &&
            !stopped_.load(std::memory_order_acquire);

        if (can_retry) {
            const uint32_t shift = std::min<uint32_t>(expected_attempt - 1, 5u);
            const uint32_t delay_ms = ctx->backoff_ms * (1u << shift);
            if (ctx->deadline.has_value() &&
                deadline_after_ms(delay_ms, now) >= *ctx->deadline) {
                ctx->completed = true;
                ctx->finished_fast.store(true, std::memory_order_release);
                attempts = ctx->attempt;
                terminal_timeout = true;
                terminal_code = ERR_DEADLINE_EXCEEDED;
            } else if (delay_ms == 0 || !ctx->timer_loop) {
                retry_immediately = true;
            } else {
                ctx->timer_id = ctx->timer_loop->run_after(
                    std::chrono::milliseconds(delay_ms),
                    [this, gate, ctx] {
                        if (!gate->try_enter()) {
                            return;
                        }
                        GateGuard lg(gate.get());
                        dispatch_attempt(ctx, &lg);
                    });
            }
        } else {
            ctx->completed = true;
            ctx->finished_fast.store(true, std::memory_order_release);
            attempts = ctx->attempt;
            terminal_timeout = true;
            if (deadline_expired ||
                (ctx->deadline.has_value() && !ctx->has_explicit_timeout)) {
                terminal_code = ERR_DEADLINE_EXCEEDED;
            }
        }
    }

    if (retry_immediately) {
        dispatch_attempt(ctx, &gate_guard);
        return;
    }

    if (terminal_timeout) {
        {
            auto& shard = shard_for(req_id);
            std::lock_guard<std::mutex> lock(shard.mtx);
            shard.map.erase(req_id);
        }
        total_timeouts_.fetch_add(1, std::memory_order_relaxed);
        const auto elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(
                                    std::chrono::steady_clock::now() - ctx->start_tp)
                                    .count();
        const std::string reason =
            (terminal_code == ERR_DEADLINE_EXCEEDED)
                ? ("RPC deadline exceeded after " + std::to_string(attempts) + " attempt(s)")
                : ("RPC timeout after " + std::to_string(attempts) + " attempt(s)");
        if (ctx->ctrl) {
            ctx->ctrl->clear_cancel_target();
            ctx->ctrl->set_attempts_used(attempts);
            ctx->ctrl->set_latency_us(static_cast<uint64_t>(std::max<int64_t>(elapsed_us, 0)));
            ctx->ctrl->set_error(terminal_code, reason);
        } else if (ctx->raw_ctrl) {
            ctx->raw_ctrl->SetFailed(reason);
        }
        gate_guard.release();
        ctx->done->Run();
    }
}

void NanoRpcChannel::cancel_in_flight(uint64_t req_id) {
    GateGuard gate_guard(gate_.get());

    std::shared_ptr<CallContext> ctx;
    {
        auto& shard = shard_for(req_id);
        std::lock_guard<std::mutex> lock(shard.mtx);
        auto it = shard.map.find(req_id);
        if (it == shard.map.end()) {
            return;
        }
        ctx = std::move(it->second);
        shard.map.erase(it);
    }
    fail_call(ctx, ERR_INTERNAL, "RPC canceled", &gate_guard);
}

void NanoRpcChannel::fail_call(const std::shared_ptr<CallContext>& ctx,
                               ErrorCode code,
                               const std::string& reason,
                               GateGuard* active_guard) {
    net::TimerId tid = 0;
    net::EventLoop* timer_loop = nullptr;
    uint32_t attempts = 0;
    {
        std::lock_guard<std::mutex> lock(ctx->mtx);
        if (ctx->completed) {
            return;
        }
        ctx->completed = true;
        ctx->finished_fast.store(true, std::memory_order_release);
        tid = ctx->timer_id;
        ctx->timer_id = 0;
        timer_loop = ctx->timer_loop;
        attempts = ctx->attempt;
    }
    if (tid != 0 && timer_loop) {
        timer_loop->cancel_timer(tid);
    }
    const auto elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(
                                std::chrono::steady_clock::now() - ctx->start_tp)
                                .count();
    if (ctx->ctrl) {
        ctx->ctrl->clear_cancel_target();
        ctx->ctrl->set_attempts_used(attempts);
        ctx->ctrl->set_latency_us(static_cast<uint64_t>(std::max<int64_t>(elapsed_us, 0)));
        ctx->ctrl->set_error(code, reason);
    } else if (ctx->raw_ctrl) {
        ctx->raw_ctrl->SetFailed(reason);
    }
    if (active_guard) {
        active_guard->release();
    }
    ctx->done->Run();
}

}  // namespace nanorpc::rpc

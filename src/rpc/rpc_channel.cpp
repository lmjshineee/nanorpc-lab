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

NanoRpcChannel::NanoRpcChannel(std::string server_ip,
                               uint16_t server_port,
                               ConnPoolOptions pool_opts)
    : client_id_(generate_client_id()),
      pool_(std::make_shared<ConnPool>(std::move(server_ip), server_port, pool_opts)),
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

    // Fail any remaining in-flight calls cleanly so callers never hang.
    std::vector<std::shared_ptr<CallContext>> remaining;
    for (auto& shard : shards_) {
        std::lock_guard<std::mutex> lock(shard.mtx);
        for (auto& kv : shard.map) {
            remaining.push_back(std::move(kv.second));
        }
        shard.map.clear();
    }
    for (auto& ctx : remaining) {
        fail_call(ctx, ERR_NETWORK, "NanoRpcChannel shutting down");
    }

    if (owns_pool_ && pool_) {
        pool_->stop();
    }
}

void NanoRpcChannel::CallMethod(const google::protobuf::MethodDescriptor* method,
                                google::protobuf::RpcController* controller,
                                const google::protobuf::Message* request,
                                google::protobuf::Message* response,
                                google::protobuf::Closure* done) {
    auto* nano_ctrl = dynamic_cast<NanoRpcController*>(controller);

    if (done == nullptr) {
        NanoRpcController fallback_ctrl;
        if (!nano_ctrl) {
            nano_ctrl = &fallback_ctrl;
        }
        SyncLatchClosure latch(acquire_thread_local_sync_state());
        start_async_call(method, controller, nano_ctrl, request, response, &latch);
        latch.wait();
        if (controller && controller != nano_ctrl && nano_ctrl->Failed()) {
            controller->SetFailed(nano_ctrl->ErrorText());
        }
    } else {
        start_async_call(method, controller, nano_ctrl, request, response, done);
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
    ctx->req_id = req_id;
    ctx->start_tp = std::chrono::steady_clock::now();
    ctx->service_name = std::string(method->service()->name());
    ctx->method_name = std::string(method->name());
    ctx->req_body = std::move(serialized_req);
    ctx->response = response;
    ctx->raw_ctrl = raw_ctrl;
    ctx->ctrl = ctrl;
    ctx->done = done;

    if (ctrl) {
        ctx->timeout_ms = std::max<uint32_t>(ctrl->timeout_ms(), 1u);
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

    const uint32_t approx_attempt = prev_attempt + 1;
    const uint32_t wait_conn_ms = (approx_attempt == 1)
                                      ? std::min<uint32_t>(ctx->timeout_ms / 2, 200u)
                                      : 0u;
    auto conn = pool_->acquire_connection(wait_conn_ms);
    const bool has_conn = (conn && conn->connected());

    std::string wire;
    std::string encode_err;
    bool canceled = false;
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
            canceled = true;
            cur_attempt = ctx->attempt;
        } else {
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
                encode_err = e.what();
            }

            if (encode_err.empty()) {
                target_loop = has_conn ? conn->get_loop() : pool_->timer_loop(ctx->req_id);
                ctx->timer_loop = target_loop;
                tid = net::TimerQueue::allocate_id();
                ctx->timer_id = tid;
                exp = net::TimerQueue::add_duration_clamped(
                    std::chrono::steady_clock::now(), std::chrono::milliseconds(ctx->timeout_ms));
            }
        }
    }

    if (canceled || !encode_err.empty()) {
        auto& shard = shard_for(ctx->req_id);
        {
            std::lock_guard<std::mutex> lock(shard.mtx);
            shard.map.erase(ctx->req_id);
        }
        const ErrorCode code = canceled ? ERR_INTERNAL : ERR_BAD_REQUEST;
        const std::string reason = canceled ? "RPC canceled" : encode_err;
        if (ctx->ctrl) {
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
    if (has_conn && target_loop) {
        // Fused timer arming + socket send on conn's own EventLoop:
        // Cuts cross-thread queue_in_loop calls in half and ensures response-side cancel_timer runs in-loop!
        const uint64_t req_id = ctx->req_id;
        target_loop->run_in_loop(
            [this, gate, conn, target_loop, tid, exp, req_id, cur_attempt,
             buf = std::move(wire)]() mutable {
                if (!gate->try_enter()) {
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
            if (active_guard) {
                active_guard->release();
            }
            fail_call(ctx, ERR_NETWORK, "No healthy connection to RPC server");
        }
    } else {
        const uint64_t req_id = ctx->req_id;
        target_loop->run_in_loop([this, gate, target_loop, tid, exp, req_id, cur_attempt] {
            if (!gate->try_enter()) {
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
    uint32_t attempts = 0;
    auto gate = gate_;

    {
        std::lock_guard<std::mutex> lock(ctx->mtx);
        if (ctx->completed || ctx->attempt != expected_attempt) {
            return;
        }
        ctx->timer_id = 0;
        const bool can_retry =
            (ctx->attempt <= ctx->max_retries) && ctx->idempotent &&
            !stopped_.load(std::memory_order_acquire);

        if (can_retry) {
            const uint32_t shift = std::min<uint32_t>(expected_attempt - 1, 5u);
            const uint32_t delay_ms = ctx->backoff_ms * (1u << shift);
            if (delay_ms == 0 || !ctx->timer_loop) {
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
            attempts = ctx->attempt;
            terminal_timeout = true;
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
            "RPC timeout after " + std::to_string(attempts) + " attempt(s)";
        if (ctx->ctrl) {
            ctx->ctrl->set_attempts_used(attempts);
            ctx->ctrl->set_latency_us(static_cast<uint64_t>(std::max<int64_t>(elapsed_us, 0)));
            ctx->ctrl->set_error(ERR_TIMEOUT, reason);
        } else if (ctx->raw_ctrl) {
            ctx->raw_ctrl->SetFailed(reason);
        }
        gate_guard.release();
        ctx->done->Run();
    }
}

void NanoRpcChannel::fail_call(const std::shared_ptr<CallContext>& ctx,
                               ErrorCode code,
                               const std::string& reason) {
    net::TimerId tid = 0;
    net::EventLoop* timer_loop = nullptr;
    uint32_t attempts = 0;
    {
        std::lock_guard<std::mutex> lock(ctx->mtx);
        if (ctx->completed) {
            return;
        }
        ctx->completed = true;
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
        ctx->ctrl->set_attempts_used(attempts);
        ctx->ctrl->set_latency_us(static_cast<uint64_t>(std::max<int64_t>(elapsed_us, 0)));
        ctx->ctrl->set_error(code, reason);
    } else if (ctx->raw_ctrl) {
        ctx->raw_ctrl->SetFailed(reason);
    }
    ctx->done->Run();
}

}  // namespace nanorpc::rpc

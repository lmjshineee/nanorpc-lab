#include "nanorpc/rpc/balanced_rpc_channel.hpp"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <queue>
#include <utility>

#include "nanorpc/log/async_logger.hpp"
#include "nanorpc/rpc/rpc_channel.hpp"

namespace nanorpc::rpc {

namespace {

constexpr int kMaxPickProbes = 32;

int64_t steady_now_ms() noexcept {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

bool is_circuit_breaker_fault(ErrorCode code) noexcept {
    return code == ERR_NETWORK || code == ERR_TIMEOUT || code == ERR_INTERNAL ||
           code == ERR_RATE_LIMITED;
}

// Self-deleting closure so per-attempt completion state stays alive until the
// inner NanoRpcChannel invokes done->Run() (possibly synchronously on failure).
class AttemptDoneClosure final : public google::protobuf::Closure {
public:
    explicit AttemptDoneClosure(std::function<void()> fn) : fn_(std::move(fn)) {}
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

}  // namespace

struct BalancedRpcChannel::EndpointState {
    std::string id;
    std::string host;
    uint16_t port{0};
    std::shared_ptr<NanoRpcChannel> channel;
    std::unique_ptr<CircuitBreaker> circuit_breaker;

    // Non-blocking shared dispatch gate: concurrent CallMethod calls increment
    // active_dispatches without serializing against each other, while
    // shutdown_endpoint waits for active_dispatches == 0 before calling
    // channel->shutdown() with zero locks held.
    std::mutex gate_mtx;
    std::condition_variable gate_cv;
    std::size_t active_dispatches{0};
    bool shutting_down{false};

    std::atomic<uint32_t> consecutive_failures{0};
    std::atomic<int64_t> ejected_at_ms{0};
    std::atomic<bool> ejected{false};
};

struct BalancedRpcChannel::AttemptInfo {
    std::shared_ptr<EndpointState> ep;
    std::shared_ptr<NanoRpcController> ctrl;
    // Non-null only when hedging is enabled for this call so concurrent legs
    // never race on the caller's response Message.
    std::unique_ptr<google::protobuf::Message> scratch_response;
    std::chrono::steady_clock::time_point start_tp;
    uint64_t probe_epoch{0};
    bool is_hedge{false};
    std::atomic<bool> canceled_by_hedge{false};
    std::atomic<bool> finished{false};

    // Defers synchronous inline completions from inner NanoRpcChannel::CallMethod
    // until after the caller exits the dispatch gate, ensuring user callbacks
    // and retries never run inside active_dispatches.
    std::mutex inline_mtx;
    bool in_call{true};
    bool completed_inline{false};
};

struct BalancedRpcChannel::BalancedCall final
    : public NanoRpcController::CancelTarget,
      public std::enable_shared_from_this<BalancedCall> {
    const google::protobuf::MethodDescriptor* method{nullptr};
    google::protobuf::RpcController* raw_ctrl{nullptr};
    NanoRpcController* ctrl{nullptr};
    const google::protobuf::Message* request{nullptr};
    google::protobuf::Message* response{nullptr};
    google::protobuf::Closure* done{nullptr};
    bool sync{false};

    uint32_t timeout_ms{1000};
    bool has_explicit_timeout{false};
    std::optional<Deadline> deadline;
    uint32_t max_retries{0};
    uint32_t backoff_ms{30};
    bool idempotent{true};
    uint32_t backup_request_ms{0};
    bool hedging_enabled{false};
    // Owned clones populated only when hedging_enabled == true so concurrent or
    // late-firing hedge timers never dereference caller stack Request/Response.
    std::unique_ptr<google::protobuf::Message> request_copy;
    std::unique_ptr<google::protobuf::Message> response_prototype;
    std::string trace_id;
    NanoRpcController::HeaderMap request_headers;

    std::chrono::steady_clock::time_point start_tp;

    std::atomic<bool> completed_fast{false};
    std::atomic<bool> canceled_flag{false};

    std::mutex mtx;
    uint32_t attempts{0};
    uint32_t pending_legs{0};
    uint32_t hedges_fired{0};
    uint32_t primary_gen{0};
    uint64_t first_req_id{0};
    std::string last_endpoint;
    std::vector<std::string> failed_endpoints;
    std::string response_trace_id;
    NanoRpcController::HeaderMap response_headers;
    std::vector<std::shared_ptr<AttemptInfo>> active_attempts;
    bool completed{false};

    std::mutex wait_mtx;
    std::condition_variable wait_cv;
    bool wait_done{false};

    // Must ONLY be called while holding `mtx` and when `!completed` (or checks atomic flag).
    bool is_canceled_locked() const noexcept {
        if (canceled_flag.load(std::memory_order_acquire)) {
            return true;
        }
        if (completed) {
            return false;
        }
        return (ctrl && ctrl->IsCanceled()) || (raw_ctrl && raw_ctrl->IsCanceled());
    }

    void on_cancel() override {
        canceled_flag.store(true, std::memory_order_release);
        std::vector<std::shared_ptr<NanoRpcController>> inners;
        {
            std::lock_guard<std::mutex> lock(mtx);
            if (completed) {
                return;
            }
            inners.reserve(active_attempts.size());
            for (const auto& a : active_attempts) {
                if (a && a->ctrl) {
                    inners.push_back(a->ctrl);
                }
            }
        }
        if (!inners.empty()) {
            for (auto& inner : inners) {
                inner->StartCancel();
            }
        } else {
            BalancedRpcChannel::finalize_call(
                shared_from_this(), ERR_INTERNAL, "RPC canceled");
        }
    }
};

struct BalancedRpcChannel::SchedulerState {
    struct Item {
        std::chrono::steady_clock::time_point due;
        uint64_t seq{0};
        std::function<void()> fn;
        std::function<void()> cancel;
    };

    struct Compare {
        bool operator()(const Item& a, const Item& b) const noexcept {
            if (a.due != b.due) {
                return a.due > b.due;
            }
            return a.seq > b.seq;
        }
    };

    std::mutex mu;
    std::condition_variable cv;
    std::priority_queue<Item, std::vector<Item>, Compare> queue;
    uint64_t next_seq{0};
    bool stopped{false};
};

BalancedRpcChannel::BalancedRpcChannel(std::shared_ptr<LoadBalancer> balancer,
                                       std::vector<EndpointConfig> endpoints,
                                       BalancedChannelOptions opts)
    : opts_(opts),
      lb_(std::move(balancer)) {
    if (!lb_) {
        lb_ = std::make_shared<RoundRobinBalancer>();
    }
    if (!std::isfinite(opts_.hedge_budget_ratio) || opts_.hedge_budget_ratio < 0.0) {
        opts_.hedge_budget_ratio = 0.10;
    }
    if (!std::isfinite(opts_.hedge_budget_max_tokens) || opts_.hedge_budget_max_tokens < 0.0) {
        opts_.hedge_budget_max_tokens = 10.0;
    }
    hedge_tokens_ = opts_.hedge_budget_max_tokens;

    update_endpoints(endpoints);

    scheduler_ = std::make_shared<SchedulerState>();
    scheduler_thread_ = std::thread(&BalancedRpcChannel::scheduler_loop, scheduler_);
    scheduler_tid_ = scheduler_thread_.get_id();
    scheduler_thread_started_.store(true, std::memory_order_release);
}

BalancedRpcChannel::~BalancedRpcChannel() {
    shutdown();
}

void BalancedRpcChannel::scheduler_loop(std::shared_ptr<SchedulerState> state) {
    std::unique_lock<std::mutex> lock(state->mu);
    while (true) {
        if (state->stopped) {
            auto pending = std::move(state->queue);
            state->queue = {};
            lock.unlock();
            while (!pending.empty()) {
                SchedulerState::Item item = pending.top();
                pending.pop();
                if (item.cancel) {
                    item.cancel();
                }
            }
            return;
        }
        if (state->queue.empty()) {
            state->cv.wait(lock);
            continue;
        }
        const auto now = std::chrono::steady_clock::now();
        const auto due = state->queue.top().due;
        if (due <= now) {
            SchedulerState::Item item = state->queue.top();
            state->queue.pop();
            lock.unlock();
            if (item.fn) {
                item.fn();
            }
            lock.lock();
            continue;
        }
        state->cv.wait_until(lock, due);
    }
}

void BalancedRpcChannel::shutdown_endpoint(const std::shared_ptr<EndpointState>& ep) {
    if (!ep) {
        return;
    }
    {
        std::unique_lock<std::mutex> lock(ep->gate_mtx);
        ep->shutting_down = true;
        ep->gate_cv.wait(lock, [&ep] { return ep->active_dispatches == 0; });
    }
    if (ep->channel) {
        ep->channel->shutdown();
    }
}

void BalancedRpcChannel::update_endpoints(const std::vector<EndpointConfig>& configs) {
    // Deduplicate configs by id (last occurrence wins) so duplicate entries
    // never cause an intermediate NanoRpcChannel to be destroyed under map_mtx_.
    std::vector<EndpointConfig> deduped;
    deduped.reserve(configs.size());
    std::unordered_map<std::string, std::size_t> pos_by_id;
    pos_by_id.reserve(configs.size());
    for (const auto& cfg : configs) {
        auto it = pos_by_id.find(cfg.id);
        if (it != pos_by_id.end()) {
            deduped[it->second] = cfg;
        } else {
            pos_by_id.emplace(cfg.id, deduped.size());
            deduped.push_back(cfg);
        }
    }

    std::vector<std::shared_ptr<EndpointState>> to_shutdown;
    {
        std::lock_guard<std::mutex> lock(map_mtx_);
        if (stopped_.load(std::memory_order_acquire)) {
            return;
        }

        std::unordered_map<std::string, std::shared_ptr<EndpointState>> next;
        next.reserve(deduped.size());

        for (const auto& cfg : deduped) {
            std::shared_ptr<EndpointState> state;
            auto old_it = channels_.find(cfg.id);
            if (old_it != channels_.end() && old_it->second->host == cfg.host &&
                old_it->second->port == cfg.port) {
                state = old_it->second;
                state->consecutive_failures.store(0, std::memory_order_relaxed);
                state->ejected.store(false, std::memory_order_relaxed);
                state->ejected_at_ms.store(0, std::memory_order_relaxed);
                if (state->circuit_breaker) {
                    state->circuit_breaker->reset();
                }
            } else {
                state = std::make_shared<EndpointState>();
                state->id = cfg.id;
                state->host = cfg.host;
                state->port = cfg.port;
                state->channel =
                    std::make_shared<NanoRpcChannel>(cfg.host, cfg.port, opts_.pool_opts);
                if (opts_.circuit_breaker.enabled) {
                    state->circuit_breaker =
                        std::make_unique<CircuitBreaker>(opts_.circuit_breaker);
                }
            }
            next[cfg.id] = std::move(state);
        }

        for (const auto& kv : channels_) {
            auto next_it = next.find(kv.first);
            if (next_it == next.end() || next_it->second != kv.second) {
                to_shutdown.push_back(kv.second);
            }
        }

        channels_ = std::move(next);
        lb_->update_endpoints(deduped);
    }

    // Never shut down inner channels while holding map_mtx_.
    for (auto& ep : to_shutdown) {
        shutdown_endpoint(ep);
    }
}

void BalancedRpcChannel::shutdown() {
    stopped_.store(true, std::memory_order_release);

    const bool on_scheduler_thread =
        scheduler_thread_started_.load(std::memory_order_acquire) &&
        std::this_thread::get_id() == scheduler_tid_;

    // Serialize teardown so concurrent shutdown()/destructor waits for completion.
    std::unique_lock<std::mutex> shutdown_lock(shutdown_mtx_, std::defer_lock);
    if (!on_scheduler_thread) {
        shutdown_lock.lock();
    } else if (!shutdown_lock.try_lock()) {
        return;
    }

    if (shutdown_done_.exchange(true, std::memory_order_acq_rel)) {
        return;
    }

    if (scheduler_) {
        {
            std::lock_guard<std::mutex> lock(scheduler_->mu);
            scheduler_->stopped = true;
        }
        scheduler_->cv.notify_all();
    }

    std::vector<std::shared_ptr<EndpointState>> endpoints;
    {
        std::lock_guard<std::mutex> lock(map_mtx_);
        endpoints.reserve(channels_.size());
        for (auto& kv : channels_) {
            endpoints.push_back(kv.second);
        }
        channels_.clear();
    }

    // Never hold map_mtx_ while shutting down inner channels (user completion
    // callbacks may run from channel shutdown).
    for (auto& ep : endpoints) {
        shutdown_endpoint(ep);
    }

    if (scheduler_thread_.joinable()) {
        if (on_scheduler_thread) {
            scheduler_thread_.detach();
        } else {
            scheduler_thread_.join();
        }
    }
}

std::optional<CircuitState> BalancedRpcChannel::circuit_state(
    const std::string& endpoint_id) const {
    std::lock_guard<std::mutex> lock(map_mtx_);
    auto it = channels_.find(endpoint_id);
    if (it == channels_.end() || !it->second || !it->second->circuit_breaker) {
        return std::nullopt;
    }
    return it->second->circuit_breaker->state();
}

std::optional<CircuitBreakerMetrics> BalancedRpcChannel::circuit_metrics(
    const std::string& endpoint_id) const {
    std::lock_guard<std::mutex> lock(map_mtx_);
    auto it = channels_.find(endpoint_id);
    if (it == channels_.end() || !it->second || !it->second->circuit_breaker) {
        return std::nullopt;
    }
    return it->second->circuit_breaker->snapshot();
}

void BalancedRpcChannel::recover_ejected_endpoints() {
    if (opts_.circuit_breaker.enabled) {
        const auto now = std::chrono::steady_clock::now();
        std::lock_guard<std::mutex> lock(map_mtx_);
        for (auto& kv : channels_) {
            auto& ep = kv.second;
            if (ep->circuit_breaker && ep->circuit_breaker->is_open_expired(now)) {
                lb_->set_healthy(ep->id, true);
            }
        }
        return;
    }

    if (opts_.unhealthy_failure_threshold == 0) {
        return;
    }
    const int64_t now = steady_now_ms();
    std::lock_guard<std::mutex> lock(map_mtx_);
    for (auto& kv : channels_) {
        auto& ep = kv.second;
        if (!ep->ejected.load(std::memory_order_relaxed)) {
            continue;
        }
        const int64_t ejected_at = ep->ejected_at_ms.load(std::memory_order_relaxed);
        if (ejected_at == 0) {
            continue;
        }
        if (now - ejected_at < static_cast<int64_t>(opts_.unhealthy_cooldown_ms)) {
            continue;
        }
        ep->ejected.store(false, std::memory_order_relaxed);
        ep->ejected_at_ms.store(0, std::memory_order_relaxed);
        ep->consecutive_failures.store(0, std::memory_order_relaxed);
        lb_->set_healthy(ep->id, true);
    }
}

bool BalancedRpcChannel::select_endpoint(const std::vector<std::string>& avoid_ids,
                                         const std::string& prefer_id,
                                         bool strict_avoid,
                                         std::shared_ptr<EndpointState>* out_ep,
                                         uint64_t* out_probe_epoch) {
    recover_ejected_endpoints();
    *out_ep = nullptr;
    *out_probe_epoch = 0;

    auto lookup_state = [this](const std::string& id) -> std::shared_ptr<EndpointState> {
        std::lock_guard<std::mutex> lock(map_mtx_);
        auto it = channels_.find(id);
        return (it != channels_.end()) ? it->second : nullptr;
    };

    const auto now = std::chrono::steady_clock::now();
    auto try_admit = [this, now](const std::shared_ptr<EndpointState>& st,
                                 uint64_t* epoch) -> bool {
        if (!st || !st->channel) {
            return false;
        }
        *epoch = 0;
        if (!st->circuit_breaker) {
            return true;
        }
        if (st->circuit_breaker->allow_request(epoch, now)) {
            return true;
        }
        if (st->circuit_breaker->state(now) == CircuitState::kOpen) {
            lb_->set_healthy(st->id, false);
        }
        return false;
    };

    if (!prefer_id.empty()) {
        std::shared_ptr<EndpointState> fallback;
        for (int i = 0; i < kMaxPickProbes; ++i) {
            auto ep = lb_->pick();
            if (!ep) {
                break;
            }
            auto st = lookup_state(ep->id);
            if (!st || !st->channel) {
                continue;
            }
            if (ep->id == prefer_id) {
                uint64_t epoch = 0;
                if (try_admit(st, &epoch)) {
                    *out_ep = std::move(st);
                    *out_probe_epoch = epoch;
                    return true;
                }
                continue;
            }
            if (!fallback) {
                fallback = std::move(st);
            }
        }
        if (fallback) {
            uint64_t epoch = 0;
            if (try_admit(fallback, &epoch)) {
                *out_ep = std::move(fallback);
                *out_probe_epoch = epoch;
                return true;
            }
        }
        return false;
    }

    auto is_avoided = [&avoid_ids](const std::string& id) {
        return std::find(avoid_ids.begin(), avoid_ids.end(), id) != avoid_ids.end();
    };

    std::shared_ptr<EndpointState> fallback;
    for (int i = 0; i < kMaxPickProbes; ++i) {
        auto ep = lb_->pick();
        if (!ep) {
            break;
        }
        auto st = lookup_state(ep->id);
        if (!st || !st->channel) {
            continue;
        }
        if (avoid_ids.empty() || !is_avoided(ep->id)) {
            uint64_t epoch = 0;
            if (try_admit(st, &epoch)) {
                *out_ep = std::move(st);
                *out_probe_epoch = epoch;
                return true;
            }
            continue;
        }
        if (!strict_avoid && !fallback) {
            fallback = std::move(st);
        }
    }

    if (!strict_avoid && fallback) {
        uint64_t epoch = 0;
        if (try_admit(fallback, &epoch)) {
            *out_ep = std::move(fallback);
            *out_probe_epoch = epoch;
            return true;
        }
    }
    return false;
}

void BalancedRpcChannel::credit_hedge_budget() {
    if (opts_.hedge_budget_max_tokens <= 0.0 || opts_.hedge_budget_ratio <= 0.0) {
        return;
    }
    std::lock_guard<std::mutex> lock(hedge_budget_mtx_);
    hedge_tokens_ = std::min(opts_.hedge_budget_max_tokens,
                             hedge_tokens_ + opts_.hedge_budget_ratio);
}

bool BalancedRpcChannel::consume_hedge_budget() {
    if (opts_.hedge_budget_max_tokens <= 0.0) {
        return true;
    }
    std::lock_guard<std::mutex> lock(hedge_budget_mtx_);
    if (hedge_tokens_ >= 1.0) {
        hedge_tokens_ -= 1.0;
        return true;
    }
    return false;
}

void BalancedRpcChannel::refund_hedge_budget() {
    if (opts_.hedge_budget_max_tokens <= 0.0) {
        return;
    }
    std::lock_guard<std::mutex> lock(hedge_budget_mtx_);
    hedge_tokens_ = std::min(opts_.hedge_budget_max_tokens, hedge_tokens_ + 1.0);
}

void BalancedRpcChannel::add_interceptor(std::shared_ptr<ClientInterceptor> interceptor) {
    if (!interceptor) {
        return;
    }
    std::lock_guard<std::mutex> lock(interceptors_mtx_);
    interceptors_.push_back(std::move(interceptor));
    has_interceptors_.store(true, std::memory_order_release);
}

void BalancedRpcChannel::invoke_client_interceptors(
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

void BalancedRpcChannel::dispatch_attempt(const std::shared_ptr<BalancedCall>& call,
                                          bool is_hedge,
                                          uint32_t expected_primary_gen) {
    if (call->completed_fast.load(std::memory_order_acquire)) {
        return;
    }
    if (stopped_.load(std::memory_order_acquire)) {
        if (!is_hedge) {
            finalize_call(call, ERR_NETWORK, "BalancedRpcChannel shutting down");
        }
        return;
    }
    if (call->deadline.has_value() && remaining_ms_until(*call->deadline) == 0) {
        if (!is_hedge) {
            finalize_call(call, ERR_DEADLINE_EXCEEDED, "RPC deadline exceeded before attempt");
        }
        return;
    }

    std::vector<std::string> avoid_ids;
    std::string prefer_id;
    bool canceled = false;
    {
        std::lock_guard<std::mutex> lock(call->mtx);
        if (call->completed) {
            return;
        }
        if (call->is_canceled_locked()) {
            canceled = true;
        } else if (is_hedge) {
            if (call->hedges_fired >= opts_.max_hedged_attempts || call->pending_legs == 0 ||
                call->primary_gen != expected_primary_gen) {
                return;
            }
            avoid_ids = call->failed_endpoints;
            for (const auto& active : call->active_attempts) {
                if (active && active->ep &&
                    std::find(avoid_ids.begin(), avoid_ids.end(), active->ep->id) ==
                        avoid_ids.end()) {
                    avoid_ids.push_back(active->ep->id);
                }
            }
        } else if (opts_.enable_failover) {
            avoid_ids = call->failed_endpoints;
        } else {
            prefer_id = call->last_endpoint;
        }
    }
    if (canceled) {
        if (!is_hedge) {
            finalize_call(call, ERR_INTERNAL, "RPC canceled");
        }
        return;
    }

    std::shared_ptr<EndpointState> ep_state;
    uint64_t probe_epoch = 0;
    if (!select_endpoint(avoid_ids, prefer_id, /*strict_avoid=*/is_hedge,
                         &ep_state, &probe_epoch)) {
        if (!is_hedge) {
            const std::string msg =
                opts_.circuit_breaker.enabled
                    ? "No healthy RPC endpoint available (circuit open or exhausted)"
                    : "No healthy RPC endpoint available";
            finalize_call(call, ERR_NETWORK, msg);
        }
        return;
    }

    auto release_probe_if_needed = [&] {
        if (probe_epoch != 0 && ep_state && ep_state->circuit_breaker) {
            ep_state->circuit_breaker->release_probe(probe_epoch);
            probe_epoch = 0;
        }
    };

    if (is_hedge) {
        if (!consume_hedge_budget()) {
            release_probe_if_needed();
            hedged_requests_throttled_.fetch_add(1, std::memory_order_relaxed);
            return;
        }
    }

    bool gate_rejected = false;
    {
        std::lock_guard<std::mutex> lock(ep_state->gate_mtx);
        if (stopped_.load(std::memory_order_acquire) || ep_state->shutting_down ||
            !ep_state->channel) {
            gate_rejected = true;
        } else {
            ++ep_state->active_dispatches;
        }
    }
    if (gate_rejected) {
        release_probe_if_needed();
        if (is_hedge) {
            refund_hedge_budget();
        } else {
            // Release ep_state->gate_mtx before running user completion callbacks.
            finalize_call(call, ERR_NETWORK, "BalancedRpcChannel shutting down");
        }
        return;
    }

    auto release_gate = [&] {
        std::lock_guard<std::mutex> lock(ep_state->gate_mtx);
        --ep_state->active_dispatches;
        if (ep_state->active_dispatches == 0 && ep_state->shutting_down) {
            ep_state->gate_cv.notify_all();
        }
    };

    auto attempt = std::make_shared<AttemptInfo>();
    attempt->ep = ep_state;
    attempt->ctrl = std::make_shared<NanoRpcController>();
    attempt->probe_epoch = probe_epoch;
    attempt->is_hedge = is_hedge;
    if (call->hedging_enabled && call->response_prototype) {
        attempt->scratch_response.reset(call->response_prototype->New());
    }

    uint32_t attempt_timeout_ms = call->timeout_ms;
    if (call->deadline.has_value()) {
        const uint64_t rem = remaining_ms_until(*call->deadline);
        if (rem == 0) {
            release_probe_if_needed();
            release_gate();
            if (is_hedge) {
                refund_hedge_budget();
            } else {
                finalize_call(call, ERR_DEADLINE_EXCEEDED, "RPC deadline exceeded before attempt");
            }
            return;
        }
        attempt->ctrl->set_deadline(*call->deadline);
        if (call->has_explicit_timeout) {
            attempt_timeout_ms =
                static_cast<uint32_t>(std::min<uint64_t>(attempt_timeout_ms, rem));
            attempt->ctrl->set_timeout_ms(attempt_timeout_ms);
        }
    } else {
        attempt->ctrl->set_timeout_ms(attempt_timeout_ms);
    }
    // Inner retries are always disabled so BalancedRpcChannel retains
    // control for latency/failure reporting, circuit breaking, and backend failover.
    attempt->ctrl->set_max_retries(0);
    attempt->ctrl->set_retry_backoff_ms(call->backoff_ms);
    attempt->ctrl->set_idempotent(call->idempotent);
    if (!call->trace_id.empty()) {
        attempt->ctrl->set_trace_id(call->trace_id);
    }
    if (!call->request_headers.empty()) {
        for (const auto& kv : call->request_headers) {
            attempt->ctrl->set_request_header(kv.first, kv.second);
        }
    }
    attempt->start_tp = std::chrono::steady_clock::now();

    bool aborted = false;
    bool already_completed = false;
    bool should_schedule_hedge = false;
    uint32_t hedge_gen = 0;
    {
        std::lock_guard<std::mutex> lock(call->mtx);
        if (call->completed) {
            aborted = true;
            already_completed = true;
        } else if (call->is_canceled_locked()) {
            aborted = true;
        } else if (is_hedge &&
                   (call->hedges_fired >= opts_.max_hedged_attempts || call->pending_legs == 0 ||
                    call->primary_gen != expected_primary_gen)) {
            aborted = true;
        } else {
            call->active_attempts.push_back(attempt);
            ++call->pending_legs;
            if (is_hedge) {
                ++call->hedges_fired;
            } else {
                hedge_gen = ++call->primary_gen;
                if (call->hedging_enabled && call->hedges_fired < opts_.max_hedged_attempts) {
                    should_schedule_hedge = true;
                }
            }
        }
    }
    if (aborted) {
        release_probe_if_needed();
        release_gate();
        if (is_hedge) {
            refund_hedge_budget();
        } else if (!already_completed) {
            finalize_call(call, ERR_INTERNAL, "RPC canceled");
        }
        return;
    }

    if (is_hedge) {
        hedged_requests_sent_.fetch_add(1, std::memory_order_relaxed);
    } else if (should_schedule_hedge) {
        const bool within_deadline =
            !call->deadline.has_value() ||
            deadline_after_ms(call->backup_request_ms, attempt->start_tp) < *call->deadline;
        if (within_deadline) {
            schedule_hedge(call, call->backup_request_ms, hedge_gen);
        }
    }

    const google::protobuf::Message* target_req =
        call->request_copy ? call->request_copy.get() : call->request;
    google::protobuf::Message* target_resp =
        attempt->scratch_response ? attempt->scratch_response.get() : call->response;

    lb_->report_start(ep_state->id);
    ep_state->channel->CallMethod(
        call->method,
        attempt->ctrl.get(),
        target_req,
        target_resp,
        new AttemptDoneClosure([this, call, attempt] {
            bool deferred = false;
            {
                std::lock_guard<std::mutex> lock(attempt->inline_mtx);
                if (attempt->in_call) {
                    attempt->completed_inline = true;
                    deferred = true;
                }
            }
            if (!deferred) {
                on_attempt_done(call, attempt);
            }
        }));

    bool run_inline_completion = false;
    {
        std::lock_guard<std::mutex> lock(attempt->inline_mtx);
        attempt->in_call = false;
        run_inline_completion = attempt->completed_inline;
    }

    release_gate();

    if (run_inline_completion) {
        on_attempt_done(call, attempt);
    }
}

void BalancedRpcChannel::record_failure(const std::shared_ptr<EndpointState>& ep) {
    if (opts_.unhealthy_failure_threshold == 0) {
        return;
    }
    const uint32_t failures =
        ep->consecutive_failures.fetch_add(1, std::memory_order_relaxed) + 1;
    if (failures >= opts_.unhealthy_failure_threshold) {
        bool expected = false;
        if (ep->ejected.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
            ep->ejected_at_ms.store(steady_now_ms(), std::memory_order_relaxed);
            lb_->set_healthy(ep->id, false);
        }
    }
}

void BalancedRpcChannel::on_attempt_done(const std::shared_ptr<BalancedCall>& call,
                                         const std::shared_ptr<AttemptInfo>& attempt) {
    if (attempt->finished.exchange(true, std::memory_order_acq_rel)) {
        return;
    }

    const auto now = std::chrono::steady_clock::now();
    const double latency_us =
        std::chrono::duration<double, std::micro>(now - attempt->start_tp).count();
    const uint64_t latency_us_u64 = static_cast<uint64_t>(std::max(0.0, latency_us));
    const ErrorCode code = attempt->ctrl->error_code();
    const std::string text = attempt->ctrl->ErrorText();
    const uint64_t req_id = attempt->ctrl->request_id();
    const bool ok = (code == ERR_OK);
    const bool canceled_by_hedge = attempt->canceled_by_hedge.load(std::memory_order_acquire);
    const std::string ep_id = attempt->ep->id;

    // Report load-balancer stats & circuit-breaker / health state first.
    // Never dereference call->ctrl here (call may already have completed).
    const bool call_canceled_fast = call->canceled_flag.load(std::memory_order_acquire);
    lb_->report_finish(ep_id, latency_us, ok || canceled_by_hedge);

    if (attempt->ep->circuit_breaker) {
        if (canceled_by_hedge || call_canceled_fast ||
            (!ok && !is_circuit_breaker_fault(code))) {
            attempt->ep->circuit_breaker->release_probe(attempt->probe_epoch);
        } else {
            const CircuitState next_state = attempt->ep->circuit_breaker->record_result(
                ok, latency_us_u64, attempt->probe_epoch, now);
            if (next_state == CircuitState::kOpen) {
                lb_->set_healthy(ep_id, false);
            } else if (next_state == CircuitState::kClosed) {
                lb_->set_healthy(ep_id, true);
            }
        }
    } else if (ok) {
        attempt->ep->consecutive_failures.store(0, std::memory_order_relaxed);
    } else if (!canceled_by_hedge && (code == ERR_NETWORK || code == ERR_TIMEOUT)) {
        record_failure(attempt->ep);
    }

    // Coordinate completion across primary and any concurrent hedged legs.
    bool won_call = false;
    bool cancel_and_finish = false;
    bool deadline_and_finish = false;
    bool wait_for_other_legs = false;
    uint32_t attempts_now = 0;
    uint64_t first_req_id = 0;
    std::string resp_trace_id;
    NanoRpcController::HeaderMap resp_headers;
    std::vector<std::shared_ptr<AttemptInfo>> losers;

    {
        std::lock_guard<std::mutex> lock(call->mtx);
        auto it = std::find(call->active_attempts.begin(), call->active_attempts.end(), attempt);
        if (it != call->active_attempts.end()) {
            call->active_attempts.erase(it);
        }
        if (call->pending_legs > 0) {
            --call->pending_legs;
        }
        if (call->first_req_id == 0 && req_id != 0) {
            call->first_req_id = req_id;
        }
        call->attempts += 1;
        attempts_now = call->attempts;

        if (call->completed) {
            return;
        }

        if (ok) {
            call->completed = true;
            call->completed_fast.store(true, std::memory_order_release);
            won_call = true;
            call->last_endpoint = ep_id;
            if (attempt->scratch_response && call->response) {
                call->response->CopyFrom(*attempt->scratch_response);
            }
            first_req_id = call->first_req_id;
            resp_trace_id = attempt->ctrl->trace_id();
            resp_headers = attempt->ctrl->response_headers();
            losers = std::move(call->active_attempts);
            call->active_attempts.clear();
        } else {
            if (std::find(call->failed_endpoints.begin(),
                          call->failed_endpoints.end(),
                          ep_id) == call->failed_endpoints.end()) {
                call->failed_endpoints.push_back(ep_id);
            }
            if (call->is_canceled_locked()) {
                if (call->hedging_enabled || call->pending_legs == 0) {
                    call->completed = true;
                    call->completed_fast.store(true, std::memory_order_release);
                    cancel_and_finish = true;
                    first_req_id = call->first_req_id;
                    resp_trace_id = attempt->ctrl->trace_id();
                    resp_headers = attempt->ctrl->response_headers();
                    losers = std::move(call->active_attempts);
                    call->active_attempts.clear();
                } else {
                    wait_for_other_legs = true;
                }
            } else if (code == ERR_DEADLINE_EXCEEDED &&
                       call->deadline.has_value() &&
                       remaining_ms_until(*call->deadline, now) == 0 &&
                       call->hedging_enabled) {
                call->completed = true;
                call->completed_fast.store(true, std::memory_order_release);
                deadline_and_finish = true;
                first_req_id = call->first_req_id;
                resp_trace_id = attempt->ctrl->trace_id();
                resp_headers = attempt->ctrl->response_headers();
                losers = std::move(call->active_attempts);
                call->active_attempts.clear();
            } else if (call->pending_legs > 0) {
                wait_for_other_legs = true;
            } else {
                call->last_endpoint = ep_id;
                call->response_trace_id = attempt->ctrl->trace_id();
                call->response_headers = attempt->ctrl->response_headers();
            }
        }
    }

    if (won_call) {
        if (attempt->is_hedge) {
            hedged_requests_won_.fetch_add(1, std::memory_order_relaxed);
        }
        for (auto& loser : losers) {
            if (loser && loser->ctrl) {
                loser->canceled_by_hedge.store(true, std::memory_order_release);
                loser->ctrl->StartCancel();
            }
        }
        complete_call_unlocked(call, ERR_OK, "", attempts_now, first_req_id,
                               std::move(resp_trace_id), std::move(resp_headers));
        return;
    }

    if (cancel_and_finish) {
        for (auto& loser : losers) {
            if (loser && loser->ctrl) {
                loser->canceled_by_hedge.store(true, std::memory_order_release);
                loser->ctrl->StartCancel();
            }
        }
        complete_call_unlocked(call, ERR_INTERNAL, "RPC canceled", attempts_now, first_req_id,
                               std::move(resp_trace_id), std::move(resp_headers));
        return;
    }

    if (deadline_and_finish) {
        for (auto& loser : losers) {
            if (loser && loser->ctrl) {
                loser->canceled_by_hedge.store(true, std::memory_order_release);
                loser->ctrl->StartCancel();
            }
        }
        complete_call_unlocked(call, ERR_DEADLINE_EXCEEDED, text, attempts_now, first_req_id,
                               std::move(resp_trace_id), std::move(resp_headers));
        return;
    }

    if (wait_for_other_legs) {
        return;
    }

    if (code == ERR_DEADLINE_EXCEEDED) {
        finalize_call(call, ERR_DEADLINE_EXCEEDED, text);
        return;
    }

    const bool transport_failure = (code == ERR_NETWORK || code == ERR_TIMEOUT);
    bool retry = false;
    bool canceled_now = false;
    bool deadline_hit = false;
    uint32_t delay_ms = 0;
    {
        std::lock_guard<std::mutex> lock(call->mtx);
        if (call->completed) {
            return;
        }
        if (call->is_canceled_locked()) {
            canceled_now = true;
        } else if (transport_failure && call->idempotent &&
                   attempts_now <= call->max_retries &&
                   !stopped_.load(std::memory_order_acquire)) {
            const uint32_t shift = std::min<uint32_t>(attempts_now - 1, 5u);
            delay_ms = call->backoff_ms * (1u << shift);
            if (call->deadline.has_value() &&
                (remaining_ms_until(*call->deadline, now) == 0 ||
                 deadline_after_ms(delay_ms, now) >= *call->deadline)) {
                deadline_hit = true;
            } else {
                retry = true;
            }
        } else if (call->deadline.has_value() && remaining_ms_until(*call->deadline, now) == 0) {
            deadline_hit = true;
        }
    }

    if (canceled_now) {
        finalize_call(call, ERR_INTERNAL, "RPC canceled");
        return;
    }

    if (deadline_hit) {
        finalize_call(call, ERR_DEADLINE_EXCEEDED, "RPC deadline exceeded");
        return;
    }

    if (retry) {
        if (!schedule_retry(call, delay_ms)) {
            finalize_call(call, ERR_NETWORK, "BalancedRpcChannel shutting down");
        }
        return;
    }
    finalize_call(call, code, text);
}

bool BalancedRpcChannel::schedule_retry(const std::shared_ptr<BalancedCall>& call,
                                        uint32_t delay_ms) {
    auto state = scheduler_;
    if (!state) {
        return false;
    }

    SchedulerState::Item item;
    item.due = std::chrono::steady_clock::now() + std::chrono::milliseconds(delay_ms);
    item.fn = [this, call] { dispatch_attempt(call, /*is_hedge=*/false); };
    item.cancel = [call] {
        BalancedRpcChannel::finalize_call(call, ERR_NETWORK, "BalancedRpcChannel shutting down");
    };

    {
        std::lock_guard<std::mutex> lock(state->mu);
        if (state->stopped) {
            return false;
        }
        item.seq = ++state->next_seq;
        state->queue.push(std::move(item));
    }
    state->cv.notify_all();
    return true;
}

bool BalancedRpcChannel::schedule_hedge(const std::shared_ptr<BalancedCall>& call,
                                        uint32_t delay_ms,
                                        uint32_t primary_gen) {
    auto state = scheduler_;
    if (!state) {
        return false;
    }

    SchedulerState::Item item;
    item.due = std::chrono::steady_clock::now() + std::chrono::milliseconds(delay_ms);
    std::weak_ptr<BalancedCall> weak_call = call;
    item.fn = [this, weak_call, primary_gen] {
        if (auto live = weak_call.lock()) {
            dispatch_attempt(live, /*is_hedge=*/true, primary_gen);
        }
    };
    // Empty cancel hook: shutdown fails the primary leg via endpoint shutdown.

    {
        std::lock_guard<std::mutex> lock(state->mu);
        if (state->stopped) {
            return false;
        }
        item.seq = ++state->next_seq;
        state->queue.push(std::move(item));
    }
    state->cv.notify_all();
    return true;
}

void BalancedRpcChannel::complete_call_unlocked(const std::shared_ptr<BalancedCall>& call,
                                                ErrorCode code,
                                                const std::string& text,
                                                uint32_t attempts,
                                                uint64_t first_req_id,
                                                std::string response_trace_id,
                                                NanoRpcController::HeaderMap response_headers) {
    const auto elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(
                                std::chrono::steady_clock::now() - call->start_tp)
                                .count();
    if (call->ctrl) {
        call->ctrl->clear_cancel_target();
        call->ctrl->set_attempts_used(attempts);
        call->ctrl->set_latency_us(static_cast<uint64_t>(std::max<int64_t>(elapsed_us, 0)));
        call->ctrl->set_request_id(first_req_id);
        if (!response_trace_id.empty() && call->ctrl->trace_id().empty()) {
            call->ctrl->set_trace_id(std::move(response_trace_id));
        }
        if (!response_headers.empty()) {
            for (auto& kv : response_headers) {
                call->ctrl->set_response_header(kv.first, std::move(kv.second));
            }
        }
        call->ctrl->set_error(code, text);
    } else if (call->raw_ctrl && code != ERR_OK) {
        call->raw_ctrl->SetFailed(text);
    }

    if (call->done) {
        google::protobuf::Closure* done = call->done;
        done->Run();
    } else {
        {
            std::lock_guard<std::mutex> lock(call->wait_mtx);
            call->wait_done = true;
        }
        call->wait_cv.notify_all();
    }
}

void BalancedRpcChannel::finalize_call(const std::shared_ptr<BalancedCall>& call,
                                       ErrorCode code,
                                       const std::string& text) {
    uint32_t attempts = 0;
    uint64_t first_req_id = 0;
    std::string response_trace_id;
    NanoRpcController::HeaderMap response_headers;
    {
        std::lock_guard<std::mutex> lock(call->mtx);
        if (call->completed) {
            return;
        }
        call->completed = true;
        call->completed_fast.store(true, std::memory_order_release);
        attempts = call->attempts;
        first_req_id = call->first_req_id;
        response_trace_id = std::move(call->response_trace_id);
        response_headers = std::move(call->response_headers);
    }
    complete_call_unlocked(call, code, text, attempts, first_req_id,
                           std::move(response_trace_id), std::move(response_headers));
}

void BalancedRpcChannel::start_balanced_call(const google::protobuf::MethodDescriptor* method,
                                             google::protobuf::RpcController* raw_ctrl,
                                             NanoRpcController* nano_ctrl,
                                             const google::protobuf::Message* request,
                                             google::protobuf::Message* response,
                                             google::protobuf::Closure* done) {
    const Deadline now = std::chrono::steady_clock::now();
    const std::optional<Deadline> inherited_deadline = current_deadline();
    std::optional<Deadline> eff_deadline = inherited_deadline;
    const uint32_t local_timeout_ms =
        nano_ctrl ? std::max<uint32_t>(nano_ctrl->timeout_ms(), 1u) : 1000u;
    const bool explicit_timeout = nano_ctrl ? nano_ctrl->has_explicit_timeout() : false;

    if (nano_ctrl && nano_ctrl->has_deadline()) {
        const Deadline explicit_dl = *nano_ctrl->deadline();
        eff_deadline = eff_deadline.has_value() ? std::min(*eff_deadline, explicit_dl)
                                                : explicit_dl;
    } else if (nano_ctrl && nano_ctrl->propagate_deadline()) {
        const Deadline local_dl = deadline_after_ms(local_timeout_ms, now);
        eff_deadline = eff_deadline.has_value() ? std::min(*eff_deadline, local_dl) : local_dl;
    } else if (inherited_deadline.has_value() && explicit_timeout) {
        const Deadline local_dl = deadline_after_ms(local_timeout_ms, now);
        eff_deadline = std::min(*eff_deadline, local_dl);
    }

    if (eff_deadline.has_value()) {
        if (nano_ctrl) {
            nano_ctrl->set_deadline(*eff_deadline);
        }
        if (remaining_ms_until(*eff_deadline, now) == 0) {
            if (nano_ctrl) {
                nano_ctrl->set_error(ERR_DEADLINE_EXCEEDED, "RPC deadline already exceeded");
            } else if (raw_ctrl) {
                raw_ctrl->SetFailed("RPC deadline already exceeded");
            }
            done->Run();
            return;
        }
    }

    auto call = std::make_shared<BalancedCall>();
    call->method = method;
    call->raw_ctrl = raw_ctrl;
    call->ctrl = nano_ctrl;
    call->request = request;
    call->response = response;
    call->done = done;
    call->sync = false;
    call->start_tp = now;
    call->deadline = eff_deadline;
    call->has_explicit_timeout = explicit_timeout;
    if (nano_ctrl) {
        call->timeout_ms = local_timeout_ms;
        call->max_retries = nano_ctrl->max_retries();
        call->backoff_ms = nano_ctrl->retry_backoff_ms();
        call->idempotent = nano_ctrl->idempotent();
        call->backup_request_ms = nano_ctrl->backup_request_ms();
        call->hedging_enabled =
            (call->backup_request_ms > 0) && call->idempotent && (opts_.max_hedged_attempts > 0);
        if (call->hedging_enabled) {
            if (request) {
                call->request_copy.reset(request->New());
                call->request_copy->CopyFrom(*request);
            }
            if (response) {
                call->response_prototype.reset(response->New());
            }
        }
        nano_ctrl->clear_response_headers();
        if (!nano_ctrl->trace_id().empty()) {
            call->trace_id = nano_ctrl->trace_id();
        } else {
            const std::string_view inherited = log::current_trace_id();
            if (!inherited.empty()) {
                call->trace_id.assign(inherited.data(), inherited.size());
                nano_ctrl->set_trace_id(call->trace_id);
            }
        }
        if (!nano_ctrl->request_headers().empty()) {
            call->request_headers = nano_ctrl->request_headers();
        }
        if (!nano_ctrl->bind_cancel_target(call)) {
            call->canceled_flag.store(true, std::memory_order_release);
            finalize_call(call, ERR_INTERNAL, "RPC canceled");
            return;
        }
    } else {
        const std::string_view inherited = log::current_trace_id();
        if (!inherited.empty()) {
            call->trace_id.assign(inherited.data(), inherited.size());
        }
    }

    credit_hedge_budget();
    dispatch_attempt(call, /*is_hedge=*/false);
}

void BalancedRpcChannel::CallMethod(const google::protobuf::MethodDescriptor* method,
                                    google::protobuf::RpcController* controller,
                                    const google::protobuf::Message* request,
                                    google::protobuf::Message* response,
                                    google::protobuf::Closure* done) {
    NanoRpcController fallback_ctrl;
    NanoRpcController* nano_ctrl = dynamic_cast<NanoRpcController*>(controller);
    const bool use_interceptors = has_interceptors_.load(std::memory_order_acquire);

    auto invoke_call = [&](NanoRpcController* eff_ctrl, google::protobuf::Closure* eff_done) {
        if (!use_interceptors) {
            start_balanced_call(method, controller, eff_ctrl, request, response, eff_done);
            return;
        }
        std::vector<std::shared_ptr<ClientInterceptor>> snap;
        {
            std::lock_guard<std::mutex> lock(interceptors_mtx_);
            snap = interceptors_;
        }
        if (snap.empty()) {
            start_balanced_call(method, controller, eff_ctrl, request, response, eff_done);
            return;
        }
        ClientInterceptorContext ictx{method, request, response, eff_ctrl, controller, "balanced"};
        ClientNext terminal = [&](google::protobuf::Closure* final_done) {
            start_balanced_call(method, controller, eff_ctrl, request, response, final_done);
        };
        invoke_client_interceptors(snap, 0, ictx, eff_done, terminal);
    };

    if (done == nullptr) {
        if (!nano_ctrl) {
            nano_ctrl = &fallback_ctrl;
        }
        struct SyncWait {
            std::mutex mtx;
            std::condition_variable cv;
            bool done{false};
        };
        auto wait_state = std::make_shared<SyncWait>();
        auto* latch = new AttemptDoneClosure([wait_state] {
            {
                std::lock_guard<std::mutex> lock(wait_state->mtx);
                wait_state->done = true;
            }
            wait_state->cv.notify_all();
        });
        invoke_call(nano_ctrl, latch);
        {
            std::unique_lock<std::mutex> lock(wait_state->mtx);
            wait_state->cv.wait(lock, [&wait_state] { return wait_state->done; });
        }
        if (controller && controller != nano_ctrl && nano_ctrl->Failed()) {
            controller->SetFailed(nano_ctrl->ErrorText());
        }
    } else {
        invoke_call(nano_ctrl, done);
    }
}

}  // namespace nanorpc::rpc

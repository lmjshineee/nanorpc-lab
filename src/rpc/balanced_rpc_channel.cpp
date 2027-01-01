#include "nanorpc/rpc/balanced_rpc_channel.hpp"

#include <algorithm>
#include <chrono>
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
    std::chrono::steady_clock::time_point start_tp;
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
    std::string trace_id;
    NanoRpcController::HeaderMap request_headers;

    std::chrono::steady_clock::time_point start_tp;

    std::mutex mtx;
    uint32_t attempts{0};
    uint64_t first_req_id{0};
    std::string last_endpoint;
    std::vector<std::string> failed_endpoints;
    std::string response_trace_id;
    NanoRpcController::HeaderMap response_headers;
    std::shared_ptr<NanoRpcController> active_attempt_ctrl;
    bool completed{false};

    std::mutex wait_mtx;
    std::condition_variable wait_cv;
    bool wait_done{false};

    bool is_canceled() const noexcept {
        return (ctrl && ctrl->IsCanceled()) || (raw_ctrl && raw_ctrl->IsCanceled());
    }

    void on_cancel() override {
        std::shared_ptr<NanoRpcController> inner;
        {
            std::lock_guard<std::mutex> lock(mtx);
            inner = active_attempt_ctrl;
        }
        if (inner) {
            inner->StartCancel();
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
            } else {
                state = std::make_shared<EndpointState>();
                state->id = cfg.id;
                state->host = cfg.host;
                state->port = cfg.port;
                state->channel =
                    std::make_shared<NanoRpcChannel>(cfg.host, cfg.port, opts_.pool_opts);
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

void BalancedRpcChannel::recover_ejected_endpoints() {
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

std::shared_ptr<Endpoint> BalancedRpcChannel::pick_endpoint(
    const std::vector<std::string>& avoid_ids,
    const std::string& prefer_id) {
    recover_ejected_endpoints();

    if (!prefer_id.empty()) {
        std::shared_ptr<Endpoint> first;
        for (int i = 0; i < kMaxPickProbes; ++i) {
            auto ep = lb_->pick();
            if (!ep) {
                return first;
            }
            if (!first) {
                first = ep;
            }
            if (ep->id == prefer_id) {
                return ep;
            }
        }
        return first;
    }

    if (avoid_ids.empty()) {
        return lb_->pick();
    }

    auto is_avoided = [&avoid_ids](const std::string& id) {
        return std::find(avoid_ids.begin(), avoid_ids.end(), id) != avoid_ids.end();
    };

    std::shared_ptr<Endpoint> fallback;
    for (int i = 0; i < kMaxPickProbes; ++i) {
        auto ep = lb_->pick();
        if (!ep) {
            return nullptr;
        }
        if (!is_avoided(ep->id)) {
            return ep;
        }
        if (!fallback) {
            fallback = ep;
        }
    }
    return fallback;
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
    interceptors[idx]->intercept(
        ictx, done,
        [this, &interceptors, idx, &ictx, &terminal](google::protobuf::Closure* next_done) {
            invoke_client_interceptors(interceptors, idx + 1, ictx, next_done, terminal);
        });
}

void BalancedRpcChannel::dispatch_attempt(const std::shared_ptr<BalancedCall>& call) {
    if (stopped_.load(std::memory_order_acquire)) {
        finalize_call(call, ERR_NETWORK, "BalancedRpcChannel shutting down");
        return;
    }
    if (call->is_canceled()) {
        finalize_call(call, ERR_INTERNAL, "RPC canceled");
        return;
    }
    if (call->deadline.has_value() && remaining_ms_until(*call->deadline) == 0) {
        finalize_call(call, ERR_DEADLINE_EXCEEDED, "RPC deadline exceeded before attempt");
        return;
    }
    {
        std::lock_guard<std::mutex> lock(call->mtx);
        if (call->completed) {
            return;
        }
    }

    std::vector<std::string> avoid_ids;
    std::string prefer_id;
    {
        std::lock_guard<std::mutex> lock(call->mtx);
        if (opts_.enable_failover) {
            avoid_ids = call->failed_endpoints;
        } else {
            prefer_id = call->last_endpoint;
        }
    }

    std::shared_ptr<Endpoint> picked;
    std::shared_ptr<EndpointState> ep_state;
    for (int round = 0; round < 4; ++round) {
        picked = pick_endpoint(avoid_ids, prefer_id);
        if (!picked) {
            break;
        }
        std::lock_guard<std::mutex> lock(map_mtx_);
        auto it = channels_.find(picked->id);
        if (it != channels_.end()) {
            ep_state = it->second;
            break;
        }
    }
    if (!picked || !ep_state || !ep_state->channel) {
        finalize_call(call, ERR_NETWORK, "No healthy RPC endpoint available");
        return;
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
        // Release ep_state->gate_mtx before running user completion callbacks to avoid self-deadlock.
        finalize_call(call, ERR_NETWORK, "BalancedRpcChannel shutting down");
        return;
    }

    auto attempt = std::make_shared<AttemptInfo>();
    attempt->ep = ep_state;
    attempt->ctrl = std::make_shared<NanoRpcController>();
    uint32_t attempt_timeout_ms = call->timeout_ms;
    if (call->deadline.has_value()) {
        const uint64_t rem = remaining_ms_until(*call->deadline);
        if (rem == 0) {
            {
                std::lock_guard<std::mutex> lock(ep_state->gate_mtx);
                --ep_state->active_dispatches;
                if (ep_state->active_dispatches == 0 && ep_state->shutting_down) {
                    ep_state->gate_cv.notify_all();
                }
            }
            finalize_call(call, ERR_DEADLINE_EXCEEDED, "RPC deadline exceeded before attempt");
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
    // control for latency/failure reporting and backend failover.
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
    {
        std::lock_guard<std::mutex> lock(call->mtx);
        if (call->completed || call->is_canceled()) {
            aborted = true;
        } else {
            call->active_attempt_ctrl = attempt->ctrl;
        }
    }
    if (aborted) {
        {
            std::lock_guard<std::mutex> lock(ep_state->gate_mtx);
            --ep_state->active_dispatches;
            if (ep_state->active_dispatches == 0 && ep_state->shutting_down) {
                ep_state->gate_cv.notify_all();
            }
        }
        finalize_call(call, ERR_INTERNAL, "RPC canceled");
        return;
    }

    lb_->report_start(ep_state->id);
    ep_state->channel->CallMethod(
        call->method,
        attempt->ctrl.get(),
        call->request,
        call->response,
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

    {
        std::lock_guard<std::mutex> lock(ep_state->gate_mtx);
        --ep_state->active_dispatches;
        if (ep_state->active_dispatches == 0 && ep_state->shutting_down) {
            ep_state->gate_cv.notify_all();
        }
    }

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
    const ErrorCode code = attempt->ctrl->error_code();
    const std::string text = attempt->ctrl->ErrorText();
    const uint64_t req_id = attempt->ctrl->request_id();
    const bool ok = (code == ERR_OK);
    const std::string ep_id = attempt->ep->id;

    uint32_t attempts_now = 0;
    {
        std::lock_guard<std::mutex> lock(call->mtx);
        if (call->first_req_id == 0 && req_id != 0) {
            call->first_req_id = req_id;
        }
        call->attempts += 1;
        attempts_now = call->attempts;
        call->last_endpoint = ep_id;
        call->response_trace_id = attempt->ctrl->trace_id();
        call->response_headers = attempt->ctrl->response_headers();
        if (call->active_attempt_ctrl == attempt->ctrl) {
            call->active_attempt_ctrl.reset();
        }
        if (!ok) {
            if (std::find(call->failed_endpoints.begin(),
                          call->failed_endpoints.end(),
                          ep_id) == call->failed_endpoints.end()) {
                call->failed_endpoints.push_back(ep_id);
            }
        }
    }

    lb_->report_finish(ep_id, latency_us, ok);

    if (ok) {
        attempt->ep->consecutive_failures.store(0, std::memory_order_relaxed);
        finalize_call(call, ERR_OK, "");
        return;
    }

    if (code == ERR_DEADLINE_EXCEEDED) {
        finalize_call(call, ERR_DEADLINE_EXCEEDED, text);
        return;
    }

    const bool transport_failure = (code == ERR_NETWORK || code == ERR_TIMEOUT);
    if (transport_failure) {
        record_failure(attempt->ep);
    }

    if (call->is_canceled()) {
        finalize_call(call, ERR_INTERNAL, "RPC canceled");
        return;
    }

    bool retry = false;
    bool deadline_hit = false;
    uint32_t delay_ms = 0;
    {
        std::lock_guard<std::mutex> lock(call->mtx);
        if (!call->completed && transport_failure && call->idempotent &&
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
    item.fn = [this, call] { dispatch_attempt(call); };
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
        attempts = call->attempts;
        first_req_id = call->first_req_id;
        response_trace_id = std::move(call->response_trace_id);
        response_headers = std::move(call->response_headers);
    }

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
            finalize_call(call, ERR_INTERNAL, "RPC canceled");
            return;
        }
    } else {
        const std::string_view inherited = log::current_trace_id();
        if (!inherited.empty()) {
            call->trace_id.assign(inherited.data(), inherited.size());
        }
    }

    dispatch_attempt(call);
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

#include "nanorpc/rpc/metrics.hpp"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <exception>
#include <limits>
#include <sstream>
#include <utility>

namespace nanorpc::rpc {

namespace {

constexpr uint64_t kUnsetMin = std::numeric_limits<uint64_t>::max();

std::size_t status_slot_for(ErrorCode code) noexcept {
    const int raw = static_cast<int>(code);
    if (raw >= 0 && static_cast<std::size_t>(raw) < MethodMetrics::kStatusSlots - 1) {
        return static_cast<std::size_t>(raw);
    }
    return MethodMetrics::kStatusSlots - 1;
}

std::string escape_prometheus_label(std::string_view raw) {
    std::string out;
    out.reserve(raw.size());
    for (char ch : raw) {
        if (ch == '\\') {
            out += "\\\\";
        } else if (ch == '"') {
            out += "\\\"";
        } else if (ch == '\n') {
            out += "\\n";
        } else {
            out.push_back(ch);
        }
    }
    return out;
}

class ClientMetricsClosure final : public google::protobuf::Closure {
public:
    ClientMetricsClosure(std::shared_ptr<MethodMetrics> metrics,
                         NanoRpcController* ctrl,
                         google::protobuf::RpcController* raw_ctrl,
                         std::chrono::steady_clock::time_point start_tp,
                         google::protobuf::Closure* inner_done) noexcept
        : metrics_(std::move(metrics)),
          ctrl_(ctrl),
          raw_ctrl_(raw_ctrl),
          start_tp_(start_tp),
          inner_done_(inner_done) {}

    void Run() override {
        const auto elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(
                                    std::chrono::steady_clock::now() - start_tp_)
                                    .count();
        ErrorCode code = ERR_OK;
        if (ctrl_) {
            code = ctrl_->error_code();
            if (code == ERR_OK && ctrl_->Failed()) {
                code = ERR_INTERNAL;
            }
        } else if (raw_ctrl_ && raw_ctrl_->Failed()) {
            code = ERR_INTERNAL;
        }
        if (metrics_) {
            metrics_->dec_in_flight();
            metrics_->record(code, static_cast<uint64_t>(std::max<int64_t>(elapsed_us, 0)));
        }
        google::protobuf::Closure* next_done = inner_done_;
        delete this;
        if (next_done) {
            next_done->Run();
        }
    }

private:
    std::shared_ptr<MethodMetrics> metrics_;
    NanoRpcController* ctrl_{nullptr};
    google::protobuf::RpcController* raw_ctrl_{nullptr};
    std::chrono::steady_clock::time_point start_tp_;
    google::protobuf::Closure* inner_done_{nullptr};
};

}  // namespace

const char* metric_role_name(MetricRole role) noexcept {
    return role == MetricRole::kServer ? "server" : "client";
}

const char* error_code_name(ErrorCode code) noexcept {
    switch (code) {
        case ERR_OK: return "ERR_OK";
        case ERR_BAD_REQUEST: return "ERR_BAD_REQUEST";
        case ERR_SERVICE_NOT_FOUND: return "ERR_SERVICE_NOT_FOUND";
        case ERR_METHOD_NOT_FOUND: return "ERR_METHOD_NOT_FOUND";
        case ERR_TIMEOUT: return "ERR_TIMEOUT";
        case ERR_NETWORK: return "ERR_NETWORK";
        case ERR_CRC_MISMATCH: return "ERR_CRC_MISMATCH";
        case ERR_INTERNAL: return "ERR_INTERNAL";
        case ERR_RATE_LIMITED: return "ERR_RATE_LIMITED";
        case ERR_DEADLINE_EXCEEDED: return "ERR_DEADLINE_EXCEEDED";
        default: return "ERR_UNKNOWN";
    }
}

double HistogramSnapshot::quantile_us(double q) const noexcept {
    if (count == 0) {
        return 0.0;
    }
    if (!std::isfinite(q) || q <= 0.0) {
        return static_cast<double>(min_us);
    }
    if (q >= 1.0) {
        return static_cast<double>(max_us);
    }

    const double rank = q * static_cast<double>(count);
    uint64_t prev_cum = 0;
    double prev_bound = 0.0;

    for (std::size_t i = 0; i < kNumFiniteBuckets; ++i) {
        const uint64_t cur_cum = cumulative_buckets[i];
        const double cur_bound = static_cast<double>(kBucketBoundsUs[i]);
        if (static_cast<double>(cur_cum) >= rank) {
            const uint64_t bucket_count = (cur_cum >= prev_cum) ? (cur_cum - prev_cum) : 0;
            if (bucket_count == 0) {
                return cur_bound;
            }
            const double frac =
                (rank - static_cast<double>(prev_cum)) / static_cast<double>(bucket_count);
            const double est = prev_bound + (cur_bound - prev_bound) * std::clamp(frac, 0.0, 1.0);
            return std::clamp(est, static_cast<double>(min_us), static_cast<double>(max_us));
        }
        prev_cum = cur_cum;
        prev_bound = cur_bound;
    }
    return static_cast<double>(max_us);
}

LatencyHistogram::LatencyHistogram() noexcept {
    reset();
}

void LatencyHistogram::observe_us(uint64_t latency_us) noexcept {
    const auto it = std::lower_bound(HistogramSnapshot::kBucketBoundsUs.begin(),
                                     HistogramSnapshot::kBucketBoundsUs.end(),
                                     latency_us);
    const std::size_t idx =
        static_cast<std::size_t>(it - HistogramSnapshot::kBucketBoundsUs.begin());
    buckets_[idx].fetch_add(1, std::memory_order_relaxed);
    count_.fetch_add(1, std::memory_order_relaxed);
    sum_us_.fetch_add(latency_us, std::memory_order_relaxed);

    uint64_t cur_min = min_us_.load(std::memory_order_relaxed);
    while (latency_us < cur_min &&
           !min_us_.compare_exchange_weak(
               cur_min, latency_us, std::memory_order_relaxed, std::memory_order_relaxed)) {
    }

    uint64_t cur_max = max_us_.load(std::memory_order_relaxed);
    while (latency_us > cur_max &&
           !max_us_.compare_exchange_weak(
               cur_max, latency_us, std::memory_order_relaxed, std::memory_order_relaxed)) {
    }
}

HistogramSnapshot LatencyHistogram::snapshot() const noexcept {
    HistogramSnapshot snap;
    uint64_t running = 0;
    for (std::size_t i = 0; i < kNumBuckets; ++i) {
        running += buckets_[i].load(std::memory_order_relaxed);
        snap.cumulative_buckets[i] = running;
    }
    // Use bucket total as consistent count so Prometheus _count always equals +Inf bucket.
    const uint64_t observed = count_.load(std::memory_order_relaxed);
    snap.count = std::max(running, observed);
    snap.cumulative_buckets[kNumBuckets - 1] = snap.count;
    snap.sum_us = sum_us_.load(std::memory_order_relaxed);
    if (snap.count > 0) {
        const uint64_t raw_min = min_us_.load(std::memory_order_relaxed);
        snap.min_us = (raw_min == kUnsetMin) ? 0 : raw_min;
        snap.max_us = max_us_.load(std::memory_order_relaxed);
        snap.avg_us = static_cast<double>(snap.sum_us) / static_cast<double>(snap.count);
    }
    return snap;
}

void LatencyHistogram::reset() noexcept {
    for (auto& b : buckets_) {
        b.store(0, std::memory_order_relaxed);
    }
    count_.store(0, std::memory_order_relaxed);
    sum_us_.store(0, std::memory_order_relaxed);
    min_us_.store(kUnsetMin, std::memory_order_relaxed);
    max_us_.store(0, std::memory_order_relaxed);
}

uint64_t MethodMetricsSnapshot::count_for(ErrorCode code) const noexcept {
    return status_counts[status_slot_for(code)];
}

MethodMetrics::MethodMetrics(MetricRole role, std::string service, std::string method)
    : role_(role), service_(std::move(service)), method_(std::move(method)) {
    reset();
}

void MethodMetrics::record(ErrorCode code, uint64_t latency_us) noexcept {
    requests_total_.fetch_add(1, std::memory_order_relaxed);
    if (code != ERR_OK) {
        errors_total_.fetch_add(1, std::memory_order_relaxed);
    }
    status_counts_[status_slot_for(code)].fetch_add(1, std::memory_order_relaxed);
    latency_.observe_us(latency_us);
}

MethodMetricsSnapshot MethodMetrics::snapshot() const {
    MethodMetricsSnapshot snap;
    snap.role = role_;
    snap.service = service_;
    snap.method = method_;
    snap.requests_total = requests_total_.load(std::memory_order_relaxed);
    snap.errors_total = errors_total_.load(std::memory_order_relaxed);
    snap.in_flight = in_flight_.load(std::memory_order_relaxed);
    for (std::size_t i = 0; i < kStatusSlots; ++i) {
        snap.status_counts[i] = status_counts_[i].load(std::memory_order_relaxed);
    }
    snap.latency = latency_.snapshot();
    return snap;
}

void MethodMetrics::reset() noexcept {
    requests_total_.store(0, std::memory_order_relaxed);
    errors_total_.store(0, std::memory_order_relaxed);
    in_flight_.store(0, std::memory_order_relaxed);
    for (auto& s : status_counts_) {
        s.store(0, std::memory_order_relaxed);
    }
    latency_.reset();
}

std::string MetricsRegistry::make_key(MetricRole role,
                                      std::string_view service,
                                      std::string_view method) {
    std::string key;
    key.reserve(2 + service.size() + 1 + method.size());
    key.push_back(role == MetricRole::kServer ? 'S' : 'C');
    key.push_back('\x1f');
    key.append(service.data(), service.size());
    key.push_back('\x1f');
    key.append(method.data(), method.size());
    return key;
}

std::shared_ptr<MethodMetrics> MetricsRegistry::get_or_create(MetricRole role,
                                                              std::string_view service,
                                                              std::string_view method) {
    const std::string key = make_key(role, service, method);
    {
        std::shared_lock<std::shared_mutex> rlock(mtx_);
        auto it = methods_.find(key);
        if (it != methods_.end()) {
            return it->second;
        }
    }
    std::unique_lock<std::shared_mutex> wlock(mtx_);
    auto& entry = methods_[key];
    if (!entry) {
        entry = std::make_shared<MethodMetrics>(
            role, std::string(service), std::string(method));
    }
    return entry;
}

void MetricsRegistry::record_rpc(MetricRole role,
                                 std::string_view service,
                                 std::string_view method,
                                 ErrorCode code,
                                 uint64_t latency_us) {
    auto m = get_or_create(role, service, method);
    m->record(code, latency_us);
}

std::optional<MethodMetricsSnapshot> MetricsRegistry::snapshot(MetricRole role,
                                                               std::string_view service,
                                                               std::string_view method) const {
    const std::string key = make_key(role, service, method);
    std::shared_ptr<MethodMetrics> m;
    {
        std::shared_lock<std::shared_mutex> rlock(mtx_);
        auto it = methods_.find(key);
        if (it == methods_.end()) {
            return std::nullopt;
        }
        m = it->second;
    }
    return m->snapshot();
}

std::vector<MethodMetricsSnapshot> MetricsRegistry::all_snapshots() const {
    std::vector<std::shared_ptr<MethodMetrics>> items;
    {
        std::shared_lock<std::shared_mutex> rlock(mtx_);
        items.reserve(methods_.size());
        for (const auto& kv : methods_) {
            items.push_back(kv.second);
        }
    }
    std::vector<MethodMetricsSnapshot> snaps;
    snaps.reserve(items.size());
    for (const auto& m : items) {
        snaps.push_back(m->snapshot());
    }
    std::sort(snaps.begin(), snaps.end(),
              [](const MethodMetricsSnapshot& a, const MethodMetricsSnapshot& b) {
                  if (a.role != b.role) {
                      return static_cast<uint8_t>(a.role) < static_cast<uint8_t>(b.role);
                  }
                  if (a.service != b.service) {
                      return a.service < b.service;
                  }
                  return a.method < b.method;
              });
    return snaps;
}

std::string MetricsRegistry::export_prometheus() const {
    const auto snaps = all_snapshots();
    std::ostringstream out;

    out << "# HELP nanorpc_requests_total Total RPC requests by role, service, method, and status code.\n"
        << "# TYPE nanorpc_requests_total counter\n";
    for (const auto& s : snaps) {
        const std::string svc = escape_prometheus_label(s.service);
        const std::string meth = escape_prometheus_label(s.method);
        const char* role = metric_role_name(s.role);
        for (std::size_t i = 0; i < MethodMetrics::kStatusSlots; ++i) {
            if (s.status_counts[i] == 0) {
                continue;
            }
            const char* code_str =
                (i == MethodMetrics::kStatusSlots - 1)
                    ? "ERR_UNKNOWN"
                    : error_code_name(static_cast<ErrorCode>(i));
            out << "nanorpc_requests_total{role=\"" << role << "\",service=\"" << svc
                << "\",method=\"" << meth << "\",code=\"" << code_str << "\"} "
                << s.status_counts[i] << "\n";
        }
    }

    out << "# HELP nanorpc_requests_in_flight Current number of in-flight RPC requests.\n"
        << "# TYPE nanorpc_requests_in_flight gauge\n";
    for (const auto& s : snaps) {
        const std::string svc = escape_prometheus_label(s.service);
        const std::string meth = escape_prometheus_label(s.method);
        const char* role = metric_role_name(s.role);
        out << "nanorpc_requests_in_flight{role=\"" << role << "\",service=\"" << svc
            << "\",method=\"" << meth << "\"} " << s.in_flight << "\n";
    }

    out << "# HELP nanorpc_request_duration_microseconds RPC latency histogram in microseconds.\n"
        << "# TYPE nanorpc_request_duration_microseconds histogram\n";
    for (const auto& s : snaps) {
        const std::string svc = escape_prometheus_label(s.service);
        const std::string meth = escape_prometheus_label(s.method);
        const char* role = metric_role_name(s.role);
        for (std::size_t i = 0; i < HistogramSnapshot::kNumFiniteBuckets; ++i) {
            out << "nanorpc_request_duration_microseconds_bucket{role=\"" << role
                << "\",service=\"" << svc << "\",method=\"" << meth << "\",le=\""
                << HistogramSnapshot::kBucketBoundsUs[i] << "\"} "
                << s.latency.cumulative_buckets[i] << "\n";
        }
        out << "nanorpc_request_duration_microseconds_bucket{role=\"" << role
            << "\",service=\"" << svc << "\",method=\"" << meth << "\",le=\"+Inf\"} "
            << s.latency.cumulative_buckets[HistogramSnapshot::kNumBuckets - 1] << "\n";
        out << "nanorpc_request_duration_microseconds_sum{role=\"" << role
            << "\",service=\"" << svc << "\",method=\"" << meth << "\"} "
            << s.latency.sum_us << "\n";
        out << "nanorpc_request_duration_microseconds_count{role=\"" << role
            << "\",service=\"" << svc << "\",method=\"" << meth << "\"} "
            << s.latency.count << "\n";
    }

    return out.str();
}

void MetricsRegistry::reset() {
    std::unique_lock<std::shared_mutex> wlock(mtx_);
    methods_.clear();
}

std::shared_ptr<ServerInterceptor> make_server_metrics_interceptor(
    std::shared_ptr<MetricsRegistry> registry) {
    return make_server_interceptor(
        [registry = std::move(registry)](ServerInterceptorContext& ctx, const ServerNext& next) {
            if (!registry) {
                next();
                return;
            }
            auto metrics =
                registry->get_or_create(MetricRole::kServer, ctx.service_name, ctx.method_name);
            metrics->inc_in_flight();
            const auto start_tp = std::chrono::steady_clock::now();
            const int uncaught_before = std::uncaught_exceptions();

            struct Guard {
                std::shared_ptr<MethodMetrics> m;
                NanoRpcController* ctrl;
                std::chrono::steady_clock::time_point t0;
                int uncaught0;
                ~Guard() {
                    const auto elapsed_us =
                        std::chrono::duration_cast<std::chrono::microseconds>(
                            std::chrono::steady_clock::now() - t0)
                            .count();
                    ErrorCode code = ERR_OK;
                    if (ctrl && ctrl->Failed()) {
                        code = (ctrl->error_code() == ERR_OK) ? ERR_INTERNAL : ctrl->error_code();
                    } else if (std::uncaught_exceptions() > uncaught0) {
                        code = ERR_INTERNAL;
                    }
                    m->dec_in_flight();
                    m->record(code, static_cast<uint64_t>(std::max<int64_t>(elapsed_us, 0)));
                }
            } guard{std::move(metrics), ctx.controller, start_tp, uncaught_before};

            next();
        });
}

std::shared_ptr<ClientInterceptor> make_client_metrics_interceptor(
    std::shared_ptr<MetricsRegistry> registry) {
    return make_client_interceptor(
        [registry = std::move(registry)](ClientInterceptorContext& ctx,
                                         google::protobuf::Closure* done,
                                         const ClientNext& next) {
            if (!registry || !ctx.method) {
                next(done);
                return;
            }
            const std::string_view svc = ctx.method->service()->name();
            const std::string_view meth = ctx.method->name();
            auto metrics = registry->get_or_create(MetricRole::kClient, svc, meth);
            metrics->inc_in_flight();
            const auto start_tp = std::chrono::steady_clock::now();
            auto* wrapped = new ClientMetricsClosure(
                std::move(metrics), ctx.controller, ctx.raw_controller, start_tp, done);
            next(wrapped);
        });
}

}  // namespace nanorpc::rpc

#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "nanorpc/rpc/interceptor.hpp"
#include "rpc_meta.pb.h"

namespace nanorpc::rpc {

enum class MetricRole : uint8_t {
    kServer = 0,
    kClient = 1,
};

const char* metric_role_name(MetricRole role) noexcept;
const char* error_code_name(ErrorCode code) noexcept;

// Snapshot of a LatencyHistogram supporting quantile interpolation and Prometheus buckets.
struct HistogramSnapshot {
    static constexpr std::size_t kNumFiniteBuckets = 21;
    static constexpr std::size_t kNumBuckets = kNumFiniteBuckets + 1;  // +1 for +Inf
    static constexpr std::array<uint64_t, kNumFiniteBuckets> kBucketBoundsUs = {
        10,       25,       50,       100,      250,      500,      1000,
        2500,     5000,     10000,    25000,    50000,    100000,   250000,
        500000,   1000000,  2500000,  5000000,  10000000, 30000000, 60000000,
    };

    uint64_t count{0};
    uint64_t sum_us{0};
    uint64_t min_us{0};
    uint64_t max_us{0};
    double avg_us{0.0};
    // Cumulative bucket counts aligned with kBucketBoundsUs followed by +Inf.
    std::array<uint64_t, kNumBuckets> cumulative_buckets{};

    // Linearly interpolated quantile in microseconds for q in [0.0, 1.0].
    double quantile_us(double q) const noexcept;
};

// Wait-free fixed-bucket microsecond latency histogram (zero heap allocation).
class LatencyHistogram {
public:
    static constexpr std::size_t kNumFiniteBuckets = HistogramSnapshot::kNumFiniteBuckets;
    static constexpr std::size_t kNumBuckets = HistogramSnapshot::kNumBuckets;

    LatencyHistogram() noexcept;

    void observe_us(uint64_t latency_us) noexcept;
    HistogramSnapshot snapshot() const noexcept;
    void reset() noexcept;

private:
    std::array<std::atomic<uint64_t>, kNumBuckets> buckets_{};
    std::atomic<uint64_t> count_{0};
    std::atomic<uint64_t> sum_us_{0};
    std::atomic<uint64_t> min_us_{0};
    std::atomic<uint64_t> max_us_{0};
};

struct MethodMetricsSnapshot {
    MetricRole role{MetricRole::kServer};
    std::string service;
    std::string method;
    uint64_t requests_total{0};
    uint64_t errors_total{0};
    int64_t in_flight{0};
    std::array<uint64_t, 16> status_counts{};
    HistogramSnapshot latency{};

    uint64_t count_for(ErrorCode code) const noexcept;
};

// Wait-free per-(role, service, method) RPC counters, in-flight gauge, and latency histogram.
class MethodMetrics {
public:
    static constexpr std::size_t kStatusSlots = 16;

    MethodMetrics(MetricRole role, std::string service, std::string method);

    void inc_in_flight() noexcept { in_flight_.fetch_add(1, std::memory_order_relaxed); }
    void dec_in_flight() noexcept { in_flight_.fetch_sub(1, std::memory_order_relaxed); }
    void record(ErrorCode code, uint64_t latency_us) noexcept;

    MethodMetricsSnapshot snapshot() const;
    void reset() noexcept;

    MetricRole role() const noexcept { return role_; }
    const std::string& service() const noexcept { return service_; }
    const std::string& method() const noexcept { return method_; }

private:
    MetricRole role_;
    std::string service_;
    std::string method_;
    std::atomic<uint64_t> requests_total_{0};
    std::atomic<uint64_t> errors_total_{0};
    std::atomic<int64_t> in_flight_{0};
    std::array<std::atomic<uint64_t>, kStatusSlots> status_counts_{};
    LatencyHistogram latency_;
};

// Thread-safe RPC observability registry with Prometheus text exposition (0.0.4) export.
class MetricsRegistry {
public:
    MetricsRegistry() = default;

    std::shared_ptr<MethodMetrics> get_or_create(MetricRole role,
                                                 std::string_view service,
                                                 std::string_view method);

    void record_rpc(MetricRole role,
                    std::string_view service,
                    std::string_view method,
                    ErrorCode code,
                    uint64_t latency_us);

    std::optional<MethodMetricsSnapshot> snapshot(MetricRole role,
                                                  std::string_view service,
                                                  std::string_view method) const;
    std::vector<MethodMetricsSnapshot> all_snapshots() const;

    // Exports all recorded RPC metrics in Prometheus text exposition format.
    std::string export_prometheus() const;

    void reset();

private:
    static std::string make_key(MetricRole role,
                                std::string_view service,
                                std::string_view method);

    mutable std::shared_mutex mtx_;
    std::unordered_map<std::string, std::shared_ptr<MethodMetrics>> methods_;
};

// Drop-in server & client interceptors that automatically track in-flight gauges,
// status-code counters, and microsecond latency histograms in `registry`.
std::shared_ptr<ServerInterceptor> make_server_metrics_interceptor(
    std::shared_ptr<MetricsRegistry> registry);

std::shared_ptr<ClientInterceptor> make_client_metrics_interceptor(
    std::shared_ptr<MetricsRegistry> registry);

}  // namespace nanorpc::rpc

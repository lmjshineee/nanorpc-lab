#pragma once

#include <cstdint>
#include <optional>
#include <string>

namespace dashboard {

// rpc_bench 结束时打印的指标（格式见 bench/rpc_bench.cpp 输出段）
struct BenchResult {
    std::uint64_t successes = 0;
    std::uint64_t failures = 0;
    std::uint64_t retries = 0;
    double wall_time_ms = 0.0;
    double qps = 0.0;
    double throughput_mb_s = 0.0;
    double latency_avg_us = 0.0;
    std::uint64_t latency_min_us = 0;
    std::uint64_t latency_p50_us = 0;
    std::uint64_t latency_p90_us = 0;
    std::uint64_t latency_p95_us = 0;
    std::uint64_t latency_p99_us = 0;
    std::uint64_t latency_p999_us = 0;
    std::uint64_t latency_max_us = 0;
};

// 解析 rpc_bench 的 stdout。忽略无关行（如 [warn] 噪音）。
// 任何必需字段缺失或格式不合法时返回 std::nullopt，并把原因写入 error。
std::optional<BenchResult> parse_bench_output(const std::string& output, std::string& error);

}  // namespace dashboard

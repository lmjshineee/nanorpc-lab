#include "bench_parser.hpp"

#include <cstdlib>
#include <iostream>
#include <string>

namespace {

int g_failures = 0;

void expect_true(bool cond, const char* what, int line) {
    if (!cond) {
        std::cerr << "[FAIL] " << __FILE__ << ":" << line << ": " << what << "\n";
        ++g_failures;
    }
}

#define CHECK(expr) expect_true((expr), #expr, __LINE__)

const char* kNormalOutput =
    "Config: mode=inproc host=127.0.0.1 port=50647 io_threads=2 worker_threads=4 "
    "client_threads=4 conns=4 client_io=2 pipeline=32 requests=20000 payload=64 crc=1 log=off\n"
    "Total Requests: 20000\n"
    "Successes: 20000 Failures: 0 Retries: 0\n"
    "Wall Time (ms): 30.36\n"
    "QPS (req/s): 658689.22\n"
    "Wire Throughput (MB/s): 130.03\n"
    "Latency (us): avg=178.00 min=58 p50=164 p90=257 p95=298 p99=431 p99.9=557 max=608\n";

void test_normal_output() {
    std::string err;
    const auto parsed = dashboard::parse_bench_output(kNormalOutput, err);
    CHECK(parsed.has_value());
    if (!parsed) {
        std::cerr << "  unexpected error: " << err << "\n";
        return;
    }
    CHECK(err.empty());
    CHECK(parsed->successes == 20000);
    CHECK(parsed->failures == 0);
    CHECK(parsed->retries == 0);
    CHECK(parsed->wall_time_ms > 30.3 && parsed->wall_time_ms < 30.4);
    CHECK(parsed->qps > 658689.0 && parsed->qps < 658690.0);
    CHECK(parsed->throughput_mb_s > 130.0 && parsed->throughput_mb_s < 130.1);
    CHECK(parsed->latency_avg_us > 177.9 && parsed->latency_avg_us < 178.1);
    CHECK(parsed->latency_min_us == 58);
    CHECK(parsed->latency_p50_us == 164);
    CHECK(parsed->latency_p90_us == 257);
    CHECK(parsed->latency_p95_us == 298);
    CHECK(parsed->latency_p99_us == 431);
    CHECK(parsed->latency_p999_us == 557);
    CHECK(parsed->latency_max_us == 608);
}

void test_missing_qps_line() {
    std::string out = kNormalOutput;
    const std::size_t at = out.find("QPS (req/s)");
    CHECK(at != std::string::npos);
    const std::size_t eol = out.find('\n', at);
    out.erase(at, eol - at + 1);

    std::string err;
    const auto parsed = dashboard::parse_bench_output(out, err);
    CHECK(!parsed.has_value());
    CHECK(err.find("QPS") != std::string::npos);
}

void test_failures_positive() {
    std::string out =
        "Successes: 18732 Failures: 1268 Retries: 3\n"
        "Wall Time (ms): 412.75\n"
        "QPS (req/s): 45381.02\n"
        "Wire Throughput (MB/s): 9.91\n"
        "Latency (us): avg=640.12 min=90 p50=520 p90=910 p95=1040 p99=1530 p99.9=2200 max=3100\n";
    std::string err;
    const auto parsed = dashboard::parse_bench_output(out, err);
    CHECK(parsed.has_value());
    if (!parsed) {
        std::cerr << "  unexpected error: " << err << "\n";
        return;
    }
    CHECK(parsed->successes == 18732);
    CHECK(parsed->failures == 1268);
    CHECK(parsed->retries == 3);
    CHECK(parsed->latency_p999_us == 2200);
    CHECK(parsed->latency_max_us == 3100);
}

void test_empty_output() {
    std::string err;
    const auto parsed = dashboard::parse_bench_output("", err);
    CHECK(!parsed.has_value());
    CHECK(!err.empty());
    CHECK(err.find("缺少") != std::string::npos);
}

void test_noisy_warn_lines() {
    std::string out;
    out += "[warn] rpc channel slow: pending=12\n";
    out += kNormalOutput;
    out += "[warn] trailing noise line without newline";
    std::string err;
    const auto parsed = dashboard::parse_bench_output(out, err);
    CHECK(parsed.has_value());
    if (!parsed) {
        std::cerr << "  unexpected error: " << err << "\n";
        return;
    }
    CHECK(parsed->successes == 20000);
    CHECK(parsed->qps > 658689.0 && parsed->qps < 658690.0);
}

void test_malformed_latency_line() {
    std::string out =
        "Successes: 10 Failures: 0 Retries: 0\n"
        "Wall Time (ms): 1.00\n"
        "QPS (req/s): 1000.00\n"
        "Wire Throughput (MB/s): 1.00\n"
        "Latency (us): avg=1.00 min=1 p50=1 p90=1 p95=1 p99=1 max=1\n";  // 缺 p99.9
    std::string err;
    const auto parsed = dashboard::parse_bench_output(out, err);
    CHECK(!parsed.has_value());
    CHECK(err.find("Latency") != std::string::npos);
}

void test_non_numeric_field() {
    std::string out =
        "Successes: 10 Failures: 0 Retries: 0\n"
        "Wall Time (ms): n/a\n"
        "QPS (req/s): 1000.00\n"
        "Wire Throughput (MB/s): 1.00\n"
        "Latency (us): avg=1.00 min=1 p50=1 p90=1 p95=1 p99=1 p99.9=1 max=1\n";
    std::string err;
    const auto parsed = dashboard::parse_bench_output(out, err);
    CHECK(!parsed.has_value());
    CHECK(err.find("Wall Time") != std::string::npos);
}

void test_negative_hex_and_non_monotonic_rejected() {
    // Negative QPS must fail closed.
    {
        std::string out =
            "Successes: 10 Failures: 0 Retries: 0\n"
            "Wall Time (ms): 1.00\n"
            "QPS (req/s): -1000.00\n"
            "Wire Throughput (MB/s): 1.00\n"
            "Latency (us): avg=1.00 min=1 p50=1 p90=1 p95=1 p99=1 p99.9=1 max=1\n";
        std::string err;
        CHECK(!dashboard::parse_bench_output(out, err).has_value());
    }
    // Hex float must fail closed.
    {
        std::string out =
            "Successes: 10 Failures: 0 Retries: 0\n"
            "Wall Time (ms): 0x1p4\n"
            "QPS (req/s): 1000.00\n"
            "Wire Throughput (MB/s): 1.00\n"
            "Latency (us): avg=1.00 min=1 p50=1 p90=1 p95=1 p99=1 p99.9=1 max=1\n";
        std::string err;
        CHECK(!dashboard::parse_bench_output(out, err).has_value());
    }
    // \f-1 negative integer wraparound bypass must fail closed.
    {
        std::string out =
            "Successes: \f-1 Failures: 0 Retries: 0\n"
            "Wall Time (ms): 1.00\n"
            "QPS (req/s): 1000.00\n"
            "Wire Throughput (MB/s): 1.00\n"
            "Latency (us): avg=1.00 min=1 p50=1 p90=1 p95=1 p99=1 p99.9=1 max=1\n";
        std::string err;
        CHECK(!dashboard::parse_bench_output(out, err).has_value());
    }
    // Non-monotonic percentiles (p99 < p50) must fail closed.
    {
        std::string out =
            "Successes: 10 Failures: 0 Retries: 0\n"
            "Wall Time (ms): 1.00\n"
            "QPS (req/s): 1000.00\n"
            "Wire Throughput (MB/s): 1.00\n"
            "Latency (us): avg=1.00 min=1 p50=50 p90=40 p95=45 p99=30 p99.9=60 max=70\n";
        std::string err;
        CHECK(!dashboard::parse_bench_output(out, err).has_value());
    }
}

}  // namespace

int main() {
    test_normal_output();
    test_missing_qps_line();
    test_failures_positive();
    test_empty_output();
    test_noisy_warn_lines();
    test_malformed_latency_line();
    test_non_numeric_field();
    test_negative_hex_and_non_monotonic_rejected();

    if (g_failures != 0) {
        std::cerr << "test_bench_parser: " << g_failures << " check(s) failed\n";
        return 1;
    }
    std::cout << "test_bench_parser: all checks passed\n";
    return 0;
}

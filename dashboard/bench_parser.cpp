#include "bench_parser.hpp"

#include <cerrno>
#include <cmath>
#include <cstdlib>
#include <string>
#include <vector>

namespace dashboard {
namespace {

std::string trim(const std::string& s) {
    const char* ws = " \t\r\n";
    const std::size_t b = s.find_first_not_of(ws);
    if (b == std::string::npos) {
        return std::string();
    }
    const std::size_t e = s.find_last_not_of(ws);
    return s.substr(b, e - b + 1);
}

std::vector<std::string> split_ws(const std::string& s) {
    std::vector<std::string> out;
    std::size_t i = 0;
    while (i < s.size()) {
        while (i < s.size() && (s[i] == ' ' || s[i] == '\t')) {
            ++i;
        }
        if (i >= s.size()) {
            break;
        }
        std::size_t j = i;
        while (j < s.size() && s[j] != ' ' && s[j] != '\t') {
            ++j;
        }
        out.push_back(s.substr(i, j - i));
        i = j;
    }
    return out;
}

bool starts_with(const std::string& s, const std::string& prefix) {
    return s.size() >= prefix.size() && s.compare(0, prefix.size(), prefix) == 0;
}

bool parse_u64(const std::string& token, std::uint64_t& out) {
    if (token.empty()) {
        return false;
    }
    for (unsigned char ch : token) {
        if (ch < '0' || ch > '9') {
            return false;
        }
    }
    errno = 0;
    char* end = nullptr;
    const unsigned long long v = std::strtoull(token.c_str(), &end, 10);
    if (errno != 0 || end != token.c_str() + token.size()) {
        return false;
    }
    out = static_cast<std::uint64_t>(v);
    return true;
}

bool parse_double(const std::string& token, double& out) {
    if (token.empty()) {
        return false;
    }
    const unsigned char first = static_cast<unsigned char>(token[0]);
    if (!(first >= '0' && first <= '9') && first != '.') {
        return false;
    }
    if (token.size() >= 2 && token[0] == '0' && (token[1] == 'x' || token[1] == 'X')) {
        return false;
    }
    for (unsigned char ch : token) {
        if (ch <= 0x20u || ch == 0x7fu) {
            return false;
        }
    }
    errno = 0;
    char* end = nullptr;
    const double v = std::strtod(token.c_str(), &end);
    if (errno == ERANGE || end != token.c_str() + token.size() || !std::isfinite(v) || v < 0.0) {
        return false;
    }
    out = v;
    return true;
}

struct SeenFlags {
    bool successes = false;
    bool wall = false;
    bool qps = false;
    bool throughput = false;
    bool latency = false;
};

std::string join_missing(const SeenFlags& seen) {
    std::vector<std::string> missing;
    if (!seen.successes) missing.push_back("Successes/Failures/Retries");
    if (!seen.wall) missing.push_back("Wall Time (ms)");
    if (!seen.qps) missing.push_back("QPS (req/s)");
    if (!seen.throughput) missing.push_back("Wire Throughput (MB/s)");
    if (!seen.latency) missing.push_back("Latency (us)");
    std::string out;
    for (std::size_t i = 0; i < missing.size(); ++i) {
        if (i != 0) out += ", ";
        out += missing[i];
    }
    return out;
}

// Successes: N Failures: N Retries: N
bool parse_success_line(const std::string& rest, BenchResult& result, std::string& error) {
    const std::vector<std::string> tok = split_ws(rest);
    if (tok.size() != 5 || tok[1] != "Failures:" || tok[3] != "Retries:") {
        error = "Successes 行格式非法: '" + rest + "'";
        return false;
    }
    if (!parse_u64(tok[0], result.successes) || !parse_u64(tok[2], result.failures) ||
        !parse_u64(tok[4], result.retries)) {
        error = "Successes 行数值非法: '" + rest + "'";
        return false;
    }
    return true;
}

// Latency (us): avg=F min=N p50=N p90=N p95=N p99=N p99.9=N max=N
bool parse_latency_line(const std::string& rest, BenchResult& result, std::string& error) {
    const std::vector<std::string> tok = split_ws(rest);
    int seen_mask = 0;  // 8 个必需 key，按位记录，重复或缺失都要报错
    for (const std::string& item : tok) {
        const std::size_t eq = item.find('=');
        if (eq == std::string::npos) {
            error = "Latency 行存在非法片段: '" + item + "'";
            return false;
        }
        const std::string key = item.substr(0, eq);
        const std::string val = item.substr(eq + 1);
        int bit = -1;
        if (key == "avg") bit = 0;
        else if (key == "min") bit = 1;
        else if (key == "p50") bit = 2;
        else if (key == "p90") bit = 3;
        else if (key == "p95") bit = 4;
        else if (key == "p99") bit = 5;
        else if (key == "p99.9") bit = 6;
        else if (key == "max") bit = 7;

        if (bit < 0) {
            error = "Latency 行出现未知字段: '" + key + "'";
            return false;
        }
        if ((seen_mask & (1 << bit)) != 0) {
            error = "Latency 行字段重复: '" + key + "'";
            return false;
        }
        seen_mask |= (1 << bit);

        bool ok = false;
        switch (bit) {
            case 0: ok = parse_double(val, result.latency_avg_us); break;
            case 1: ok = parse_u64(val, result.latency_min_us); break;
            case 2: ok = parse_u64(val, result.latency_p50_us); break;
            case 3: ok = parse_u64(val, result.latency_p90_us); break;
            case 4: ok = parse_u64(val, result.latency_p95_us); break;
            case 5: ok = parse_u64(val, result.latency_p99_us); break;
            case 6: ok = parse_u64(val, result.latency_p999_us); break;
            case 7: ok = parse_u64(val, result.latency_max_us); break;
            default: break;
        }
        if (!ok) {
            error = "Latency 行字段数值非法: '" + item + "'";
            return false;
        }
    }
    if (seen_mask != 0xFF) {
        error = "Latency 行字段不完整";
        return false;
    }
    if (!(result.latency_min_us <= result.latency_p50_us &&
          result.latency_p50_us <= result.latency_p90_us &&
          result.latency_p90_us <= result.latency_p95_us &&
          result.latency_p95_us <= result.latency_p99_us &&
          result.latency_p99_us <= result.latency_p999_us &&
          result.latency_p999_us <= result.latency_max_us)) {
        error = "Latency 行百分位不满足单调递增关系";
        return false;
    }
    return true;
}

}  // namespace

std::optional<BenchResult> parse_bench_output(const std::string& output, std::string& error) {
    error.clear();
    BenchResult result;
    SeenFlags seen;

    std::size_t pos = 0;
    while (pos <= output.size()) {
        const std::size_t nl = output.find('\n', pos);
        const std::string raw =
            (nl == std::string::npos) ? output.substr(pos) : output.substr(pos, nl - pos);
        pos = (nl == std::string::npos) ? output.size() + 1 : nl + 1;

        const std::string line = trim(raw);
        if (line.empty()) {
            continue;
        }

        static const std::string kSuccesses = "Successes: ";
        static const std::string kWall = "Wall Time (ms): ";
        static const std::string kQps = "QPS (req/s): ";
        static const std::string kThroughput = "Wire Throughput (MB/s): ";
        static const std::string kLatency = "Latency (us): ";

        if (starts_with(line, kSuccesses)) {
            if (seen.successes) {
                error = "输出中出现重复的 Successes 行";
                return std::nullopt;
            }
            if (!parse_success_line(trim(line.substr(kSuccesses.size())), result, error)) {
                return std::nullopt;
            }
            seen.successes = true;
        } else if (starts_with(line, kWall)) {
            if (seen.wall) {
                error = "输出中出现重复的 Wall Time 行";
                return std::nullopt;
            }
            if (!parse_double(trim(line.substr(kWall.size())), result.wall_time_ms)) {
                error = "Wall Time (ms) 数值非法: '" + line + "'";
                return std::nullopt;
            }
            seen.wall = true;
        } else if (starts_with(line, kQps)) {
            if (seen.qps) {
                error = "输出中出现重复的 QPS 行";
                return std::nullopt;
            }
            if (!parse_double(trim(line.substr(kQps.size())), result.qps)) {
                error = "QPS (req/s) 数值非法: '" + line + "'";
                return std::nullopt;
            }
            seen.qps = true;
        } else if (starts_with(line, kThroughput)) {
            if (seen.throughput) {
                error = "输出中出现重复的 Wire Throughput 行";
                return std::nullopt;
            }
            if (!parse_double(trim(line.substr(kThroughput.size())), result.throughput_mb_s)) {
                error = "Wire Throughput (MB/s) 数值非法: '" + line + "'";
                return std::nullopt;
            }
            seen.throughput = true;
        } else if (starts_with(line, kLatency)) {
            if (seen.latency) {
                error = "输出中出现重复的 Latency 行";
                return std::nullopt;
            }
            if (!parse_latency_line(trim(line.substr(kLatency.size())), result, error)) {
                return std::nullopt;
            }
            seen.latency = true;
        }
        // 其余行（Config 行、Total Requests、[warn] 噪音等）忽略
    }

    const std::string missing = join_missing(seen);
    if (!missing.empty()) {
        error = "输出缺少字段: " + missing;
        return std::nullopt;
    }
    return result;
}

}  // namespace dashboard

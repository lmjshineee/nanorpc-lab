#pragma once

#include <atomic>
#include <functional>
#include <string>
#include <sys/types.h>
#include <thread>
#include <vector>

namespace dashboard {

// rpc_bench 的参数（默认值与 bench/rpc_bench.cpp 中的 BenchConfig 保持一致）
struct BenchParams {
    std::string mode{"inproc"};  // inproc | remote
    std::string host{"127.0.0.1"};
    int port{9090};
    int io_threads{2};
    int worker_threads{4};
    int client_threads{4};
    int conns{4};
    int client_io{2};
    int pipeline{32};
    long long requests{100000};
    int payload{64};
    bool crc{true};
    std::string log{"off"};  // off | sync_sim | async
};

// 一次子进程运行的结果
struct BenchRunOutcome {
    bool launched{false};
    std::string launch_error;  // 非空表示 posix_spawn / pipe 失败
    std::string run_error;     // 非空表示 poll/waitpid/kill 等运行期系统调用失败，结果不可信
    bool exited_normally{false};
    int exit_code{0};      // exited_normally == true 时有效
    int term_signal{0};    // exited_normally == false 时有效（被信号杀死）
    bool cancelled{false}; // 由 cancel()/shutdown() 触发的中止
    bool timed_out{false}; // 超过最大运行时间被强制终止
    std::string stdout_text;
    std::string stderr_text;
};

// 参数白名单 + 取值范围校验，返回空串表示合法
std::string validate_params(const BenchParams& params);

// 按 rpc_bench --help 的 key 组装命令行参数（不含可执行文件路径）
std::vector<std::string> build_bench_args(const BenchParams& params);

// 把闭包投递到 UI 线程（实现方传入 ktui::Dispatcher::post_task）
using UiPost = std::function<void(std::function<void()>)>;

class BenchRunner {
public:
    BenchRunner(UiPost post, std::string bench_path);
    ~BenchRunner();

    BenchRunner(const BenchRunner&) = delete;
    BenchRunner& operator=(const BenchRunner&) = delete;

    [[nodiscard]] bool is_running() const noexcept { return m_running.load(); }
    [[nodiscard]] const std::string& bench_path() const noexcept { return m_bench_path; }

    // 启动一次运行；已有任务在跑时返回 false。on_done 在 UI 线程被调用。
    bool start(const BenchParams& params, std::function<void(BenchRunOutcome)> on_done);

    // 请求取消正在运行的子进程（只置标志，由后台线程发信号并在超时后升级 SIGKILL）
    void cancel();

    // 取消并等待后台线程退出（窗口关闭时调用，保证不留僵尸进程）
    void shutdown();

private:
    void run_worker(BenchParams params, std::function<void(BenchRunOutcome)> on_done);

    UiPost m_post;
    std::string m_bench_path;
    std::thread m_worker;
    std::atomic<bool> m_running{false};
    std::atomic<bool> m_cancel_requested{false};
    std::atomic<bool> m_shutting_down{false};
};

}  // namespace dashboard

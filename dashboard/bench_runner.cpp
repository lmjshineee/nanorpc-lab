#include "bench_runner.hpp"

#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstring>
#include <fcntl.h>
#include <poll.h>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

extern char** environ;

namespace dashboard {
namespace {

constexpr std::size_t kMaxCaptureBytes = 256 * 1024;          // 单路输出上限，超出保留尾部
constexpr auto kCancelKillGrace = std::chrono::seconds(2);    // SIGTERM 后等待多久升级 SIGKILL
constexpr auto kMaxRunDuration = std::chrono::minutes(10);    // 防止子进程异常挂死

void append_capped(std::string& dst, const char* data, std::size_t len) {
    dst.append(data, len);
    if (dst.size() > kMaxCaptureBytes) {
        dst.erase(0, dst.size() - kMaxCaptureBytes);
    }
}

bool is_one_of(const std::string& v, std::initializer_list<const char*> allowed) {
    for (const char* a : allowed) {
        if (v == a) return true;
    }
    return false;
}

bool has_invalid_host_chars(const std::string& host) {
    for (unsigned char ch : host) {
        if (ch <= 0x20u || ch == 0x7fu) {
            return true;
        }
    }
    return false;
}

std::string check_int_range(const char* name, long long v, long long lo, long long hi) {
    if (v < lo || v > hi) {
        return std::string(name) + " 超出范围 [" + std::to_string(lo) + ", " + std::to_string(hi) +
               "]: " + std::to_string(v);
    }
    return std::string();
}

bool set_cloexec(int fd) {
    const int flags = ::fcntl(fd, F_GETFD, 0);
    if (flags < 0) return false;
    return ::fcntl(fd, F_SETFD, flags | FD_CLOEXEC) == 0;
}

bool set_nonblock(int fd) {
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0) return false;
    return ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

// 若 pipe 分配到 0/1/2，迁移到 >=3 并设置 FD_CLOEXEC，避免与子进程 stdin/stdout/stderr 冲突
bool relocate_above_stdio(int& fd) {
    if (fd < 0) return false;
    if (fd <= STDERR_FILENO) {
        const int moved = ::fcntl(fd, F_DUPFD_CLOEXEC, STDERR_FILENO + 1);
        if (moved < 0) return false;
        ::close(fd);
        fd = moved;
        return true;
    }
    return set_cloexec(fd);
}

bool prepare_pipe(int p[2]) {
    p[0] = -1;
    p[1] = -1;
    if (::pipe(p) != 0) {
        return false;
    }
    if (!relocate_above_stdio(p[0]) || !relocate_above_stdio(p[1]) || !set_nonblock(p[0])) {
        const int saved = errno;
        ::close(p[0]);
        ::close(p[1]);
        p[0] = -1;
        p[1] = -1;
        errno = saved;
        return false;
    }
    return true;
}

int signal_child_group(pid_t pid, int sig) {
    if (::kill(-pid, sig) == 0) {
        return 0;
    }
    if (errno == ESRCH || errno == EPERM) {
        return ::kill(pid, sig);
    }
    return -1;
}

}  // namespace

std::string validate_params(const BenchParams& p) {
    if (!is_one_of(p.mode, {"inproc", "remote"})) {
        return "mode 必须是 inproc 或 remote";
    }
    if (p.mode == "remote") {
        if (p.host.empty() || has_invalid_host_chars(p.host)) {
            return "remote 模式必须填写不含空白/控制字符的 host";
        }
    } else if (!p.host.empty() && has_invalid_host_chars(p.host)) {
        return "host 不能包含空白或控制字符";
    }
    if (!is_one_of(p.log, {"off", "sync_sim", "async"})) {
        return "log 必须是 off / sync_sim / async";
    }
    std::string err;
    if (!(err = check_int_range("port", p.port, 1, 65535)).empty()) return err;
    if (!(err = check_int_range("io-threads", p.io_threads, 1, 64)).empty()) return err;
    if (!(err = check_int_range("worker-threads", p.worker_threads, 0, 64)).empty()) return err;
    if (!(err = check_int_range("client-threads", p.client_threads, 1, 64)).empty()) return err;
    if (!(err = check_int_range("conns", p.conns, 1, 1024)).empty()) return err;
    if (!(err = check_int_range("client-io", p.client_io, 1, 64)).empty()) return err;
    if (!(err = check_int_range("pipeline", p.pipeline, 1, 1024)).empty()) return err;
    if (!(err = check_int_range("requests", p.requests, 1, 100000000)).empty()) return err;
    if (!(err = check_int_range("payload", p.payload, 0, 1048576)).empty()) return err;
    return std::string();
}

std::vector<std::string> build_bench_args(const BenchParams& p) {
    // 只使用 rpc_bench --help 中列出的 key
    return {
        "--mode=" + p.mode,
        "--host=" + p.host,
        "--port=" + std::to_string(p.port),
        "--io-threads=" + std::to_string(p.io_threads),
        "--worker-threads=" + std::to_string(p.worker_threads),
        "--client-threads=" + std::to_string(p.client_threads),
        "--conns=" + std::to_string(p.conns),
        "--client-io=" + std::to_string(p.client_io),
        "--pipeline=" + std::to_string(p.pipeline),
        "--requests=" + std::to_string(p.requests),
        "--payload=" + std::to_string(p.payload),
        std::string("--crc=") + (p.crc ? "1" : "0"),
        "--log=" + p.log,
    };
}

BenchRunner::BenchRunner(UiPost post, std::string bench_path)
    : m_post(std::move(post)), m_bench_path(std::move(bench_path)) {}

BenchRunner::~BenchRunner() {
    shutdown();
}

void BenchRunner::cancel() {
    // 只置标志：信号由后台线程发送，避免在 UI 线程用可能已失效/复用的 pid 误杀其他进程
    m_cancel_requested.store(true);
}

void BenchRunner::shutdown() {
    m_shutting_down.store(true);
    cancel();
    if (m_worker.joinable()) {
        m_worker.join();
    }
}

bool BenchRunner::start(const BenchParams& params, std::function<void(BenchRunOutcome)> on_done) {
    if (m_shutting_down.load()) {
        return false;
    }
    const std::string err = validate_params(params);
    if (!err.empty()) {
        if (on_done) {
            BenchRunOutcome outcome;
            outcome.launch_error = "参数校验失败: " + err;
            if (m_post) {
                m_post([cb = std::move(on_done), outcome = std::move(outcome)]() mutable {
                    cb(std::move(outcome));
                });
            } else {
                on_done(std::move(outcome));
            }
        }
        return true;
    }

    bool expected = false;
    if (!m_running.compare_exchange_strong(expected, true)) {
        return false;
    }
    if (m_worker.joinable()) {
        m_worker.join();  // 回收上一次已完成的后台线程
    }
    m_cancel_requested.store(false);
    m_worker = std::thread(&BenchRunner::run_worker, this, params, std::move(on_done));
    return true;
}

void BenchRunner::run_worker(BenchParams params, std::function<void(BenchRunOutcome)> on_done) {
    BenchRunOutcome outcome;

    auto deliver = [this, &on_done, &outcome]() {
        BenchRunOutcome copy = std::move(outcome);
        std::function<void(BenchRunOutcome)> cb = std::move(on_done);
        if (m_shutting_down.load()) {
            m_running.store(false);
            return;
        }
        if (m_post) {
            m_running.store(false);
            if (cb) {
                m_post([cb = std::move(cb), copy = std::move(copy)]() mutable {
                    cb(std::move(copy));
                });
            }
        } else {
            if (cb) {
                cb(std::move(copy));
            }
            m_running.store(false);
        }
    };

    int out_pipe[2] = {-1, -1};
    int err_pipe[2] = {-1, -1};
    if (!prepare_pipe(out_pipe) || !prepare_pipe(err_pipe)) {
        outcome.launch_error = std::string("pipe() 失败: ") + std::strerror(errno);
        if (out_pipe[0] >= 0) { ::close(out_pipe[0]); ::close(out_pipe[1]); }
        if (err_pipe[0] >= 0) { ::close(err_pipe[0]); ::close(err_pipe[1]); }
        deliver();
        return;
    }

    std::vector<std::string> args_storage = build_bench_args(params);
    args_storage.insert(args_storage.begin(), m_bench_path);
    std::vector<char*> argv;
    argv.reserve(args_storage.size() + 1);
    for (std::string& s : args_storage) {
        argv.push_back(s.data());
    }
    argv.push_back(nullptr);

    posix_spawn_file_actions_t actions;
    int rc = posix_spawn_file_actions_init(&actions);
    if (rc != 0) {
        outcome.launch_error =
            std::string("posix_spawn_file_actions_init 失败: ") + std::strerror(rc);
        ::close(out_pipe[0]); ::close(out_pipe[1]);
        ::close(err_pipe[0]); ::close(err_pipe[1]);
        deliver();
        return;
    }

    bool setup_ok =
        posix_spawn_file_actions_addopen(&actions, STDIN_FILENO, "/dev/null", O_RDONLY, 0) == 0 &&
        posix_spawn_file_actions_adddup2(&actions, out_pipe[1], STDOUT_FILENO) == 0 &&
        posix_spawn_file_actions_adddup2(&actions, err_pipe[1], STDERR_FILENO) == 0 &&
        posix_spawn_file_actions_addclose(&actions, out_pipe[0]) == 0 &&
        posix_spawn_file_actions_addclose(&actions, out_pipe[1]) == 0 &&
        posix_spawn_file_actions_addclose(&actions, err_pipe[0]) == 0 &&
        posix_spawn_file_actions_addclose(&actions, err_pipe[1]) == 0;

    posix_spawnattr_t attr;
    bool attr_init_ok = (posix_spawnattr_init(&attr) == 0);
    if (setup_ok && attr_init_ok) {
        short flags = POSIX_SPAWN_SETPGROUP;
#if defined(POSIX_SPAWN_CLOEXEC_DEFAULT)
        // macOS: 除 file actions 显式设置的描述符外全部关闭，避免子进程继承面板打开的 fd
        flags = static_cast<short>(flags | POSIX_SPAWN_CLOEXEC_DEFAULT);
#endif
        setup_ok = posix_spawnattr_setpgroup(&attr, 0) == 0 &&
                   posix_spawnattr_setflags(&attr, flags) == 0;
    } else {
        setup_ok = false;
    }

    pid_t pid = -1;
    const int spawn_rc =
        setup_ok ? ::posix_spawn(&pid, m_bench_path.c_str(), &actions, &attr, argv.data(), environ)
                 : EINVAL;
    if (attr_init_ok) {
        posix_spawnattr_destroy(&attr);
    }
    posix_spawn_file_actions_destroy(&actions);

    ::close(out_pipe[1]);
    ::close(err_pipe[1]);

    if (spawn_rc != 0) {
        outcome.launch_error =
            std::string("posix_spawn(") + m_bench_path + ") 失败: " + std::strerror(spawn_rc);
        ::close(out_pipe[0]);
        ::close(err_pipe[0]);
        deliver();
        return;
    }

    outcome.launched = true;

    const auto start_tp = std::chrono::steady_clock::now();
    int fds[2] = {out_pipe[0], err_pipe[0]};
    std::string* sinks[2] = {&outcome.stdout_text, &outcome.stderr_text};
    bool force_terminate = false;
    bool term_sent = false;
    bool kill_sent = false;
    std::chrono::steady_clock::time_point term_at{};
    char buf[4096];

    // 取消 / 超时 / poll 故障处理：先向进程组发 SIGTERM，超过宽限期仍未退出则升级 SIGKILL
    auto handle_terminate = [&]() {
        const bool user_cancelled = m_cancel_requested.load();
        const bool timed_out =
            !outcome.timed_out && (std::chrono::steady_clock::now() - start_tp >= kMaxRunDuration);
        if (user_cancelled) {
            outcome.cancelled = true;
            force_terminate = true;
        }
        if (timed_out) {
            outcome.timed_out = true;
            if (outcome.run_error.empty()) {
                outcome.run_error = "子进程运行超时，已强制终止";
            }
            force_terminate = true;
        }
        if (!force_terminate) {
            return;
        }
        if (!term_sent) {
            if (signal_child_group(pid, SIGTERM) != 0 && errno != ESRCH &&
                outcome.run_error.empty()) {
                outcome.run_error = std::string("kill(SIGTERM) 失败: ") + std::strerror(errno);
            }
            term_sent = true;
            term_at = std::chrono::steady_clock::now();
        } else if (!kill_sent && std::chrono::steady_clock::now() - term_at >= kCancelKillGrace) {
            if (signal_child_group(pid, SIGKILL) != 0 && errno != ESRCH &&
                outcome.run_error.empty()) {
                outcome.run_error = std::string("kill(SIGKILL) 失败: ") + std::strerror(errno);
            }
            kill_sent = true;
        }
    };

    while (fds[0] >= 0 || fds[1] >= 0) {
        handle_terminate();

        pollfd pfds[2];
        nfds_t nfds = 0;
        int map[2] = {-1, -1};
        for (int i = 0; i < 2; ++i) {
            if (fds[i] >= 0) {
                pfds[nfds].fd = fds[i];
                pfds[nfds].events = POLLIN;
                pfds[nfds].revents = 0;
                map[nfds] = i;
                ++nfds;
            }
        }
        if (nfds == 0) {
            break;
        }

        const int prc = ::poll(pfds, nfds, 100);
        if (prc < 0) {
            if (errno == EINTR) continue;
            if (outcome.run_error.empty()) {
                outcome.run_error = std::string("poll() 失败: ") + std::strerror(errno);
            }
            force_terminate = true;
            break;
        }
        if (prc == 0) {
            continue;  // 超时，回到循环顶部检查取消与运行超时标志
        }
        for (nfds_t k = 0; k < nfds; ++k) {
            if (pfds[k].revents == 0) continue;
            const int idx = map[k];
            const int fd = fds[idx];
            for (;;) {
                const ssize_t n = ::read(fd, buf, sizeof(buf));
                if (n > 0) {
                    append_capped(*sinks[idx], buf, static_cast<std::size_t>(n));
                    continue;
                }
                if (n == 0) {
                    ::close(fd);
                    fds[idx] = -1;
                } else if (errno == EINTR) {
                    continue;
                } else if (errno != EAGAIN && errno != EWOULDBLOCK) {
                    if (outcome.run_error.empty()) {
                        outcome.run_error = std::string("read() 失败: ") + std::strerror(errno);
                    }
                    ::close(fd);
                    fds[idx] = -1;
                }
                break;
            }
        }
    }
    for (int i = 0; i < 2; ++i) {
        if (fds[i] >= 0) {
            ::close(fds[i]);
        }
    }

    // 轮询等待子进程，保证取消/超时/poll 故障的 SIGTERM->SIGKILL 升级在管道关闭后依然生效
    int status = 0;
    bool waited = false;
    for (;;) {
        const pid_t wr = ::waitpid(pid, &status, WNOHANG);
        if (wr == pid) {
            waited = true;
            break;
        }
        if (wr < 0) {
            if (errno == EINTR) continue;
            if (outcome.run_error.empty()) {
                outcome.run_error = std::string("waitpid() 失败: ") + std::strerror(errno);
            }
            break;
        }
        handle_terminate();
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    if (waited) {
        if (WIFEXITED(status)) {
            outcome.exited_normally = true;
            outcome.exit_code = WEXITSTATUS(status);
        } else if (WIFSIGNALED(status)) {
            outcome.term_signal = WTERMSIG(status);
        } else {
            outcome.run_error = "waitpid 返回无法识别的状态: " + std::to_string(status);
        }
    }

    deliver();
}

}  // namespace dashboard

#include <ktui/ktui.hpp>

#include "bench_parser.hpp"
#include "bench_runner.hpp"

#include <algorithm>
#include <cerrno>
#include <cmath>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <string>
#include <vector>

#ifndef NANORPC_RPC_BENCH_PATH
#error "NANORPC_RPC_BENCH_PATH must be defined by the build system"
#endif

namespace {

using dashboard::BenchParams;
using dashboard::BenchResult;
using dashboard::BenchRunner;
using dashboard::BenchRunOutcome;

std::string fmt_double(double v, int precision) {
    char buf[64];
    std::snprintf(buf, sizeof(buf), "%.*f", precision, v);
    return std::string(buf);
}

std::string summary_text(const BenchResult& r) {
    return "QPS " + fmt_double(r.qps, 1) + "   " + fmt_double(r.throughput_mb_s, 1) + " MB/s   P50 " +
           std::to_string(r.latency_p50_us) + "   P99 " + std::to_string(r.latency_p99_us) +
           "   P99.9 " + std::to_string(r.latency_p999_us) + "  (us)";
}

std::string params_digest(const BenchParams& p) {
    std::string s = p.mode;
    if (p.mode == "remote") {
        s += " " + p.host + ":" + std::to_string(p.port);
    }
    s += "  io" + std::to_string(p.io_threads) + " w" + std::to_string(p.worker_threads) +
         " c" + std::to_string(p.client_threads) + " conns" + std::to_string(p.conns) +
         " pipe" + std::to_string(p.pipeline) + " req" + std::to_string(p.requests) +
         " pl" + std::to_string(p.payload) + " crc" + (p.crc ? "1" : "0") + " log " + p.log;
    return s;
}

std::string tail_lines(const std::string& text, std::size_t max_lines) {
    std::size_t end = text.size();
    while (end > 0 && (text[end - 1] == '\n' || text[end - 1] == '\r')) {
        --end;
    }
    std::size_t lines = 1;
    std::size_t pos = end;
    while (pos > 0) {
        --pos;
        if (text[pos] == '\n') {
            ++lines;
            if (lines > max_lines) {
                ++pos;
                break;
            }
        }
    }
    return text.substr(pos, end - pos);
}

// 文本输入 -> 非负整数，带范围检查；成功返回空串
std::string parse_int_field(const char* name, const std::string& text, long long lo, long long hi,
                            long long& out) {
    if (text.empty()) {
        return std::string(name) + " 不能为空";
    }
    for (unsigned char ch : text) {
        if (ch < '0' || ch > '9') {
            return std::string(name) + " 不是非负整数: '" + text + "'";
        }
    }
    errno = 0;
    char* end = nullptr;
    const long long v = std::strtoll(text.c_str(), &end, 10);
    if (errno == ERANGE || end != text.c_str() + text.size()) {
        return std::string(name) + " 数值溢出或非法: '" + text + "'";
    }
    if (v < lo || v > hi) {
        return std::string(name) + " 超出范围 [" + std::to_string(lo) + ", " + std::to_string(hi) +
               "]: " + text;
    }
    out = v;
    return std::string();
}

float clamp_to_chart_float(double v) {
    if (!std::isfinite(v) || v < 0.0) {
        return 0.0f;
    }
    constexpr double kMaxFloat = static_cast<double>(std::numeric_limits<float>::max());
    return static_cast<float>(std::min(v, kMaxFloat));
}

struct HistoryEntry {
    int index = 0;
    std::string digest;
    bool has_result = false;
    bool succeeded = false;  // 仅成功运行进入图表，历史表保留全部记录
    BenchResult result;
    std::string status;
};

struct UiStates {
    ktui::State<int> mode_idx{0};  // 0 inproc / 1 remote
    ktui::State<std::string> host{"127.0.0.1"};
    ktui::State<std::string> port{"9090"};
    ktui::State<std::string> io_threads{"2"};
    ktui::State<std::string> worker_threads{"4"};
    ktui::State<std::string> client_threads{"4"};
    ktui::State<std::string> conns{"4"};
    ktui::State<std::string> client_io{"2"};
    ktui::State<std::string> pipeline{"32"};
    ktui::State<std::string> requests{"100000"};
    ktui::State<std::string> payload{"64"};
    ktui::State<bool> crc{true};
    ktui::State<int> log_idx{0};  // 0 off / 1 sync_sim / 2 async
    ktui::State<bool> running{false};
    ktui::State<std::string> summary{"—"};
    ktui::State<std::string> error_text{""};
    ktui::State<std::vector<ktui::ChartSeries>> chart_series{};
    ktui::State<std::vector<std::string>> chart_labels{};
    ktui::State<std::vector<std::vector<std::string>>> grid_rows{};
};

ktui::WidgetPtr param_row(const char* name, ktui::WidgetPtr control) {
    return ktui::HStack {
        ktui::Box { ktui::Text(name).font_size(13.0f) }.width(108.0f),
        ktui::Expanded { std::move(control) }.flex(1.0f),
    }.spacing(8.0f).align_items(ktui::AlignItems::Center);
}

ktui::TextBox number_box(const ktui::State<std::string>& value) {
    return ktui::TextBox().height(28.0f).bind_two_way(value);
}

}  // namespace

int main() {
    ktui::Application app;

    ktui::WindowDesc desc;
    desc.title = "NanoRPC 压测面板";
    desc.size = {1120.0f, 760.0f};
    desc.min_size = {920.0f, 620.0f};

    auto win = app.create_window(desc);
    if (!win) {
        return 1;
    }

    UiStates ui;
    std::vector<HistoryEntry> history;

    BenchRunner runner(
        [&app](std::function<void()> task) { app.dispatcher().post_task(std::move(task)); },
        NANORPC_RPC_BENCH_PATH);

    auto is_remote = ktui::computed([mode = ui.mode_idx]() { return mode.get() == 1; }, ui.mode_idx);

    // ------------------------------------------------------------------ 触发运行
    auto collect_params = [&ui](BenchParams& out, std::string& error) -> bool {
        out.mode = (ui.mode_idx.get() == 1) ? "remote" : "inproc";
        out.host = ui.host.get();
        long long v = 0;
        if (!(error = parse_int_field("port", ui.port.get(), 1, 65535, v)).empty()) return false;
        out.port = static_cast<int>(v);
        if (!(error = parse_int_field("io-threads", ui.io_threads.get(), 1, 64, v)).empty()) return false;
        out.io_threads = static_cast<int>(v);
        if (!(error = parse_int_field("worker-threads", ui.worker_threads.get(), 0, 64, v)).empty()) return false;
        out.worker_threads = static_cast<int>(v);
        if (!(error = parse_int_field("client-threads", ui.client_threads.get(), 1, 64, v)).empty()) return false;
        out.client_threads = static_cast<int>(v);
        if (!(error = parse_int_field("conns", ui.conns.get(), 1, 1024, v)).empty()) return false;
        out.conns = static_cast<int>(v);
        if (!(error = parse_int_field("client-io", ui.client_io.get(), 1, 64, v)).empty()) return false;
        out.client_io = static_cast<int>(v);
        if (!(error = parse_int_field("pipeline", ui.pipeline.get(), 1, 1024, v)).empty()) return false;
        out.pipeline = static_cast<int>(v);
        if (!(error = parse_int_field("requests", ui.requests.get(), 1, 100000000, v)).empty()) return false;
        out.requests = static_cast<long long>(v);
        if (!(error = parse_int_field("payload", ui.payload.get(), 0, 1048576, v)).empty()) return false;
        out.payload = static_cast<int>(v);
        out.crc = ui.crc.get();
        static const char* kLogModes[] = {"off", "sync_sim", "async"};
        const int log_idx = ui.log_idx.get();
        out.log = (log_idx >= 0 && log_idx < 3) ? kLogModes[log_idx] : "off";

        error = dashboard::validate_params(out);
        return error.empty();
    };

    auto rebuild_chart = [&ui, &history]() {
        std::vector<ktui::ChartSeries> qps_series(1);
        qps_series[0].name("QPS").kind(ktui::ChartSeriesKind::Bar);
        ktui::ChartSeries p99("P99");
        p99.kind(ktui::ChartSeriesKind::Line);
        std::vector<std::string> labels;
        for (const HistoryEntry& e : history) {
            if (!e.has_result || !e.succeeded) continue;
            qps_series[0].values().push_back(clamp_to_chart_float(e.result.qps));
            p99.values().push_back(clamp_to_chart_float(static_cast<double>(e.result.latency_p99_us)));
            labels.push_back("#" + std::to_string(e.index));
        }
        std::vector<ktui::ChartSeries> series;
        series.push_back(std::move(qps_series[0]));
        series.push_back(std::move(p99));
        ui.chart_labels.set(labels);
        ui.chart_series.set(series);
    };

    auto refresh_table = [&ui, &history]() {
        std::vector<std::vector<std::string>> rows;
        rows.reserve(history.size());
        for (const HistoryEntry& e : history) {
            std::vector<std::string> row;
            row.push_back("#" + std::to_string(e.index));
            row.push_back(e.digest);
            row.push_back(e.has_result ? fmt_double(e.result.qps, 1) : "—");
            row.push_back(e.has_result ? std::to_string(e.result.latency_p99_us) : "—");
            row.push_back(e.status);
            rows.push_back(std::move(row));
        }
        ui.grid_rows.set(rows);
    };

    auto on_run = [&]() {
        if (ui.running.get()) {
            return;
        }
        BenchParams params;
        std::string error;
        if (!collect_params(params, error)) {
            ui.error_text.set("参数校验失败: " + error);
            return;
        }

        ui.running.set(true);
        ui.error_text.set("");

        const std::string digest = params_digest(params);
        const int index = static_cast<int>(history.size()) + 1;

        const bool started = runner.start(params, [&ui, &history, &rebuild_chart, &refresh_table, digest,
                                                  index](BenchRunOutcome outcome) {
            HistoryEntry entry;
            entry.index = index;
            entry.digest = digest;

            std::vector<std::string> errors;
            std::string status;

            if (!outcome.launched) {
                status = "启动失败";
                errors.push_back(outcome.launch_error);
            } else {
                std::string parse_error;
                const auto parsed = dashboard::parse_bench_output(outcome.stdout_text, parse_error);
                if (parsed) {
                    entry.has_result = true;
                    entry.result = *parsed;
                } else {
                    errors.push_back("输出解析失败: " + parse_error);
                }

                if (!outcome.run_error.empty()) {
                    status = outcome.timed_out ? "已超时" : "运行错误";
                    errors.push_back(outcome.run_error);
                } else if (outcome.cancelled) {
                    status = "已取消";
                    if (outcome.term_signal == SIGKILL) {
                        errors.push_back("运行已取消（超时升级 SIGKILL 终止）");
                    } else if (outcome.term_signal != 0) {
                        errors.push_back("运行已取消（信号 " + std::to_string(outcome.term_signal) + "）");
                    } else {
                        errors.push_back("运行已取消");
                    }
                } else if (!outcome.exited_normally) {
                    status = "信号 " + std::to_string(outcome.term_signal);
                    errors.push_back("子进程被信号杀死: " + std::to_string(outcome.term_signal));
                } else if (outcome.exit_code != 0) {
                    status = "退出码 " + std::to_string(outcome.exit_code);
                    errors.push_back("退出码: " + std::to_string(outcome.exit_code));
                } else if (parsed) {
                    status = parsed->failures == 0
                                 ? "成功"
                                 : "失败 " + std::to_string(parsed->failures);
                    entry.succeeded = parsed->failures == 0;
                } else {
                    status = "失败";
                }

                if (parsed && parsed->failures > 0 && outcome.exited_normally &&
                    outcome.exit_code == 0) {
                    // 理论上不会发生，但把失败数显式写进错误区，避免吞掉
                    errors.push_back("Failures: " + std::to_string(parsed->failures));
                }
            }

            if (!outcome.stderr_text.empty()) {
                errors.push_back("stderr:\n" + tail_lines(outcome.stderr_text, 8));
            }

            entry.status = status;
            history.push_back(entry);
            refresh_table();
            rebuild_chart();

            if (entry.has_result) {
                ui.summary.set(summary_text(entry.result));
            }

            std::string detail;
            for (std::size_t i = 0; i < errors.size(); ++i) {
                if (i != 0) detail += "\n";
                detail += errors[i];
            }
            ui.error_text.set(detail);
            ui.running.set(false);
        });

        if (!started) {
            ui.running.set(false);
            ui.error_text.set("已有任务在运行");
        }
    };

    auto not_running =
        ktui::computed([running = ui.running]() { return !running.get(); }, ui.running);

    auto on_cancel = [&]() {
        if (ui.running.get()) {
            runner.cancel();
        }
    };

    auto on_clear = [&]() {
        if (ui.running.get()) {
            return;
        }
        history.clear();
        ui.summary.set("—");
        ui.error_text.set("");
        refresh_table();
        rebuild_chart();
    };

    // ------------------------------------------------------------------ 左栏：参数
    ktui::WidgetPtr left_panel =
        ktui::VStack {
            ktui::Text("参数").font_size(17.0f).font_weight(ktui::FontWeight::SemiBold),
            param_row("mode", ktui::ComboBox {
                                  ktui::ComboBoxItem("inproc"),
                                  ktui::ComboBoxItem("remote"),
                              }
                                  .selected_index(ui.mode_idx.get())
                                  .bind_two_way(ui.mode_idx)),
            ktui::Visibility {
                ktui::VStack {
                    param_row("host", ktui::TextBox().height(28.0f).bind_two_way(ui.host)),
                    param_row("port", number_box(ui.port)),
                }.spacing(8.0f)
            }.bind(&ktui::RenderVisibility::set_visible, is_remote),
            param_row("io-threads", number_box(ui.io_threads)),
            param_row("worker-threads", number_box(ui.worker_threads)),
            param_row("client-threads", number_box(ui.client_threads)),
            param_row("conns", number_box(ui.conns)),
            param_row("client-io", number_box(ui.client_io)),
            param_row("pipeline", number_box(ui.pipeline)),
            param_row("requests", number_box(ui.requests)),
            param_row("payload", number_box(ui.payload)),
            param_row("crc", ktui::ToggleSwitch().bind_two_way(ui.crc)),
            param_row("log", ktui::ComboBox {
                                 ktui::ComboBoxItem("off"),
                                 ktui::ComboBoxItem("sync_sim"),
                                 ktui::ComboBoxItem("async"),
                             }
                                 .selected_index(ui.log_idx.get())
                                 .bind_two_way(ui.log_idx)),
            ktui::HStack {
                ktui::Button("运行")
                    .variant(ktui::ButtonVariant::Accent)
                    .bind(&ktui::RenderButton::set_disabled, ui.running)
                    .on_click(on_run),
                ktui::Button("取消")
                    .bind(&ktui::RenderButton::set_disabled, not_running)
                    .on_click(on_cancel),
                ktui::Button("清空历史")
                    .bind(&ktui::RenderButton::set_disabled, ui.running)
                    .on_click(on_clear),
            }.spacing(8.0f)
        }.spacing(10.0f);

    left_panel = ktui::Box { std::move(left_panel) }.width(280.0f);

    // ------------------------------------------------------------------ 右栏：结果
    ktui::WidgetPtr chart = ktui::Chart()
                                .type(ktui::ChartType::Bar)
                                .x_labels(ui.chart_labels.get())
                                .series(ui.chart_series.get())
                                .bind(&ktui::RenderChart::set_x_labels, ui.chart_labels)
                                .bind(&ktui::RenderChart::set_series, ui.chart_series)
                                .show_legend(true)
                                .height(210.0f);

    ktui::WidgetPtr grid = ktui::DataGrid(
                               {
                                   ktui::DataGridColumn("#").width(44.0f),
                                   ktui::DataGridColumn("参数摘要").width(340.0f),
                                   ktui::DataGridColumn("QPS").width(110.0f).numeric(true),
                                   ktui::DataGridColumn("P99 (us)").width(100.0f).numeric(true),
                                   ktui::DataGridColumn("状态").width(110.0f),
                               },
                               ui.grid_rows.get())
                               .height(230.0f)
                               .tabular_nums(true)
                               .bind(&ktui::RenderDataGrid::reset_rows, ui.grid_rows);

    ktui::WidgetPtr right_panel =
        ktui::VStack {
            ktui::Text("最近一次").font_size(12.0f).color({0.62f, 0.62f, 0.62f, 1.0f}),
            ktui::Text().font_size(15.0f).tabular_nums(true)
                .bind(&ktui::RenderText::set_text, ui.summary),
            std::move(chart),
            std::move(grid),
            ktui::TextBlock().font_size(12.5f).overflow(ktui::TextOverflow::Wrap).max_lines(6)
                .bind(&ktui::RenderTextBlock::set_text, ui.error_text),
        }.spacing(12.0f).align_items(ktui::AlignItems::Stretch);

    win->set_content(ktui::HStack {
        std::move(left_panel),
        ktui::Expanded { std::move(right_panel) }.flex(1.0f),
    }.spacing(20.0f).padding(18.0f));

    win->on_close([&runner]() -> bool {
        runner.cancel();
        return true;
    });

    win->show();
    const int rc = app.run();
    runner.shutdown();
    return rc;
}

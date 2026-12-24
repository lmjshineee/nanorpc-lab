# 任务单：基于 KerneTile (KTUI) 的 NanoRPC 压测面板

> 执行者：pi（fast 模式）。严格按步骤推进，每步验收不过就停下汇报，不要跳步、不要绕过。

## 0. 目标与边界

做一个**可选构建**的桌面 GUI `nanorpc_dashboard`：填压测参数 → 点运行 → 调用现有 `rpc_bench` 子进程 → 解析输出 → 在表格和图表里展示 QPS / 尾延迟，多次运行可以并排对比。

**硬约束**
- 核心库 `nanorpc` 及现有 tests/bench/examples **不改任何源码**，仍然是 C++17。
- GUI 只用 C++20，且只对 `nanorpc_dashboard` 这个 target 生效（`target_compile_features(... cxx_std_20)`），不要改全局 `CMAKE_CXX_STANDARD`。
- 新开关 `NANORPC_BUILD_DASHBOARD` 默认 `OFF`。关闭时，现有构建/ctest 的结果必须与改动前**一模一样**。
- GUI 不链接 `nanorpc`，只通过子进程跑 `rpc_bench`，避免 C++17/20、异常/RTTI 两套规则互相影响。
- 遵守 KTUI 规则：GUI 代码不写 `try/catch/throw/dynamic_cast`；局部状态用 `ktui::State<T>`，**不能**绑定到栈上的 `Property<T>`。
- 不新增除 KerneTile 以外的第三方依赖。

**非目标**：不改 `rpc_bench` 的输出格式，不做实时流式指标，不做 Web/Android 版本。

## 1. 第一步 Spike：确认 macOS 能构建（必须先过）

1. 在仓库外的临时目录克隆 `https://github.com/Laster-dev/KerneTile`，记下当前 commit SHA。
2. `cmake --preset macos-release && cmake --build --preset macos-release`，然后运行 `ktui_gallery`。
3. 用单文件 SDK（`kernetile.hpp` + `kernetile.cpp`，或者 FetchContent 拉 KTUI target）写一个 hello window：一个 `Text` 加一个 `Button`，点按钮后计数 +1，确认能编译和交互。
4. 在 `kernetile.hpp` 里查清这三个 API 并记下来：**(a) 窗口和 app 的启动入口；(b) 从后台线程把结果投递回 UI 线程的方法（post / dispatch / invoke 之类）；(c) `Chart` 和表格（或 ListView）的用法**。

**验收**：gallery 和 hello 都能在 macOS 跑起来，(a)(b)(c) 都找到明确的 API。
**任一项不满足 → 停下汇报**（附报错和已查到的 API），不要自己换框架或手写线程投递的 hack。

## 2. 构建集成

- 新建目录 `dashboard/`，包含 `CMakeLists.txt`、`main.cpp`、`bench_runner.{hpp,cpp}`、`bench_parser.{hpp,cpp}`。
- 根目录 `CMakeLists.txt` 末尾追加（这是唯一允许改动根 CMake 的地方）：
  ```cmake
  option(NANORPC_BUILD_DASHBOARD "Build KTUI-based benchmark dashboard" OFF)
  if(NANORPC_BUILD_DASHBOARD)
      if(NANORPC_ENABLE_ASAN OR NANORPC_ENABLE_TSAN)
          message(FATAL_ERROR "Dashboard cannot be built with sanitizers")
      endif()
      add_subdirectory(dashboard)
  endif()
  ```
- `dashboard/CMakeLists.txt`：用 `FetchContent` 引入 KerneTile，**锁定到第 1 步记下的 SHA**（禁止用 `main` 或 `latest`）；同时支持 `-DKERNETILE_LOCAL_DIR=...` 做离线构建。关闭 KerneTile 自带的 examples 和 tests。KerneTile 的 target 需要屏蔽根目录全局的 `-Wpedantic` 告警（只对第三方生效，不要关掉我们自己代码的告警）。
- 用 `$<TARGET_FILE:rpc_bench>` 通过编译宏注入 `rpc_bench` 的路径，并加 `add_dependencies(nanorpc_dashboard rpc_bench)`。

## 3. 解析器（纯 C++，不依赖 UI，先写测试）

`bench_parser` 负责解析 `rpc_bench` stdout 的最后几行（格式以 [rpc_bench.cpp](../../bench/rpc_bench.cpp) 第 664–679 行为准）：

```
Successes: N Failures: N Retries: N
Wall Time (ms): F
QPS (req/s): F
Wire Throughput (MB/s): F
Latency (us): avg=F min=N p50=N p90=N p95=N p99=N p99.9=N max=N
```

- 输出 `std::optional<BenchResult>`；字段缺失或格式不对时返回 `nullopt`，并带上错误原因。**不允许用默认值 0 顶替缺失字段**。
- 新增测试 `tests/test_bench_parser.cpp`：用 C++17 编译，直接编进 `dashboard/bench_parser.cpp`（parser 不能依赖 KTUI），并在 `NANORPC_BUILD_DASHBOARD=ON` 时才注册到 ctest。用例至少覆盖：正常输出、缺 QPS 行、Failures>0、空输出、混入 `[warn]` 行。

## 4. 子进程运行器

`bench_runner`：用 `posix_spawn` 和 pipe 启动 `rpc_bench --key=value...`，在**后台线程**读完 stdout/stderr，再 `waitpid` 拿退出码，最后通过第 1 步查到的 UI 线程投递 API 把结果回传给 UI。

- 退出码非 0、被信号杀死、解析失败，都要作为错误显示在界面上，不能吞掉。
- 同一时间只允许一个任务在跑；运行期间禁用"运行"按钮。窗口关闭时如果子进程还在跑，先 `SIGTERM`，再 `waitpid`，不要留下僵尸进程。
- 参数白名单只用 `rpc_bench --help` 里列出的 key，数值在 UI 层先做范围校验。

## 5. 界面（Fluent 2，一个窗口）

```
┌ 参数（左栏）───────┐┌ 结果（右栏）──────────────────────┐
│ mode  inproc/remote ││ 最近一次：QPS / MB/s / P50 P99 P99.9 │
│ io / worker / client││ ───────────────────────────────── │
│ conns  pipeline     ││ Chart：各次运行的 QPS（柱）+ P99（线）│
│ requests  payload   ││ ───────────────────────────────── │
│ crc   log           ││ 历史表：#  参数摘要  QPS  P99  状态  │
│ [运行]   [清空历史] ││ 错误信息区（stderr 尾部 / 退出码）   │
└─────────────────────┘└───────────────────────────────────┘
```

- 参数默认值与 `rpc_bench` 保持一致；remote 模式才显示 host 和 port。
- 版面保持克制：靠分组和留白区分层级，不加多余的说明文字。

## 6. 验收（每条都要贴出命令和关键输出）

```bash
# A. 默认关闭：现有工程不受影响
cmake -S . -B build && cmake --build build -j4 && ctest --test-dir build --output-on-failure

# B. 开启面板
cmake -S . -B build_ui -DCMAKE_BUILD_TYPE=Release -DNANORPC_BUILD_DASHBOARD=ON
cmake --build build_ui -j4 && ctest --test-dir build_ui --output-on-failure   # 包含 test_bench_parser

# C. 构建时开启 sanitizer 必须明确报错
cmake -S . -B /tmp/x -DNANORPC_ENABLE_ASAN=ON -DNANORPC_BUILD_DASHBOARD=ON   # 预期 FATAL_ERROR
```

D. 手动测试 `./build_ui/dashboard/nanorpc_dashboard`：
1. 用默认参数运行，界面显示的 QPS 与命令行 `rpc_bench` 同参数的结果在同一量级。
2. 把 pipeline 从 1 改到 32 连跑两次，图表和历史表里出现两条记录。
3. 填一个非法 remote 端口，界面显示错误和退出码，不会卡死，也不会崩溃。
4. 运行中关闭窗口，确认没有残留的 `rpc_bench` 进程（`pgrep rpc_bench` 输出为空）。

## 7. 交付物

- 新增：`dashboard/*`、`tests/test_bench_parser.cpp`、本文件。
- 修改：根 `CMakeLists.txt`（只追加第 2 步那一段）、`README.md`（新增"可选：压测面板"小节，写明构建命令和锁定的 KerneTile SHA）。
- 最后汇报：改动文件清单、A–D 的执行结果、未验证项及原因。

## 风险

| 风险 | 处理 |
|---|---|
| KTUI 的 macOS 后端不成熟 | 第 1 步不通过就停下汇报 |
| FetchContent 需要联网 | 锁定 SHA，同时支持 `KERNETILE_LOCAL_DIR` 离线构建 |
| 项目较新、API 变化快 | 锁定 SHA；只用第 1 步实际验证过的 API |
| 全局 `-Wall -Wpedantic` 或 sanitizer 选项传染到第三方 | 第三方 target 单独屏蔽告警；开 sanitizer 时直接禁止构建面板 |

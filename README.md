# NanoRPC-Lab

[![CI](https://github.com/lmjshineee/nanorpc-lab/actions/workflows/ci.yml/badge.svg)](https://github.com/lmjshineee/nanorpc-lab/actions/workflows/ci.yml)

现代 C++17 从底层对象模型、并发原语、跨平台主从 Reactor 网络层到 Protobuf RPC 框架与高可用治理的一体化工程项目。

- **零额外重依赖**：核心静态库 `nanorpc::nanorpc` 仅依赖标准线程库与 Protobuf。
- **跨平台事件驱动**：Linux 原生 `epoll` + `eventfd`，macOS/BSD 原生 `kqueue` + `pipe`。
- **实测高性能**：经多轮 profiling 调优，64B 流水线小包达 **macOS TCP ~55 万 QPS / macOS UDS ~78 万 QPS / Linux `epoll` ~71 万 QPS**，4KB 大包吞吐达 **1,018 MB/s（~8.15 Gbps）**，开启异步日志性能保留 **99.1%**。
- **高可用与严格验证**：内置令牌桶限流、16 分片 LRU+TTL 幂等去重、客户端/服务端洋葱拦截器链、零依赖指标直方图与 Prometheus 导出、跨跳 Deadline 透传与服务端排队超时短路、优雅停机排空、主动在途取消、三态滑动窗口熔断器、尾延迟对冲（Hedged / Backup Requests）与客户端 `RR`/`SWRR`/`P2C` 负载均衡；12 套单测与端到端可靠性测试全量通过 **Release + ASan/UBSan + TSan**。

## 架构概览

```text
Client: Protobuf Stub
          └─► BalancedRpcChannel (ClientInterceptor, RR / SWRR / P2C, 三态熔断器, Hedged 对冲请求, 跨节点 Failover)
                └─► NanoRpcChannel (ClientInterceptor, 16 分片 In-flight 表, ScopedDeadline 继承, 主动取消, 指数退避重传)
                      └─► ConnPool (长连接池, 自动重连, Ping/Pong 心跳)
                            └─► FrameCodec (24B 定长二进制帧 + IEEE CRC32)

Server: Main Reactor (accept) ──► Sub-Reactors (epoll / kqueue, 64KB readv 聚散读, Deferred Batch Flush)
          └─► RpcServer (排队 Deadline 短路 ─► 令牌桶限流 ─► 16 分片幂等缓存 ─► ServerInterceptor ─► ThreadPool ─► 4KB 栈上 Arena)
                └─► AsyncLogger (4MB 定长块双缓冲异步刷盘)
```

## 模块结构

- **`labs/`（阶段 1：对象模型与编译链接验证实验）**
  - `01_vtable_inspector.cpp`：单/多继承 `this` 指针偏移（thunk）、构造/析构期 `vptr` 动态切换、手写 `vptr` 函数表强转调用
  - `02_memory_segments.cpp`：进程虚拟地址空间（`.text` / `.rodata` / `vtable` / `.data` / `.bss` / `Heap` / `Stack`）实测测绘
  - `03_ptr_vs_ref_asm.cpp`：指针与引用底层尺寸与 `-O0` 汇编等价性验证
  - `04_link_relocation/` & `inspect_internals.sh`：符号修饰（Name Mangling）、强弱符号、静态重定位反汇编对照
  - `05_virtual_inheritance.cpp` & `run_lab05.sh`：普通菱形继承 vs 虚菱形继承布局、`vbase_offset`/`offset_to_top` 负槽位与 construction vtable 验证
- **`include/nanorpc/concurrent/`（阶段 2：C++17 核心并发组件）**
  - `blocking_queue.hpp`：有界/无界线程安全阻塞队列（背压、超时弹出、`try_push_batch`、自适应 `pop_batch`、优雅关闭排空）
  - `thread_pool.hpp`：`150` 行（严格 ≤200 行），含 `ScopedThread` RAII、`submit`/`future`、零分配 `post` 快路径、批量入/出队与幂等优雅停机
  - `work_stealing_pool.hpp`：每 worker 缓存行对齐独立双端队列线程池（本地自适应 LIFO 批量弹出、`approx_size` + `try_to_lock` 非阻塞 FIFO 窃取、`max_queue_size` 背压与 `try_post_batch` 分块批量提交），已作为可选执行器接入 `RpcServer`，配套微基准 `bench/thread_pool_bench.cpp`
- **`include/nanorpc/log/` & `src/log/`（阶段 3：双缓冲异步日志）**
  - `async_logger.{hpp,cpp}`：仿 `muduo` 4MB 定长缓冲块双缓冲/多缓冲交换，前端栈格式化零堆分配，后端批量刷盘与超载丢弃保护；提供零分配 RAII `ScopedTraceId` 线程局部上下文守卫，自动为同请求日志打上 `[trace:<id>]` 标签
- **`include/nanorpc/net/` & `src/net/`（阶段 4：主从多 Reactor 网络底座）**
  - Linux `EPollPoller`（`epoll` + `eventfd`）与 macOS/BSD `KQueuePoller`（`kqueue` + `pipe`）
  - `EventLoop`：唤醒合并（Wakeup Coalescing）+ 输出聚合延迟批量刷新（Deferred Batch Flush，64KB 阈值立即刷盘，`shutdown_in_loop` 先排空再 `SHUT_WR`）；`wakeup_mtx_` 串行化跨线程关闭与唤醒
  - `SocketAddress`：统一支持 IPv4、IPv6（`::1`/`[::1]`/`::`）、DNS 主机名（`getaddrinfo` 多地址回退）与 Unix Domain Socket（`unix:///path/to.sock`，安全 `lstat` 清理与停机自动 `unlink`）
  - `Buffer`（64KB 栈 `extrabuf` `readv` 聚散读）、`Channel`（`weak_ptr tie` 生命周期防护）、`TimerQueue`（零系统调用最小堆定时器）、`TcpServer` / `TcpClient`
- **`proto/`、`include/nanorpc/rpc/` & `src/rpc/`（阶段 5：Protobuf RPC 与可靠性治理）**
  - 24B 定长二进制帧（`Magic` + `Version` + `Flags` + `RequestId(8B)` + `MetaLen` + `BodyLen` + `CRC32`）+ `RpcMeta`（含 `trace_id`、自定义 `headers` 与相对超时预算 `timeout_ms`，未设置时 proto3 零字节开销；含 `ERR_DEADLINE_EXCEEDED = 9`）+ Protobuf 载荷
  - 单连接 `RequestId` 全双工异步多路复用（16 分片 In-flight 表）、长连接池 `ConnPool`（自动重连 + Ping/Pong 心跳）、指数退避超时重传；支持全链路 `trace_id`、`headers` 与 `ScopedDeadline`（`rpc_context.hpp`）跨跳自动继承与单调收紧，以及 `NanoRpcController::StartCancel()` / `NotifyOnCancel()` 主动在途取消（覆盖重传退避期即时唤醒）
  - 拦截器与可观测性（`interceptor.hpp` / `metrics.hpp`）：支持 `ServerInterceptor` 与同步/异步 `ClientInterceptor` 洋葱模型链（`add_interceptor`），可用于鉴权短路、指标打点、Header 注入与异常隔离，空链走原子快路径零额外开销；内置零依赖 `MetricsRegistry` + 22 桶无锁 `LatencyHistogram` + 开箱即用指标拦截器（`make_server_metrics_interceptor` / `make_client_metrics_interceptor`）与标准 Prometheus 文本导出
  - `RpcServer`：4KB 栈缓冲 `google::protobuf::Arena` 消除每请求堆分配；支持通过 `RpcServerOptions::worker_pool_type` 在 `ThreadPool` 与 `WorkStealingPool` 间切换；支持 `graceful_stop(drain_timeout_ms)` 优雅停机排空（立即停接新连接/拒新请求、等待在途 RPC 完成、双跳屏障刷空 Sub-Reactor 延迟写缓冲后再关连接）；内置入队时间戳 + 排队/执行后 **Deadline 超时短路**、opt-in **令牌桶限流**（`rate_limiter.hpp`，`ERR_RATE_LIMITED`）与 **16 分片 LRU+TTL 幂等缓存**（`idempotency_cache.hpp`，按 `(client_id, req_id)` 隔离，`ERR_DEADLINE_EXCEEDED`/`ERR_TIMEOUT` 不入缓存）
  - 客户端集群治理：`load_balancer.hpp`（`RoundRobin` / `SmoothWeightedRoundRobin` / `P2C`）、`circuit_breaker.hpp`（三态 `Closed`/`Open`/`HalfOpen` 固定环分桶滑动窗口熔断器，支持错误率/慢调用率触发与代际防串扰的 `HalfOpen` 限流探测）与 `BalancedRpcChannel`（支持熔断/被动摘除、`ERR_DEADLINE_EXCEEDED`/`ERR_BAD_REQUEST` 不误熔断、跨节点 failover、动态 `update_endpoints`，以及 `NanoRpcController::set_backup_request_ms()` 尾延迟对冲请求 + 防放大令牌桶 + 胜出方主动取消慢路）
- **`bench/`（阶段 6：全链路压测与瓶颈剖析）**
  - `rpc_bench.cpp`：同步 / 异步流水线、多连接、日志模式（`off` / `async` / `sync_sim`）压测，输出 QPS、带宽与 P50/P95/P99/P99.9 尾延迟
  - `run_bench_matrix.sh` & `generate_report.py`：可复现 5 场景压测矩阵、`kv_server`/`kv_client` 冒烟与 Markdown 报告生成
  - 完整剖析报告与调优复盘见 [bench/benchmark_report.md](bench/benchmark_report.md) 与 [docs/architecture_and_interview_guide.md](docs/architecture_and_interview_guide.md)

## 核心性能摘要（Release `-O3 -DNDEBUG`，开启 CRC32）

| 平台与场景 | QPS (req/s) | 吞吐 (MB/s) | P50 / P99 (µs) |
| :--- | ---: | ---: | ---: |
| macOS `kqueue` + UDS（`worker=4, 64B, pipeline=32, log=off`） | **780,491** | 154.08 | **136 / 353** |
| Linux `epoll`（`worker=0 inline, 64B, pipeline=32, log=off`） | **711,386** | 140.44 | 146 / 395 |
| Linux `epoll`（`worker=4, 64B, pipeline=32, log=async`） | **521,662** | 102.98 | 211 / 498 |
| macOS `kqueue` + TCP（`worker=4, 64B, pipeline=32, log=off`） | **558,282** | 110.21 | 185 / 667 |
| macOS `kqueue` + TCP（`worker=4, 4096B, pipeline=32, log=off`） | **129,080** | **1,018.41** | 853 / 2,852 |

## 快速构建与验证

### 1. Release 编译与测试（12/12 套件）

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j4
ctest --test-dir build --output-on-failure
```

包含 12 项测试：`test_thread_pool`、`test_async_logger`、`test_reactor_net`、`test_rpc_framework`、`test_rpc_reliability`、`test_work_stealing_pool`、`test_load_balancer`、`test_rpc_e2e_reliability`、`test_rpc_interceptors_deadline`、`test_circuit_breaker_hedging`、`test_metrics_graceful_shutdown`、`test_bench_parser`。

运行阶段 1 底层实验：

```bash
./build/lab01_vtable
./build/lab02_memory
./build/lab03_ptr_ref
./build/lab04_linking
./build/lab05_virtual_inheritance
bash labs/inspect_internals.sh
```

### 2. Sanitizer 并发与内存安全验证

```bash
# ThreadSanitizer
cmake -S . -B build_tsan -DNANORPC_ENABLE_TSAN=ON
cmake --build build_tsan -j4
ctest --test-dir build_tsan --output-on-failure

# AddressSanitizer + UBSan
cmake -S . -B build_asan -DNANORPC_ENABLE_ASAN=ON
cmake --build build_asan -j4
ctest --test-dir build_asan --output-on-failure
```

### 3. 运行压测与基准

```bash
./build/rpc_bench --io-threads=2 --worker-threads=4 --client-threads=4 --conns=8 --pipeline=32 --requests=200000 --payload=64
./build/rpc_bench --transport=unix --io-threads=2 --worker-threads=4 --client-threads=4 --conns=8 --pipeline=32 --requests=200000 --payload=64
./build/rpc_bench --pool=work_stealing --io-threads=4 --worker-threads=8 --client-threads=4 --conns=8 --pipeline=32 --requests=200000 --payload=64
./build/thread_pool_bench

# 可复现 5 场景压测矩阵 + kv_server/kv_client 冒烟测试
bash bench/run_bench_matrix.sh ./build | python3 bench/generate_report.py
```

### 4. 在外部 CMake 项目中作为依赖引入

核心库 `nanorpc::nanorpc` 已与示例协议 `kv_service.proto` 完全解耦；被作为子目录引入时，`NANORPC_BUILD_{LABS,TESTS,EXAMPLES,BENCH}` 与 `NANORPC_ENABLE_INSTALL` 默认自动关闭，不污染宿主工程编译选项。

**方式 A：`add_subdirectory` / `FetchContent`**

```cmake
add_subdirectory(third_party/nanorpc-lab)
target_link_libraries(my_app PRIVATE nanorpc::nanorpc)
```

**方式 B：安装后通过 `find_package`**

```bash
cmake --install build --prefix /usr/local/nanorpc
```

```cmake
find_package(nanorpc CONFIG REQUIRED)
target_link_libraries(my_app PRIVATE nanorpc::nanorpc)
```

> 业务自定义 `.proto` 文件顶部需声明 `option cc_generic_services = true;`，由业务工程自行用 `protoc --cpp_out` 生成并链接。

### 5. Linux 容器原生 `epoll` 构建与测试

```bash
docker build -t nanorpc-lab:linux .
docker run --rm nanorpc-lab:linux

# 容器内 ASan+UBSan / TSan 验证
docker run --rm --cap-add=SYS_PTRACE --security-opt seccomp=unconfined nanorpc-lab:linux \
  bash -lc 'cmake -S . -B /tmp/build_tsan -DCMAKE_CXX_COMPILER=clang++ -DNANORPC_ENABLE_TSAN=ON && cmake --build /tmp/build_tsan -j && ctest --test-dir /tmp/build_tsan --output-on-failure'
docker run --rm --cap-add=SYS_PTRACE --security-opt seccomp=unconfined nanorpc-lab:linux \
  bash -lc 'cmake -S . -B /tmp/build_asan -DCMAKE_CXX_COMPILER=clang++ -DNANORPC_ENABLE_ASAN=ON && cmake --build /tmp/build_asan -j && ctest --test-dir /tmp/build_asan --output-on-failure'

# 容器内运行 5 场景压测矩阵
docker run --rm nanorpc-lab:linux bash bench/run_bench_matrix.sh ./build
```

### 6. 可选：压测面板（KTUI 桌面 GUI，默认关闭）

`nanorpc_dashboard` 是一个可选的桌面面板（当前仅在 macOS 上验证）：填参数 → 调起 `rpc_bench` 子进程 → 解析其 stdout → 表格 + 图表并排对比多次运行的 QPS / 尾延迟。核心库与现有 tests/bench/examples 不受影响，面板默认不构建。

```bash
cmake -S . -B build_ui -DCMAKE_BUILD_TYPE=Release -DNANORPC_BUILD_DASHBOARD=ON
cmake --build build_ui -j4
ctest --test-dir build_ui --output-on-failure   # 额外包含 test_bench_parser
./build_ui/dashboard/nanorpc_dashboard

# 离线构建：复用本地 KerneTile 源码目录（跳过 FetchContent 联网拉取）
cmake -S . -B build_ui -DCMAKE_BUILD_TYPE=Release -DNANORPC_BUILD_DASHBOARD=ON \
  -DKERNETILE_LOCAL_DIR=/path/to/KerneTile
```

- 面板只用 C++20（仅限 `nanorpc_dashboard` target），通过子进程调用 `rpc_bench`，不链接 `nanorpc`
- KerneTile (KTUI) 由 `FetchContent` 引入并锁定提交 `4db2937d10736eec62f3e7beeded912ea5830732`（`KERNETILE_PINNED_SHA` 可覆盖，不追 `main`）
- 与 sanitizer 互斥：同时开 `NANORPC_ENABLE_ASAN`/`NANORPC_ENABLE_TSAN` 与 `NANORPC_BUILD_DASHBOARD` 会在 configure 阶段直接报 `FATAL_ERROR`

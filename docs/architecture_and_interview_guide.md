# NanoRPC-Lab 架构走读与 C++ 后端面试指南

> 所有事实、路径与性能数据均取自仓库当前代码与 `README.md` / `bench/benchmark_report.md`（Release `-O3 -DNDEBUG`，Apple Silicon arm64 `AppleClang 21.0.0` + `libprotoc 37.0`，Linux 对照为 Ubuntu 24.04 `aarch64` `GCC 13.3.0` + `libprotoc 3.21.12`）。

---

## 1. 整体架构与一次 RPC 请求全链路

### 1.1 阶段划分与模块职责（Stage 1–6）

| 阶段 | 目录 / 代表文件 | 核心职责 |
| :--- | :--- | :--- |
| **Stage 1 对象模型与链接** | `labs/01_vtable_inspector.cpp`、`02_memory_segments.cpp`、`03_ptr_vs_ref_asm.cpp`、`04_link_relocation/`、`05_virtual_inheritance.cpp`、`labs/inspect_internals.sh` | 验证单/多/虚菱形继承 `vptr` 布局、`this` 调整 thunk、`vbase_offset`/`offset_to_top` 负槽位与 construction vtable、段布局、指针与引用 `-O0` 汇编等价、Name Mangling 与静态重定位 |
| **Stage 2 并发原语** | `include/nanorpc/concurrent/blocking_queue.hpp`、`thread_pool.hpp`、`work_stealing_pool.hpp` | 有界/无界阻塞队列（背压、超时弹出、`try_push_batch`、自适应 `pop_batch`、优雅关闭排空）；`150` 行 `ThreadPool`（`ScopedThread` RAII、`packaged_task`/`future`、`post` 零分配快路径、幂等 `shutdown`）；缓存行对齐 `WorkStealingPool`（每 worker 独立 deque、本地 LIFO 批量弹出、`approx_size`+`try_to_lock` FIFO 窃取、`max_queue_size` 背压与 `try_post_batch`，已接入 `RpcServer`） |
| **Stage 3 异步日志** | `include/nanorpc/log/async_logger.hpp`、`src/log/async_logger.cpp` | 仿 muduo 4MB（`kBufferSize = 4 * 1024 * 1024`）定长缓冲块双缓冲/多缓冲交换；前端栈格式化零堆分配，后端批量 `fwrite` 刷盘，超载丢弃计数 `dropped_buffers_`；零分配 RAII `ScopedTraceId` 自动将 `[trace:<id>]` 写入栈格式化日志头 |
| **Stage 4 主从 Reactor 网络层** | `include/nanorpc/net/*.hpp`、`src/net/*.cpp`（`socket_address.cpp`、`epoll_poller.cpp` / `kqueue_poller.cpp`） | `EventLoop` + `Poller`（Linux `epoll`+`eventfd` / macOS `kqueue`+`pipe`）+ `SocketAddress`（IPv4/IPv6/DNS 多地址回退/`unix://` UDS）+ `TimerQueue` 最小堆 + `Buffer`（`readv` 64KB 栈 `extrabuf`）+ `Channel`（`weak_ptr` tie）+ `TcpConnection` / `TcpServer` / `TcpClient` |
| **Stage 5 RPC 框架与高可用治理** | `proto/rpc_meta.proto`、`proto/kv_service.proto`（已解耦至 `nanorpc_kv_proto`）、`include/nanorpc/rpc/*.hpp`、`src/rpc/*.cpp` | 24B 二进制帧 `FrameCodec`；`RpcMeta` 全链路 `trace_id`、自定义 `headers` 与跨跳相对预算 `timeout_ms`（未设置零字节开销；含 `ERR_DEADLINE_EXCEEDED = 9`）；`interceptor.hpp`（客户端/服务端洋葱模型拦截器链，空链零额外开销、异常统一收敛为 `ERR_INTERNAL`）；`metrics.hpp`（零依赖 `MetricsRegistry` + 22 桶无锁 `LatencyHistogram` + 指标拦截器 + Prometheus 0.0.4 导出）；`rpc_context.hpp`（线程局部 `ScopedDeadline` 单调收紧与跨跳预算继承）；`circuit_breaker.hpp`（三态固定环滑动窗口熔断器，支持错误率/慢调用率与代际防串扰 `HalfOpen` 探测）；`NanoRpcChannel`（16 分片 In-flight 表、`RequestId` 多路复用、超时定时器、指数退避重传、`StartCancel()`/`NotifyOnCancel()` 主动在途取消、跨跳自动继承 `ScopedTraceId` 与 `ScopedDeadline`）；`ConnPool`（长连接池 + 自动重连 + Ping/Pong 心跳）；`RpcServer`（4KB 栈 `Arena`、`graceful_stop()` 优雅停机排空与 I/O 刷盘屏障、排队/执行后 Deadline 超时短路、opt-in 令牌桶限流 `TokenBucketLimiter`、16 分片 LRU+TTL `IdempotencyCache` 先编码校验再入缓存）；客户端 `LoadBalancer`（`RR`/`SWRR`/`P2C`）+ `BalancedRpcChannel`（三态熔断 / 被动摘除、尾延迟对冲 Hedged Requests + 防放大令牌桶 + 胜出方主动取消慢路、跨节点 failover、动态 `update_endpoints`） |
| **Stage 6 压测与剖析** | `bench/rpc_bench.cpp`、`thread_pool_bench.cpp`、`run_bench_matrix.sh`、`generate_report.py`、`benchmark_report.md`、`dashboard/` | 同步 / 异步流水线 / 多连接 / 日志模式（`off`/`async`/`sync_sim`）压测，输出 QPS、带宽与 P50/P95/P99/P99.9，配合 `/usr/bin/sample` 定位瓶颈，提供自动报告生成脚本与可选 KTUI 桌面面板 |

### 1.2 一次 RPC 请求全链路

```mermaid
flowchart LR
    subgraph Client["客户端进程"]
        App["业务代码 / kv_client"] --> Stub["Protobuf Stub"]
        Stub --> Ch["NanoRpcChannel\n16 分片 In-flight 表\nRequestId 自增"]
        Ch --> CP["ConnPool\nRR 取健康长连接 + 心跳"]
        Ch --> Tm["TimerQueue\n超时 / 指数退避重传"]
        Ch --> ENC["FrameCodec::encode"]
    end

    subgraph Wire["24B 二进制帧"]
        F["[0..1] magic 0x4E52 'NR'\n[2] version=1\n[3] flags(bit0 CRC32)\n[4..11] request_id (BE u64)\n[12..15] meta_len\n[16..19] body_len\n[20..23] crc32\n+ RpcMeta + Protobuf body"]
    end

    subgraph Server["服务端进程（1 Main Reactor + N Sub-Reactors）"]
        MR["Main Reactor\naccept 新连接"] --> SR["Sub Reactor EventLoop\nepoll / kqueue"]
        SR --> BUF["Buffer::read_fd\nreadv 64KB 栈 extrabuf"]
        BUF --> DEC["FrameCodec::try_decode\n校验 Magic/Version/CRC32"]
        DEC --> PE["EventLoop Deferred Batch Flush\nin_batch_ 聚合 → flush_pending_conns"]
        DEC --> TP["ThreadPool\ntry_push_batch / pop_batch 自适应"]
        TP --> AR["RpcServer::execute_rpc_request\n4KB 栈缓冲 google::protobuf::Arena"]
        AR --> RESP["响应帧 → TcpConnection::send_in_loop\noutput_buffer_ 64KB 阈值立即刷盘"]
        SR --> LOG["AsyncLogger\n4MB 缓冲块双缓冲异步刷盘"]
    end

    App ~~~ Wire
    ENC --> F
    F --> SR
    RESP --> Ch
```

链路要点：

1. **发送**：`NanoRpcChannel::CallMethod`（同步/异步统一走 `start_async_call`）分配全局递增 `req_id`，记录到 16 分片 `unordered_map<uint64_t, shared_ptr<CallContext>>`（分片键 `req_id & 15`，无嵌套锁）。
2. **派发**：`dispatch_attempt` 经 `ConnPool::acquire_connection` 轮询取一条健康长连接，将**超时定时器 + 非阻塞发送**融合为一次 `run_in_loop`，投递到该连接所属 I/O Loop。
3. **编码**：`FrameCodec::encode` 单次分配产出 `[24B header][RpcMeta][Protobuf body]`，CRC32 覆盖 meta+body。
4. **服务端收包**：Sub Reactor 的 `Buffer::read_fd` 用 `readv` 把内核数据直接读入 4KB 常驻缓冲 + 64KB 栈 `extrabuf`；`RpcServer::on_message` 循环 `try_decode` 拆帧，把整批请求通过 `try_push_batch` 一次加锁推给 `ThreadPool`（`worker_threads == 0` 时 inline 执行）。
5. **执行**：`execute_rpc_request` 在 4KB 栈缓冲 `initial_block` 的 `google::protobuf::Arena` 上分配请求/响应消息并调用 `Service::CallMethod`，消除每请求堆分配。
6. **回包与刷新**：响应先写入连接 `output_buffer_`；批处理窗口内由 `in_batch_` 聚合，批末 `flush_pending_conns()` 统一刷盘；单连接待发数据达 `64KB` 阈值立即刷盘；`shutdown_in_loop()` 先刷空缓冲再发 `SHUT_WR`。
7. **匹配与日志**：客户端 `on_inbound_frame` 按 `request_id` 找到对应分片 `CallContext`，完成回调或触发重传；`AsyncLogger` 前端写 4MB 定长块，后台线程交换缓冲批量 `fwrite` + `fflush`。

---

## 2. 真实踩坑与两轮性能优化复盘

### 2.1 第一轮：采样定位头号热点 + 3 项零风险优化（v1 → v2）

采样命令（1ms 调用栈采样）：

```bash
./build/rpc_bench --io-threads=2 --worker-threads=4 --client-threads=4 --client-io=2 \
  --conns=8 --pipeline=32 --requests=400000 --payload=64 --crc=1 --log=off \
  --profile-out=/tmp/sample_profile_v1.txt
```

v1 采样栈顶热点（采样命中数）：

| 排名 | 符号 | 命中 | 根因 |
| :--- | :--- | ---: | :--- |
| 1 | `write`（`EventLoop::wakeup`） | **612** | 每次 `queue_in_loop`（挂定时器、投递发送、取消定时器）都无条件写唤醒管道，单次 RPC 产生 3～4 次冗余写系统调用 |
| 2 | `__sendto`（`TcpConnection::send_in_loop`） | 502 | 每响应帧一次内核发送 |
| 3 | `kevent`（`KQueuePoller::poll`） | 335 | I/O 多路复用等待 |
| 4 | `__psynch_mutexwait`（`BlockingQueue` / `EventLoop::mtx_`） | 228 | 单次 `readv` 解出多帧后逐帧加锁入队 |
| 5 | `readv`（`Buffer::read_fd`） | 98 | 64KB 栈 `extrabuf` 聚散读 |
| 6 | `_xzm_free_tc` / `_xzm_malloc_tc` | 52 | `std::function` 闭包与 Protobuf 动态消息分配 |

三项针对性优化：

1. **Wakeup Coalescing（`src/net/event_loop.cpp`）**：在 `EventLoop::mtx_` 下维护 `wakeup_pending_`，本轮 `pending_functors_` 首次入队才 `wakeup()`，`do_pending_functors()` 批量 `swap` 时复位——**`write` 命中从 612 降到 42（-93.1%）**，彻底退出头号热点；`read`（管道排空）72 → 33（-54.2%）。
2. **Loop 亲和的定时器 + 发送融合（`src/rpc/rpc_channel.cpp`）**：超时定时器直接挂到目标 `TcpConnection` 所属 `EventLoop`，注册最小堆定时器与发送请求帧合并为 1 次 `run_in_loop`；回包在同线程时 `cancel_timer` 直接 `O(1)` 擦除，零跨线程投递、零锁取消。
3. **`BlockingQueue::try_push_batch`（`include/nanorpc/concurrent/blocking_queue.hpp`）**：服务端单次 `readv` 拆出的整批请求一次加锁入队，`__psynch_mutexwait` 228 → 183（-19.7%）。

v1 → v2 核心指标：

| 场景 | 优化前 QPS | 优化后 QPS | 提升 | 优化前 P50 / P99 (µs) | 优化后 P50 / P99 (µs) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| 异步多路复用（`pipeline=32, worker=4, 64B`） | 176,054 | **294,294** | **+67.2%** | 650 / 1,718 | **384 / 1,030** |
| 异步多路复用（`pipeline=32, IO-inline, 64B`） | 196,150 | **279,109** | **+42.3%** | 592 / 1,399 | **433 / 952** |
| 同步阻塞（`pipeline=1, worker=4, 64B`） | 68,440 | **75,438** | **+10.2%** | 56 / 95 | **50 / 87** |

尾延迟：`worker=4, pipeline=32` 场景 P99.9 从 **4,865 µs 降至 1,514 µs（-68.9%）**。

v1 优化后多维度矩阵（Release）：

| 维度 | 配置 | QPS | 带宽 (MB/s) | P50 / P99 (µs) | 结论 |
| :--- | :--- | ---: | ---: | ---: | :--- |
| 同步基线 | `conns=4, pipeline=1, 64B, log=off` | 75,437.67 | 14.89 | 50 / 87 | 单次 RTT 50 µs，`TCP_NODELAY` 消除 Nagle |
| 标准主从+线程池 | `conns=8, pipeline=32, worker=4, 64B, log=off` | 294,294.43 | 58.10 | 384 / 1,030 | `RequestId` 单连接多路复用吃满多核 |
| 异步日志 | `..., log=async` | 291,598.51 | 57.56 | 392 / 945 | 30 万条日志仅损耗 <1%（保留 99.1%） |
| 同步日志对照 | `..., log=sync_sim` | 123,024.22 | 24.29 | 1,030 / 1,310 | 同步锁 + `fflush` 使 QPS 暴跌 58.2% |
| 4KB 大包 | `..., 4096B, log=off` | 103,811.97 | 819.05 | 1,118 / 3,710 | 64KB `readv` 支撑 6.55 Gbps 有效载荷 |

### 2.2 第二轮优化（v2 → v3）与线上级缺陷修复

1. **Deferred Batch Flush（`src/net/event_loop.cpp`）**：事件分发、定时器处理、`do_pending_functors()` 批处理窗口内置 `in_batch_`，连接发送先聚合进 `output_buffer_`，批末统一 `flush_pending_conns()`；单连接达 **64KB** 阈值立即刷盘；**`shutdown_in_loop()` 必须先刷空缓冲再发 `SHUT_WR`**，否则优雅关闭会丢弃尾包。
2. **4KB 栈缓冲 `google::protobuf::Arena`（`src/rpc/rpc_server.cpp:141-145`）**：`alignas(8) char arena_buf[4096]` 设为 `ArenaOptions::initial_block`，请求/响应消息零堆分配，兼容 Linux Protobuf 3.21.12 与 macOS 37.0。
3. **自适应 `pop_batch`（`include/nanorpc/concurrent/thread_pool.hpp` + `blocking_queue.hpp`）**：`worker_loop()` 复用批缓冲，弹出量 `min(max_batch=8, max(1, avail/2))`，一次原子累计 `completed_`，兼顾突发吞吐与小队列负载均衡。
4. **`kCrcMismatch` 丢 `request_id` bug（`src/rpc/frame_codec.cpp`）**：原实现先校验 CRC 后填充 `out->request_id`，导致 CRC 错误响应携带 `request_id=0`，客户端无法匹配 In-flight 表。修复为**校验前先填充 `request_id`**，`tests/test_rpc_framework.cpp` 增加回归断言 `out.request_id == 77`。
5. **Linux TSan 捕获的 `eventfd` close-vs-write 竞态（`src/net/event_loop.cpp`）**：`~EventLoop()` 关闭 `wakeup fd` 与跨线程 `quit()`/`wakeup()` 的 `write()` 并发访问同一 fd，TSan 在 `test_reactor_net` 报 2 处数据竞争。引入 `wakeup_mtx_` 串行化"析构关闭"与"跨线程唤醒写"；Linux `handle_wakeup()` 改为单次 8 字节 `eventfd` `read()`；`#if !defined(__linux__)` 保护 `set_nonblock_cloexec`。修复后 Linux TSan `test_reactor_net` 连续 **5/5** 通过零告警。

### 2.3 macOS `kqueue` 与 Linux `epoll` 实测对比（v2 → v3）

macOS v2 → v3（`requests=300000, payload=64B, crc=1`）：

| 场景 | v2 QPS | v3 QPS | 提升 | v2 P50/P99 | v3 P50/P99 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `worker=4, io=2, conns=8, pipeline=32, log=off` | 294,294.43 | **499,109.09** | **+69.6%** | 384 / 1,030 | 208 / 778 |
| `worker=0 inline, io=4, conns=8, pipeline=32, log=off` | 279,108.82 | **444,967.69** | **+59.4%** | 433 / 952 | 204 / 708 |
| `worker=4, io=2, conns=8, pipeline=32, log=async` | 291,598.51 | **485,913.76** | **+66.6%** | 392 / 945 | 217 / 663 |

macOS v3 压测矩阵（`bash bench/run_bench_matrix.sh ./build`）：

| 场景 | 请求数 | QPS | 带宽 (MB/s) | P50 / P99 / P99.9 (µs) |
| :--- | ---: | ---: | ---: | ---: |
| `async worker=4 64B log=off` | 200k | 454,988.29 | 89.82 | 219 / 1,472 / 3,298 |
| `async worker=0 inline 64B log=off` | 200k | 484,845.25 | 95.71 | 196 / 678 / 747 |
| `sync pipeline=1 worker=4 64B log=off` | 50k | 73,177.74 | 14.45 | 52 / 90 / 107 |
| `async worker=4 64B log=async` | 200k | 514,649.00 | 101.60 | 216 / 536 / 758 |
| `async worker=4 4096B log=off` | 100k | 129,079.91 | **1,018.41** | 853 / 2,852 / 3,784 |

Linux `epoll`（Ubuntu 24.04 OrbStack `linux/aarch64`）v2 → v3（matrix 200k；4096B 为 100k；sync 为 50k）：

| 场景 | v2 QPS | v3 QPS | 提升 | v3 `wakeup_mtx_` 修复后 sanity |
| :--- | ---: | ---: | ---: | ---: |
| `async worker=4 64B log=off` | 407,470.63 | 471,681.22 | +15.8% | **512,943.11**（+25.9%） |
| `async worker=0 inline 64B log=off` | 494,892.60 | **705,578.05** | **+42.6%** | **711,386.98**（+43.7%） |
| `sync pipeline=1 worker=4 64B log=off` | 81,270.58 | 81,613.65 | — | — |
| `async worker=4 64B log=async` | 413,542.84 | 521,662.07 | +26.1% | — |
| `async worker=4 4096B log=off` | 89,104.09 | 89,382.69 | — | — |

要点：延迟敏感的小包流水线场景提升最大（macOS +69.6%、Linux inline +43.7%）；同步阻塞场景因瓶颈在单连接 RTT 而不在批量路径，提升有限（Linux 持平、macOS v1 仅 +10.2%）；4KB 大包在 Linux 上吞吐约 705 MB/s，macOS v3 达 1,018.41 MB/s（约 8.15 Gbps）。

### 2.4 验证状态矩阵

| 平台 / 工具链 | 构建 | 告警 | `ctest` | 覆盖说明 |
| :--- | :--- | ---: | ---: | :--- |
| macOS `arm64` `AppleClang`（`kqueue` + pipe，`libprotoc 37.0`） | `build` Release | 0 | 12/12 | 全量核心 + 限流/幂等/负载均衡/Work-Stealing/拦截器/Deadline/熔断/对冲/指标/优雅停机端到端测试 |
| macOS `arm64` | `build_asan` (ASan+UBSan) | 0 | 12/12 | 零越界/悬空指针/未定义行为 |
| macOS `arm64` | `build_tsan` (TSan) | 0 | 12/12 | 零数据竞争 |
| Linux `aarch64` `GCC 13.3.0`（`EPollPoller` + `eventfd`，`libprotoc 3.21.12`） | `build` Release | 0 | 12/12（CI 覆盖） | 容器原生 `epoll` 与外部消费者验证 |
| Linux `aarch64` `Clang 18.1.3` | `/tmp/build_asan` / `build_tsan` | 0 | 12/12（CI 覆盖） | `wakeup_mtx_` 修复后 TSan 连续 5/5 零告警 |

---

## 3. 高频 C++ 后端面试追问速查表

| 追问 | 回答要点（映射真实源码） |
| :--- | :--- |
| **虚函数表、多继承 `this` 调整与 thunk？** | `labs/01_vtable_inspector.cpp` 实测：单继承对象首地址即 `vptr` 指向的虚表入口；多继承下第二基类子对象偏移非 0，通过其 vtable 槽中的 **thunk** 在调用前对 `this` 做常量加减修正；构造期先切到当前类 `vptr`、析构期再逐层切回，所以构造函数内调用虚函数不会落到派生类实现；实验还手写 vptr 函数表强转调用验证虚表即"函数指针数组"。 |
| **引用与指针底层有区别吗？** | 语义上引用必须绑定且不可重绑、无空值；底层实现与指针等价——`labs/03_ptr_vs_ref_asm.cpp` 在 `-O0` 下验证 `sizeof`、传参/取址汇编一致，引用通常以隐式指针传递；`labs/02_memory_segments.cpp` 额外测绘了 `vtable` 位于 `.rodata`、栈向下增长、`.bss` 归零等段布局。 |
| **150 行线程池如何做优雅停机？** | `include/nanorpc/concurrent/thread_pool.hpp`（严格 ≤200 行，当前 150 行）：`ScopedThread` RAII 析构自动 `join` 防 `std::terminate`；`shutdown()` 幂等——`BlockingQueue::close()` 置位 `closed_` 并 `notify_all`，`worker_loop()` 在 `pop_batch` 返回 0 时退出（关闭前先排空队列），`join_mtx_` 保护重复 `join`；`submit` 返回 `std::future` 并在关闭后抛异常，`post` 是零分配快路径，`try_post_batch` 支持批量入队。 |
| **阻塞队列如何避免惊群与锁竞争？** | `include/nanorpc/concurrent/blocking_queue.hpp`：单 `mtx_` + `not_empty_` / `not_full_` 双条件变量；有界模式 `push` 满时阻塞形成背压；`try_push_batch` 一次加锁推整批并按数量选择 `notify_one` / `notify_all`；`pop_batch` 自适应取 `min(8, max(1, avail/2))`，小队列保证多 worker 负载均衡、大队列摊薄锁开销。 |
| **`Channel::tie` 的 `weak_ptr` 防悬空原理？** | `include/nanorpc/net/channel.hpp` / `src/net/channel.cpp`：`TcpConnection` 构造时 `channel_->tie(shared_from_this())`；`handle_event()` 先 `tie_.lock()` 提升为 `shared_ptr` 再执行回调（`handle_event_with_guard`），保证事件分发期间连接对象不被另一线程析构，避免 `this` 悬空；连接销毁时 `weak_ptr` 自动失效，无循环引用。 |
| **LT vs ET 与 `readv` 64KB `extrabuf`？** | 本项目 `src/net/epoll_poller.cpp` 使用 **LT（水平触发，未设置 `EPOLLET`）**：`TcpConnection::handle_read()` 每次事件调用一次 `Buffer::read_fd`，未读完的数据内核会继续通知，逻辑简单且不易漏事件；ET 则要求一次事件内循环 `read` 到 `EAGAIN`，少一次 `epoll_wait` 唤醒但实现更重。分流读由 `src/net/buffer.cpp:9` 的 `char extrabuf[65536]` + `readv` 两段 iovec 实现：先填 4KB 常驻 `Buffer`（`kInitialSize = 4096`），溢出部分零额外 `read` 落入栈缓冲再 `append`，空闲连接仅占 4KB 内存；`kqueue_poller.cpp` 是 macOS 对等实现。 |
| **双缓冲异步日志为何不拖慢 QPS？** | `src/log/async_logger.cpp` + `include/nanorpc/log/async_logger.hpp`：前端把日志格式化进 4MB（`kBufferSize`）定长 `FixedBuffer`，写满才将该块指针交给后台（`buffers_` 队列），前端立即切到备用块，全程持锁极短且无堆分配；后台线程攒批 `fwrite` 并合并 `fflush`，积压过载时按策略丢弃并计数 `dropped_buffers_`。实测 `log=async` 相对 `log=off` 性能保留 99.1%（291,598 vs 294,294 QPS），而 `sync_sim` 同步刷盘 QPS 暴跌 58.2%。 |
| **单连接 `RequestId` 多路复用与幂等超时重传？** | `include/nanorpc/rpc/rpc_channel.hpp`：`next_req_id_` 全局原子自增，In-flight 表按 `req_id & 15` 拆 16 分片，每分片独立 `mutex` 覆盖 `unordered_map<uint64_t, shared_ptr<CallContext>>`，避免单锁瓶颈与嵌套锁；`RequestId` 是 24B 帧头大端 u64，允许乱序回包精准匹配。`handle_timeout(req_id, expected_attempt)` 校验 attempt 版本防旧定时器误杀；仅 `idempotent == true` 的请求按 `max_retries` + `backoff_ms` 指数退避重传（`total_retries_` / `total_timeouts_` 计数）；连接侧由 `ConnPool` 轮询取健康长连接 + 周期 Ping/Pong 心跳 + 后台自动重连。 |
| **服务端限流与幂等缓存为什么按那个顺序执行？** | `src/rpc/rpc_server.cpp`：`TokenBucketLimiter` 放在 `execute_rpc_request` 最前面，先于幂等缓存与业务执行，防止异常重试风暴打穿服务；随后对 `idempotent && client_id != 0` 的请求按 `(client_id, req_id)` 混合键查询 16 分片 LRU+TTL `IdempotencyCache`（`include/nanorpc/rpc/idempotency_cache.hpp`），命中时校验四元组防哈希碰撞并直接回放缓存结果，不缓存 `ERR_RATE_LIMITED`/`ERR_CRC_MISMATCH`/`ERR_BAD_REQUEST`。 |
| **客户端负载均衡（SWRR / P2C）与故障摘除怎么防并发析构？** | `include/nanorpc/rpc/load_balancer.hpp` 实现 `RoundRobin`、Nginx 风格平滑加权轮询 `SmoothWeightedRoundRobin` 和 `P2CLoadBalancer`（随机抽 2 个健康节点，按 `(inflight + 1) * ewma_latency_us` 选更轻更快者，避开慢节点）。`src/rpc/balanced_rpc_channel.cpp` 对连续失败达阈值的节点执行被动摘除并在冷却期后恢复探测；每个 `EndpointState` 用 `active_dispatches` 非阻塞共享门控，使并发 `CallMethod` 不互相串行，同时 `update_endpoints`/`shutdown` 等待在途分发归零并在无锁状态下安全销毁底层 `NanoRpcChannel`。 |
| **分布式 `trace_id` 与自定义 `headers` 如何零侵入全链路透传？** | `proto/rpc_meta.proto` 新增 proto3 字段 `trace_id = 9`、`headers = 10`（未设置时序列化 0 字节，热路径零损耗）。`RpcServer::execute_rpc_request` 入口通过零堆分配 RAII `log::ScopedTraceId`（`thread_local std::string_view`，禁止绑定右值 `std::string&&` 防悬空）将入站 `trace_id` 绑定到当前 worker 线程，一方面使业务中任意 `LOG_*` 自动带 `[trace:<id>]`，另一方面下游出站 `NanoRpcChannel`/`BalancedRpcChannel` 未显式设置 `trace_id` 时自动继承 `current_trace_id()` 实现 A→B→C 跨跳隐式透传；重试、幂等缓存回放（`CachedRpcResult` 缓存响应头）与 `BalancedRpcChannel` 跨节点 failover 全程保真请求/响应头。 |
| **拦截器链、跨跳 Deadline 透传与主动在途取消怎么做到零热路径损耗且无竞态？** | ① 线缆协议 `RpcMeta::timeout_ms = 11` 仅在设置 deadline 或继承 `ScopedDeadline` 时写入（proto3 未设置 0 字节），跨进程传相对剩余毫秒数规避机器时钟偏移；② 服务端在 I/O 线程收到完整帧即打 `steady_clock` 时间戳，worker 线程先算排队耗时，超时直接返回 `ERR_DEADLINE_EXCEEDED` 短路（不消费限流、不执行业务、不进幂等缓存），执行期通过 `ScopedDeadline`（`min(prev, cur)` 单调收紧）把剩余预算自动透传到下游 A→B→C，且下游未显式调用 `set_timeout_ms` 时不会误把大 deadline 截断到默认 1s；③ 客户端/服务端拦截器采用洋葱模型（`interceptor.hpp`），客户端用 `std::atomic<bool> has_interceptors_` 守卫快路径、服务端判断 `interceptors_.empty()`，无拦截器时零锁零拷贝；④ 主动在途取消由 `NanoRpcController` 通过 `weak_ptr<CancelTarget>` 绑定 `CallContext` / `BalancedCall`，`StartCancel()` 先执行 `NotifyOnCancel` 回调再触发 `cancel_in_flight` / 退避期立即 `finalize_call`，配合 `CallbackGate` 与 `ctx->mtx` 单次完成保护，释放锁和 gate 后才回调用户 `done->Run()`，避免与 `shutdown()` 死锁或 UAF。 |
| **三态熔断器（Circuit Breaker）与尾延迟对冲（Hedged Requests）如何防雪崩、防探针串扰与防栈对象 UAF？** | ① `circuit_breaker.{hpp,cpp}` 用 10 槽固定环时间分桶零分配统计滑动窗口错误率与慢调用率，达到 `min_request_volume` 才允许触发 `Closed -> Open`；`Open` 冷却后进入 `HalfOpen` 并生成单调 `half_open_epoch_`，只允许有限并发探针（`half_open_max_probes`），旧代际在途请求回包（`epoch` 不匹配）或客户端取消（`release_probe`）均不会污染当前探针计数；② `BalancedRpcChannel` 仅对 `idempotent == true` 且配置 `backup_request_ms > 0` 的请求启动尾延迟对冲，严格避开在途/已失败节点，并由防放大令牌桶（每主请求 `+hedge_budget_ratio`、每对冲 `-1.0`）限制全集群慢化时的额外流量上限；③ 开启对冲时 `BalancedCall` 拥有独立的 `request_copy` 与 `response_prototype`，每路并发副本写入各自 `scratch_response`，仅唯一胜出者在 `call->mtx` 下 `CopyFrom` 到用户 `response` 并主动 `StartCancel()` 慢路；对冲定时器仅持 `weak_ptr<BalancedCall>` 且先校验 `completed_fast`，彻底消除主路秒回后迟到定时器访问已销毁栈对象的 UAF。 |
| **服务端优雅停机排空（Graceful Shutdown）为什么不能直接调 `tcp_server.stop()`，以及如何不丢尾包？** | 直接调 `stop()` 会立即拆断所有连接，导致 worker 正在执行的在途 RPC 回包丢弃并触发客户端 `ERR_NETWORK`。`RpcServer::graceful_stop(drain_timeout_ms)` 分四步：① `seq_cst` 置位 `draining_`（与 `on_message` 的 `in_flight_requests_.fetch_add` 构成 Dekker 屏障，防止新请求溜入排空窗口）并调 `TcpServer::stop_accepting()` 立即关闭监听 fd / 清理 UDS 文件，阻止新连接同时保留已有连接；② 已有连接上的新请求直接快速回复 `"Server shutting down"`；③ `drain_cv_.wait_until` 等待在途 `in_flight_requests_` 归零或超时；④ 调用 `TcpServer::drain_io_loops()` 向每个 Sub-Reactor 投递**双跳屏障**（第一跳排在 worker 已投递的 `send_in_loop` 之后，第二跳执行在 `do_pending_functors()` 尾部 `flush_pending_conns()` 刷盘完成之后），确保最后一帧响应写入内核 socket 缓冲后再执行 `stop()` 拆连接与关线程池。 |
| **同机 UDS 为什么小包快 ~40% 而大包持平？DNS 多地址如何回退？** | `src/net/socket_address.cpp` + `src/net/tcp_client.cpp` + `bench/benchmark_report.md` §8：UDS（`AF_UNIX`）跳过内核 TCP 状态机、IP 头封装、环回路由与软中断，直接在内核 socket 缓冲间拷贝，所以 64B 同步 RTT 从 51 µs 降到 35 µs（-31.4%）、流水线吞吐从 558k 升至 780k QPS（+39.8%）、P99 降 47.1%；而 4KB 大包瓶颈转移到内存拷贝带宽 + CRC32 + Protobuf 序列化，三者收敛在 ~1 GB/s。服务端绑定 UDS 前用 `lstat` 校验 `S_ISSOCK` 才清理陈旧文件，停机时自动 `unlink`；客户端解析 `localhost` 等多结果 DNS 时保存候选列表 `resolved_addrs_`，在同步 `connect` 或异步 `SO_ERROR` 失败时立即顺序尝试下一地址（如 `::1` → `127.0.0.1`），全部失败再退避重连。 |
| **Work-Stealing 线程池一定比全局阻塞队列快吗？** | **不一定，取决于线程扇出与单任务耗时。** 本项目将 `WorkStealingPool` 接入 `RpcServer` 后做了 3 轮交替实测（见 `bench/benchmark_report.md` §7）：在 `thread_pool_bench` 的 ~5ns 极短任务或低竞争（`io=2, w=4`）下，单锁批量弹出的 `ThreadPool` 调度开销更低、方差更小；而在高扇出（`io=4, w=8` 共 12 线程竞争）下，经 `alignas(64)` 防伪共享、`approx_size`+`try_to_lock` 非阻塞窃取、Dekker `seq_cst` 无全局锁唤醒与分块派发优化后，`WorkStealingPool` 3/3 轮稳定胜出（QPS +4.5%，P99 降 16.8%，P99.9 降 12.9%）。因此 `RpcServerOptions::worker_pool_type` 默认保持 `kThreadPool`，按场景 opt-in 切换。 |
| **性能剖析方法论（如何从 612 次 `write` 到 42 次）？** | 流程：① 用 `bench/rpc_bench.cpp` 固定参数（`--pipeline=32 --conns=8 --worker-threads=4 --requests=400000 --crc=1 --log=off`）建立可复现基线；② `/usr/bin/sample` 1ms 采样生成 collapsed 栈，按命中数排序，先打掉系统调用热点（`write` 612、`__sendto` 502）再打锁竞争（`__psynch_mutexwait` 228）；③ 每次只做一项零风险改动（Wakeup Coalescing → 定时器/发送融合 → `try_push_batch`），用同命令回归验证；④ 第二轮继续用采样验证新热点，推进 Deferred Batch Flush、4KB 栈 `Arena`、自适应 `pop_batch`；⑤ 第三轮将 `WorkStealingPool` 接入 `RpcServer`，通过 3 轮交替压测先捕获高扇出退化再针对性打掉空锁扫描与唤醒惊群；每轮都在 Release + ASan/UBSan + TSan 跑全量 `ctest` 防回归。 |

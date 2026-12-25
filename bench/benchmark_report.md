# NanoRPC-Lab 压测数据与 CPU 瓶颈定位调优报告

## 1. 测试环境与基准配置

- **硬件与系统**：Apple Silicon ARM64 (`Darwin arm64`), `AppleClang 21.0.0`, `-O3 -DNDEBUG` (`CMAKE_BUILD_TYPE=Release`)
- **协议栈配置**：24 字节二进制帧头 + IEEE CRC32 校验开启（`--crc=1`）+ Google Protobuf (`libprotoc 37.0`) `KvService::Echo`
- **默认拓扑**：服务端 `1 Main Reactor + 2 Sub-Reactors + 4 Worker Threads`（133 行手写 `ThreadPool`），客户端 `ConnPool(8 长连接, 2 I/O Loops) + 4 压测线程`

---

## 2. 第一轮实测与 `/usr/bin/sample` 瓶颈剖析（优化前）

执行稳态 1ms 间隔调用栈采样：

```bash
./build/rpc_bench --io-threads=2 --worker-threads=4 --client-threads=4 --client-io=2 \
  --conns=8 --pipeline=32 --requests=400000 --payload=64 --crc=1 --log=off \
  --profile-out=/tmp/sample_profile_v1.txt
```

### 采样栈顶热点（Collapsed Top-of-Stack, v1）

| 排名 | 内核 / 函数符号 | 采样命中数 | 根因定位 |
| :--- | :--- | ---: | :--- |
| **1** | `write` (`EventLoop::wakeup`) | **612** | **跨线程唤醒风暴**：每次 `queue_in_loop`（挂载超时定时器、投递 `TcpConnection::send`、取消定时器）无条件向唤醒管道执行 `write()` 系统调用，单次 RPC 产生 3～4 次冗余管道写入 |
| **2** | `__sendto` (`TcpConnection::send_in_loop`) | **502** | 每个响应帧独立执行一次内核 socket 发送系统调用 |
| **3** | `kevent` (`KQueuePoller::poll`) | **335** | I/O 多路复用事件等待与分发 |
| **4** | `__psynch_mutexwait` (`BlockingQueue` / `EventLoop::mtx_`) | **228** | Sub-Reactor 单次 `readv` 解出多个流水线请求帧后，逐帧加锁 `try_push` + `notify_one` 导致线程池队列锁竞争 |
| **5** | `readv` (`Buffer::read_fd`) | **98** | 64KB 栈上 `extrabuf` 聚散读系统调用 |
| **6** | `_xzm_free_tc` / `_xzm_malloc_tc` | **52** | `std::function` 跨线程闭包与 Protobuf 动态消息分配释放 |

---

## 3. 针对性架构优化（3 项零风险改动）

1. **EventLoop 唤醒合并（Wakeup Coalescing）**：在 `EventLoop::mtx_` 保护下引入 `wakeup_pending_` 标志，仅当本轮 `pending_functors_` 首次入队时执行一次 `wakeup()`，并在 `do_pending_functors()` 批量 `swap` 时原子复位，消除高并发流水线下的冗余唤醒系统调用。
2. **连接亲和的「定时器 + 发送」单闭包融合（Loop-Affined Timer & Send Fusion）**：`NanoRpcChannel::dispatch_attempt` 将超时定时器直接绑定至目标 `TcpConnection` 所属的 `EventLoop`，把「注册最小堆超时定时器 + 非阻塞发送请求帧」合并为 **1 次** `run_in_loop`；回包到达同一 I/O 线程时，`cancel_timer` 直接在当前线程 `O(1)` 擦除，实现**零跨线程投递、零锁取消**。
3. **服务端批量入队派发（`BlockingQueue::try_push_batch`）**：`RpcServer::on_message` 在单次 `readv` 循环拆包后，将解出的整批请求一次性加锁推入 `ThreadPool`，降低锁竞争频次。

---

## 4. 优化前后核心指标对比（隔离单进程实测）

| 测试场景 | 优化前 QPS | **优化后 QPS** | QPS 提升 | 优化前 P50 / P99 (µs) | **优化后 P50 / P99 (µs)** |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **异步多路复用 (`pipeline=32, worker=4, 64B`)** | 176,054 | **294,294** | **+67.2%** | 650 / 1,718 | **384 / 1,030** |
| **异步多路复用 (`pipeline=32, IO-inline, 64B`)** | 196,150 | **279,109** | **+42.3%** | 592 / 1,399 | **433 / 952** |
| **同步阻塞调用 (`pipeline=1, worker=4, 64B`)** | 68,440 | **75,438** | **+10.2%** | 56 / 95 | **50 / 87** |

### 优化后采样热点验证（Collapsed Top-of-Stack, v2）

- **`write`（管道唤醒系统调用）**：从 **612** 降至 **42**（**下降 93.1%**），彻底退出头号热点。
- **`read`（管道排空系统调用）**：从 **72** 降至 **33**（**下降 54.2%**）。
- **`__psynch_mutexwait`（互斥锁等待）**：从 **228** 降至 **183**（**下降 19.7%**）。
- **尾延迟（P99.9）**：在 `worker=4, pipeline=32` 场景下从 **4,865 µs** 降至 **1,514 µs**（**下降 68.9%**）。

---

## 5. 多维度场景压测矩阵（优化后 Release 实测）

| 维度 | 具体配置参数 | 实测 QPS (req/s) | 吞吐带宽 (MB/s) | Avg (µs) | P50 (µs) | P99 (µs) | 关键结论 |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| **同步基线** | `conns=4, pipeline=1, 64B, log=off` | **75,437.67** | 14.89 | 51.90 | 50 | 87 | 单次 RTT 仅 50 µs，`TCP_NODELAY` 消除 Nagle 延迟 |
| **标准主从+线程池** | `conns=8, pipeline=32, worker=4, 64B, log=off` | **294,294.43** | 58.10 | 416.43 | 384 | 1,030 | RequestId 单连接多路复用充分吃满多核并发 |
| **双缓冲异步日志开启** | `conns=8, pipeline=32, worker=4, 64B, log=async` | **291,598.51** | 57.56 | 422.24 | 392 | 945 | 每请求落盘 1 条日志（30万条），**性能保留 99.1%（损耗 <1%）** |
| **同步刷盘日志对照** | `conns=8, pipeline=32, worker=4, 64B, log=sync_sim` | **123,024.22** | 24.29 | 1026.72 | 1,030 | 1,310 | 同步锁 + `fflush` 导致 QPS **暴跌 58.2%**，验证双缓冲必要性 |
| **4KB 大包吞吐** | `conns=8, pipeline=32, worker=4, 4096B, log=off` | **103,811.97** | **819.05** | 1210.17 | 1,118 | 3,710 | `Buffer::read_fd` 64KB 栈 `readv` 支撑 **6.55 Gbps** 有效载荷吞吐 |

---

## 6. Round-2 针对性优化（v2 → v3）与 Linux 原生 `epoll` 容器验证

### 6.1 基础设施与缺陷修复

- **容器镜像**：新增 `.dockerignore`（排除 `build`、`build_*`、`.DS_Store`、`*.log`、`.git`），`Dockerfile` 基于 `ubuntu:24.04`、移除 `linux-tools-generic`、以 `cmake -S . -B build -DCMAKE_BUILD_TYPE=Release` 构建，默认 `CMD ["ctest", "--test-dir", "build", "--output-on-failure"]`。
- **`src/net/event_loop.cpp`**：`#if !defined(__linux__)` 保护 `set_nonblock_cloexec`；Linux `handle_wakeup()` 改为单次 8 字节 `eventfd` `read()`；新增 `wakeup_mtx_` 串行化 `~EventLoop()` 的 fd 关闭与跨线程 `quit()` / `wakeup()` 的 `write()`，修复 `test_reactor_net` 上实测的 2 处 Linux TSan 数据竞争。
- **`src/rpc/frame_codec.cpp`**：在 CRC32 校验之前填充 `out->request_id`，使 `kCrcMismatch` 响应携带真实 `request_id`（`tests/test_rpc_framework.cpp` 新增回归断言 `assert(out.request_id == 77)`）。
- **`bench/rpc_bench.cpp:593`**：修复 GCC 13.3.0 对 `std::system()` 返回值的 `-Wunused-result` 告警。
- **`bench/run_bench_matrix.sh`**：新增可复现 5 场景压测矩阵脚本，并附带 `kv_server` / `kv_client` 冒烟测试。
- **`include/nanorpc/concurrent/thread_pool.hpp`**：`140` 行（严格 ≤200 行）。

### 6.2 第二轮架构优化（v2 → v3）

1. **EventLoop 输出聚合延迟批量刷新（Deferred Batch Flush）**：在 `EventLoop` 事件分发、定时器处理与 `do_pending_functors()` 批处理窗口内以 `in_batch_` 聚合连接发送至 `output_buffer_`，批末统一 `flush_pending_conns()`；单连接达到 `64KB` 阈值立即刷盘，`shutdown_in_loop()` 先刷空缓冲再发 `SHUT_WR`。
2. **栈缓冲 `google::protobuf::Arena`**：`RpcServer::execute_rpc_request` 使用 `4KB` 栈上 `initial_block` 的 `Arena` 分配请求/响应 Protobuf 消息，消除每请求堆分配（兼容 Linux Protobuf `3.21.12` 与 macOS Protobuf `37.0`）。
3. **自适应批量弹出（`BlockingQueue::pop_batch`）**：`ThreadPool::worker_loop()` 复用批缓冲区，按 `min(max_batch=8, max(1, avail/2))` 自适应批量弹出并一次原子累计 `completed_`，兼顾突发吞吐与小队列负载均衡。

### 6.3 验证状态矩阵（v3，含 `wakeup_mtx_` 修复）

| 平台 / 工具链 | 构建 | 编译告警 | `ctest` | 测试耗时 |
| :--- | :--- | ---: | ---: | ---: |
| macOS `arm64` (`AppleClang`, `kqueue` + pipe, `libprotoc 37.0`) | `build` (Release) | **0** | **4/4** | 2.83s |
| macOS `arm64` | `build_asan` (ASan+UBSan) | **0** | **4/4** | 2.98s |
| macOS `arm64` | `build_tsan` (TSan) | **0** | **4/4** | 3.71s |
| Linux `aarch64` (Ubuntu 24.04 OrbStack kernel `7.2.12`, `EPollPoller` + `eventfd`, `libprotoc 3.21.12`) | `build` (Release, `GCC 13.3.0`) | **0** | **4/4** | 1.26s |
| Linux `aarch64` | `/tmp/build_asan` (ASan+UBSan, `Clang 18.1.3`) | **0** | **4/4** | 1.46s |
| Linux `aarch64` | `/tmp/build_tsan` (TSan, `Clang 18.1.3`) | **0** | **4/4** | 1.76s |

- 容器内 ASan+UBSan 与 TSan 运行需追加 `--cap-add=SYS_PTRACE --security-opt seccomp=unconfined`。
- 修复前 Linux TSan 在 `test_reactor_net` 捕获 2 处数据竞争（`~EventLoop()` 的 `close()` 与跨线程 `quit()` / `wakeup()` 的 `write()` 竞争同一 `eventfd`）；修复后 Linux TSan `test_reactor_net` **连续 5/5 次**通过且零告警。
- 容器内 4 个 Stage 1 实验（`lab01_vtable`、`lab02_memory`、`lab03_ptr_ref`、`lab04_linking`）全部通过，`labs/inspect_internals.sh` 干净产出 614 行；`kv_server` / `kv_client` 端到端冒烟测试（`PUT` / `GET` / `ECHO` / `ECHO_RETRY`）通过。

### 6.4 macOS `kqueue` v2 → v3 对比（`requests=300000`, `payload=64B`, `crc=1`）

> 说明：下表 macOS v3 数据采于 Round-2 优化刚完成时（尚未合入 `wakeup_mtx_` 关闭-写入串行化修复，批处理逻辑一致）；修复后的 macOS Release / ASan / TSan `ctest` 套件已重新验证通过。

| 场景 | 版本 | QPS | 提升 | 吞吐 (MB/s) | Avg (µs) | P50 (µs) | P99 (µs) | P99.9 (µs) |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `worker=4, io=2, conns=8, pipeline=32, log=off` | v2 | 294,294.43 | — | 58.10 | — | 384 | 1,030 | 1,514 |
| 同上 | v3 | **499,109.09** | **+69.6%** | 98.53 | 236.43 | 208 | 778 | 1,539 |
| `worker=0 (inline), io=4, conns=8, pipeline=32, log=off` | v2 | 279,108.82 | — | 55.10 | — | 433 | 952 | 1,014 |
| 同上 | v3 | **444,967.69** | **+59.4%** | 87.84 | 270.98 | 204 | 708 | 790 |
| `worker=4, io=2, conns=8, pipeline=32, log=async` | v2 | 291,598.51 | — | 57.56 | — | 392 | 945 | 1,190 |
| 同上 | v3 | **485,913.76** | **+66.6%** | 95.92 | 241.07 | 217 | 663 | 944 |

### 6.5 macOS `kqueue` v3 压测矩阵（`bash bench/run_bench_matrix.sh ./build`）

| 场景 | 请求数 | QPS | 吞吐 (MB/s) | Avg (µs) | P50 (µs) | P99 (µs) | P99.9 (µs) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `async worker=4 64B log=off` | 200k | 454,988.29 | 89.82 | 259.29 | 219 | 1,472 | 3,298 |
| `async worker=0 inline 64B log=off` | 200k | 484,845.25 | 95.71 | 245.85 | 196 | 678 | 747 |
| `sync pipeline=1 worker=4 64B log=off` | 50k | 73,177.74 | 14.45 | 53.57 | 52 | 90 | 107 |
| `async worker=4 64B log=async` | 200k | 514,649.00 | 101.60 | 230.41 | 216 | 536 | 758 |
| `async worker=4 4096B log=off` | 100k | 129,079.91 | **1,018.41** | 962.02 | 853 | 2,852 | 3,784 |

4096B 场景有效载荷吞吐约 **8.15 Gbps**。

### 6.6 Linux `epoll` v2 → v3 矩阵（`bash bench/run_bench_matrix.sh ./build`, Ubuntu 24.04 OrbStack `linux/aarch64`）

| 场景 | 版本 | QPS | 提升 | 吞吐 (MB/s) | Avg (µs) | P50 (µs) | P99 (µs) | P99.9 (µs) |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `async worker=4 64B log=off` (`200k`) | v2 | 407,470.63 | — | 80.44 | 297.01 | 281 | 651 | 812 |
| 同上 | v3 (matrix) | **471,681.22** | **+15.8%** | 93.11 | 248.96 | 233 | 571 | 877 |
| 同上 | v3 (`wakeup_mtx_` 修复后 sanity) | **512,943.11** | **+25.9%** | 101.26 | 230.72 | 217 | 510 | 692 |
| `async worker=0 inline 64B log=off` (`200k`) | v2 | 494,892.60 | — | 97.70 | 233.35 | 201 | 734 | 1,071 |
| 同上 | v3 (matrix) | **705,578.05** | **+42.6%** | 139.29 | 163.08 | 152 | 390 | 541 |
| 同上 | v3 (`wakeup_mtx_` 修复后 sanity) | **711,386.98** | **+43.7%** | 140.44 | 158.05 | 146 | 395 | 557 |
| `sync pipeline=1 worker=4 64B log=off` (`50k`) | v2 | 81,270.58 | — | 16.04 | 48.42 | 47 | 85 | 112 |
| 同上 | v3 (matrix) | **81,613.65** | — | 16.11 | 48.22 | 49 | 84 | 104 |
| `async worker=4 64B log=async` (`200k`) | v2 | 413,542.84 | — | 81.64 | 291.25 | 276 | 634 | 789 |
| 同上 | v3 (matrix) | **521,662.07** | **+26.1%** | 102.98 | 224.24 | 211 | 498 | 620 |
| `async worker=4 4096B log=off` (`100k`) | v2 | 89,104.09 | — | 703.01 | 1,372.06 | 1,290 | 3,096 | 4,217 |
| 同上 | v3 (matrix) | **89,382.69** | — | 705.21 | 1,372.51 | 1,291 | 3,038 | 3,926 |

### 6.7 后续演进方向

1. **`perf` 硬件性能剖析**：在 Linux 容器内以 `perf stat` / `perf record` 采集 IPC、cache-miss 与上下文切换指标，量化 Reactor 与线程池的微架构开销。
2. **Per-Worker 分片队列 + Work-Stealing**：~~将 `ThreadPool` 全局队列升级为分片队列与任务窃取，缓解多核扩展时的队列锁竞争。~~（已于 §7 落地接入 `RpcServer` 并完成对照压测）

---

## 7. `WorkStealingPool` 接入 `RpcServer` 与对照剖析（Apple Silicon macOS `kqueue`）

### 7.1 工程升级与迭代调优

为将 `WorkStealingPool`（`include/nanorpc/concurrent/work_stealing_pool.hpp`）以可选执行器（`RpcServerOptions::worker_pool_type`）接入 `RpcServer`，补齐了生产路径必需的 `max_queue_size` 非阻塞背压与 `try_post_batch`，并经历了一轮「先测出退化 → 定位根因 → 定向优化」闭环：

1. **初版接入暴露退化**：在 `io=4, worker=8` 高扇出 RPC 场景下，初版 `WorkStealingPool` 仅 **428,422 QPS**（低于 `ThreadPool` 同轮表现），窃取高达 109k 次。根因有三：① `try_steal_task()` 扫描其余 `N-1` 个空队列时无条件使用阻塞 `lock_guard`；② 小批次过度切分至所有分片锁；③ `notify_all()` 唤醒全部空闲 worker 引发惊群与空扫。
2. **针对性优化**：
   - `alignas(64) WorkerQueue` 消除伪共享，并内置原子 `approx_size`；`try_steal_task()` 先判空再以非阻塞 `std::try_to_lock` 窃取；
   - 无锁生产者门控（`gate_`）+ Dekker `seq_cst`（`available_` / `sleepers_`）唤醒协议，消除繁忙热路径上的全局 `sleep_mtx_` 锁竞争；
   - `try_post_batch()` 按 `kMinBatchChunk = 4` 分块派发并按实际投递分片数定向 `notify_one()`，避免惊群；
   - `worker_loop()` 本地 LIFO 自适应批量弹出（最多一半且上限 `8`），保留较早任务在队头供空闲核 FIFO 窃取。

### 7.2 3 轮交替（`ABABAB`）端到端 RPC 对比实测（Release `-O3 -DNDEBUG`，`crc=1, log=off`）

> 同机 3 轮交替执行取中位数，消除 CPU 睿频与后台调度抖动。

| 场景配置 | 执行器 | 3 轮 QPS 中位数 | 对比 | P50 (µs) | P99 (µs) | P99.9 (µs) | 窃取中位数 |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **高扇出多核**（`io=4, worker=8, conns=8, pipe=32, 200k, 64B`） | `ThreadPool` | 450,698 | 基线 | 211 | 852 | 1,239 | 0 |
| 同上 | **`WorkStealingPool`** | **471,060** | **+4.5%（3/3 轮胜出）** | **221** | **709（-16.8%）** | **1,079（-12.9%）** | 128,720 |
| **标准低竞争**（`io=2, worker=4, conns=8, pipe=32, 200k, 64B`） | `ThreadPool` | 496,094 | 基线 | 207 | 705 | 1,016 | 0 |
| 同上 | `WorkStealingPool` | 504,303 | 持平（±噪声内） | 210 | 647 | 969 | 89,087 |
| **偏斜计算混合**（`io=2, worker=4, 10%×50k hash, 50k req`） | `ThreadPool` | 190,861 | 基线 | 534 | 1,806 | 2,366 | 0 |
| 同上 | `WorkStealingPool` | 181,497 | 吞吐受 4 核 CPU 瓶颈持平 | 523 | 1,742 | 2,242 | 22,322 |

### 7.3 结论与选型边界

- **高扇出（多 Sub-Reactor + 多 Worker，如 `io=4, w=8` 共 12 线程竞争）**：`WorkStealingPool` 缓解了 `BlockingQueue` 单锁争用，3/3 轮稳定领先，**P99 降低 16.8%、P99.9 降低 12.9%**，较未优化初版（428k QPS）提升 **+10.0%**。
- **低线程数 / 超短空任务（如 `thread_pool_bench` 中 ~5ns 原子自增任务）**：默认 `ThreadPool` 的单锁批量弹出（`pop_batch(8)`）控制开销更小、延迟方差更稳，因此 `RpcServerOptions` 保持默认 `WorkerPoolType::kThreadPool`，将 `kWorkStealingPool` 作为高核数/高并发场景的可选执行器。

---

## 8. 传输层扩展（IPv4 vs IPv6 vs Unix Domain Socket）对照实测

### 8.1 传输层能力补齐

新增统一地址抽象 `SocketAddress`（`include/nanorpc/net/socket_address.hpp`、`src/net/socket_address.cpp`），在不破坏既有 API 的前提下为 `TcpServer` / `TcpClient` / `ConnPool` / `RpcServer` / `NanoRpcChannel` / `BalancedRpcChannel` 全链路补齐：

1. **Unix Domain Socket (`AF_UNIX`)**：识别 `unix:///path/to.sock` 端点，校验 `sun_path` 长度上限，服务端 `bind` 前仅在 `lstat` 确认 `S_ISSOCK` 时安全清理陈旧 socket 文件（绝不误删普通文件），`stop()` 时自动 `unlink`；`TcpConnection` 仅对 IPv4/IPv6 设置 `TCP_NODELAY`/`SO_KEEPALIVE`。
2. **IPv6 (`AF_INET6`)**：支持 `::1`、`[::1]` 与通配 `::`（设置 `IPV6_V6ONLY = 0` 双栈兼容），服务端 `getsockname`/`accept` 统一改用 `sockaddr_storage`。
3. **DNS (`getaddrinfo`) 与多地址回退**：客户端解析主机名（如 `localhost`）返回多个候选地址（如 `[::1, 127.0.0.1]`）时，某地址建连失败后立即按序回退至下一候选地址，全部失败才进入指数退避重连。

### 8.2 3 轮交替（`ABCABCABC`）实测对比（macOS `kqueue`, Release `-O3 -DNDEBUG`, `crc=1, log=off`）

| 场景配置 | 传输层 | 3 轮 QPS 中位数 | 相对 IPv4 | 吞吐 (MB/s) | P50 (µs) | P99 (µs) | P99.9 (µs) |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **同步低延迟**（`pipeline=1, conns=4, io=2, w=4, 50k, 64B`） | IPv4 TCP (`127.0.0.1`) | 74,161 | 基线 | 14.64 | 51 | 98 | 120 |
| 同上 | IPv6 TCP (`::1`) | 71,456 | -3.6% | 14.11 | 52 | 96 | 118 |
| 同上 | **Unix Socket (`unix://`)** | **102,936** | **+38.8%** | **20.32** | **35（-31.4%）** | **73（-25.5%）** | **96（-20.0%）** |
| **异步小包流水线**（`pipeline=32, conns=8, io=2, w=4, 200k, 64B`） | IPv4 TCP (`127.0.0.1`) | 558,282 | 基线 | 110.21 | 185 | 667 | 900 |
| 同上 | IPv6 TCP (`::1`) | 501,514 | -10.2% | 99.00 | 215 | 553 | 766 |
| 同上 | **Unix Socket (`unix://`)** | **780,491** | **+39.8%** | **154.08** | **136（-26.5%）** | **353（-47.1%）** | **471（-47.7%）** |
| **4KB 大包吞吐**（`pipeline=32, conns=8, io=2, w=4, 100k, 4096B`） | IPv4 TCP (`127.0.0.1`) | 122,001 | 基线 | 962.56 | 892 | 2,682 | 3,367 |
| 同上 | IPv6 TCP (`::1`) | 128,318 | +5.2% | 1,012.40 | 878 | 2,617 | 3,354 |
| 同上 | Unix Socket (`unix://`) | 126,448 | +3.6% | 997.64 | 827 | 2,854 | 3,938 |

### 8.3 根因剖析

- **64B 小包 UDS 全面大胜（吞吐 +39.8%、同步 RTT -31.4%、流水线 P99 -47.1%）**：小包场景的每请求开销集中在内核 TCP/IP 协议栈（TCP 状态机、IP 头封装、环回路由与软中断）；`AF_UNIX` 绕开整个网络协议栈，直接在内核 socket 缓冲区之间拷贝字节流，显著缩短单次 RTT 并释放 CPU。
- **4KB 大包三者收敛在 ~1 GB/s（~8 Gbps）**：单帧体积扩大 64 倍后，瓶颈从“每包协议头固定开销”转移到**用户态/内核态数据拷贝带宽、IEEE CRC32 计算与 Protobuf 序列化/反序列化**，因此 TCP / IPv6 / UDS 的吞吐差距收敛至测量波动区间内。

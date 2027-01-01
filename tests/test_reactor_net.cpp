#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <future>
#include <iostream>
#include <limits>
#include <memory>
#include <netinet/in.h>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include "nanorpc/net/buffer.hpp"
#include "nanorpc/net/event_loop.hpp"
#include "nanorpc/net/socket_address.hpp"
#include "nanorpc/net/tcp_client.hpp"
#include "nanorpc/net/tcp_server.hpp"
#include "nanorpc/net/timer_queue.hpp"

using namespace std::chrono_literals;
using nanorpc::net::Buffer;
using nanorpc::net::EventLoop;
using nanorpc::net::SocketAddress;
using nanorpc::net::TcpClient;
using nanorpc::net::TcpConnectionPtr;
using nanorpc::net::TcpServer;
using nanorpc::net::TimerId;

namespace {

void write_all(int fd, const char* data, std::size_t len) {
    std::size_t offset = 0;
    while (offset < len) {
        const ssize_t n = ::write(fd, data + offset, len - offset);
        assert(n > 0);
        offset += static_cast<std::size_t>(n);
    }
}

void test_buffer() {
    // Basic append/retrieve and view access.
    {
        Buffer buf;
        assert(buf.readable_bytes() == 0);
        assert(buf.prependable_bytes() == Buffer::kCheapPrepend);

        const std::string hello = "hello nanorpc";
        buf.append(hello.data(), hello.size());
        buf.append(std::string_view("!"));

        assert(buf.readable_bytes() == hello.size() + 1);
        assert(buf.readable_view() == "hello nanorpc!");
        assert(std::memcmp(buf.peek(), "hello nanorpc!", hello.size() + 1) == 0);

        buf.retrieve(5);
        assert(buf.readable_bytes() == std::string(" nanorpc!").size());
        assert(buf.readable_view() == " nanorpc!");

        std::string rest = buf.retrieve_all_as_string();
        assert(rest == " nanorpc!");
        assert(buf.readable_bytes() == 0);
        assert(buf.prependable_bytes() == Buffer::kCheapPrepend);
    }

    // Integer encoding/decoding uses big-endian on the wire.
    {
        Buffer ints;
        ints.append_uint16(0x1234);
        ints.append_uint32(0x89ABCDEFu);
        ints.append_uint64(0x0123456789ABCDEFULL);
        assert(ints.readable_bytes() == 2 + 4 + 8);

        const auto* raw = reinterpret_cast<const unsigned char*>(ints.peek());
        assert(raw[0] == 0x12 && raw[1] == 0x34);
        assert(raw[2] == 0x89 && raw[3] == 0xAB && raw[4] == 0xCD && raw[5] == 0xEF);
        assert(raw[6] == 0x01 && raw[7] == 0x23 && raw[8] == 0x45 && raw[9] == 0x67 &&
               raw[10] == 0x89 && raw[11] == 0xAB && raw[12] == 0xCD && raw[13] == 0xEF);

        assert(ints.peek_uint16() == 0x1234);
        assert(ints.read_uint16() == 0x1234);
        assert(ints.readable_bytes() == 12);

        assert(ints.peek_uint32() == 0x89ABCDEFu);
        assert(ints.read_uint32() == 0x89ABCDEFu);
        assert(ints.readable_bytes() == 8);

        assert(ints.peek_uint64() == 0x0123456789ABCDEFULL);
        assert(ints.read_uint64() == 0x0123456789ABCDEFULL);
        assert(ints.readable_bytes() == 0);
    }

    // make_space compaction must move readable bytes to kCheapPrepend without resizing.
    {
        Buffer buf;  // vector size = kCheapPrepend + 4096 = 4104
        const std::string first(1000, 'A');
        buf.append(first);
        buf.retrieve(500);
        assert(buf.readable_bytes() == 500);
        assert(buf.prependable_bytes() == 508);  // 8 + 500

        // writable = 4104 - 1008 = 3096 < 3500, but
        // writable + prependable = 3096 + 508 = 3604 >= 3500 + 8.
        const std::string second(3500, 'B');
        buf.append(second);

        // Compaction resets reader_idx_ to kCheapPrepend (no resize path keeps 508).
        assert(buf.prependable_bytes() == Buffer::kCheapPrepend);
        assert(buf.readable_bytes() == 500 + 3500);
        assert(buf.readable_view() == std::string(500, 'A') + second);

        const std::string remaining = buf.retrieve_all_as_string();
        assert(remaining == std::string(500, 'A') + second);
        assert(buf.readable_bytes() == 0);
        assert(buf.prependable_bytes() == Buffer::kCheapPrepend);
    }

    // read_fd() scatter-gather via readv() with extrabuf for >16KB bursts.
    {
        int pipe_fds[2] = {-1, -1};
        assert(::pipe(pipe_fds) == 0);

        constexpr std::size_t kTotal = 20000;
        std::string expected;
        expected.reserve(kTotal);
        for (std::size_t i = 0; i < kTotal; ++i) {
            expected.push_back(static_cast<char>('!' + (i % 90)));
        }

        // Put 8192 bytes (> initial 4096 writable) in the pipe first so the first
        // read_fd() call must use the stack extrabuf through readv().
        constexpr std::size_t kPreloaded = 8192;
        constexpr std::size_t kChunk = 2048;
        for (std::size_t off = 0; off < kPreloaded; off += kChunk) {
            write_all(pipe_fds[1], expected.data() + off, kChunk);
        }

        Buffer net_buf;
        std::string received;
        received.reserve(kTotal);
        std::size_t max_single_read = 0;
        int saved_errno = 0;

        const ssize_t first_n = net_buf.read_fd(pipe_fds[0], &saved_errno);
        assert(first_n > static_cast<ssize_t>(Buffer::kInitialSize - Buffer::kCheapPrepend));
        max_single_read = std::max(max_single_read, static_cast<std::size_t>(first_n));
        assert(net_buf.readable_bytes() == static_cast<std::size_t>(first_n));
        received.append(net_buf.peek(), net_buf.readable_bytes());
        net_buf.retrieve_all();
        assert(net_buf.readable_bytes() == 0);

        std::thread writer([&] {
            std::size_t offset = kPreloaded;
            while (offset < expected.size()) {
                const std::size_t len = std::min<std::size_t>(1000, expected.size() - offset);
                write_all(pipe_fds[1], expected.data() + offset, len);
                offset += len;
            }
        });

        while (received.size() < expected.size()) {
            const ssize_t n = net_buf.read_fd(pipe_fds[0], &saved_errno);
            assert(n > 0);
            max_single_read = std::max(max_single_read, static_cast<std::size_t>(n));

            const std::size_t before = received.size();
            received.append(net_buf.peek(), net_buf.readable_bytes());
            net_buf.retrieve_all();
            assert(received.size() == before + static_cast<std::size_t>(n));
        }

        writer.join();
        ::close(pipe_fds[0]);
        ::close(pipe_fds[1]);

        assert(received == expected);
        assert(received.size() > 16384);
        assert(max_single_read > static_cast<std::size_t>(Buffer::kInitialSize - Buffer::kCheapPrepend));
    }

    std::cout << "[PASS] Buffer append/int codecs/compaction/read_fd scatter-gather\n";
}

void test_event_loop_and_timers() {
    std::promise<EventLoop*> loop_ready;
    auto loop_ready_fut = loop_ready.get_future();
    std::thread loop_thread([&loop_ready] {
        EventLoop loop;
        loop_ready.set_value(&loop);
        loop.loop();
    });
    EventLoop* loop = loop_ready_fut.get();

    // 1) Cross-thread run_in_loop / queue_in_loop preserve FIFO ordering (100 functors).
    {
        std::vector<int> order;
        order.reserve(100);
        std::promise<void> done;
        auto done_fut = done.get_future();

        for (int i = 0; i < 100; ++i) {
            auto fn = [&order, i] { order.push_back(i); };
            if ((i % 2) == 0) {
                loop->run_in_loop(std::move(fn));
            } else {
                loop->queue_in_loop(std::move(fn));
            }
        }
        loop->queue_in_loop([&done] { done.set_value(); });

        assert(done_fut.wait_for(2s) == std::future_status::ready);
        done_fut.get();
        assert(order.size() == 100);
        for (int i = 0; i < 100; ++i) {
            assert(order[static_cast<std::size_t>(i)] == i);
        }
    }

    // 2) run_after(30ms, ...) fires once after ~30ms.
    {
        std::atomic<int> count{0};
        std::promise<std::chrono::steady_clock::time_point> fired;
        auto fired_fut = fired.get_future();
        const auto start = std::chrono::steady_clock::now();

        loop->run_after(30ms, [&count, &fired] {
            count.fetch_add(1, std::memory_order_relaxed);
            fired.set_value(std::chrono::steady_clock::now());
        });

        assert(fired_fut.wait_for(2s) == std::future_status::ready);
        const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            fired_fut.get() - start);
        assert(elapsed.count() >= 25);
        assert(count.load(std::memory_order_relaxed) == 1);
    }

    // 3) run_every(20ms, ...) fires 3 times, then cancel_timer(id) stops it.
    {
        std::atomic<int> every_count{0};
        std::promise<void> every_done;
        auto every_done_fut = every_done.get_future();

        loop->run_in_loop([loop, &every_count, &every_done] {
            auto every_id = std::make_shared<TimerId>(0);
            *every_id = loop->run_every(20ms, [loop, every_id, &every_count, &every_done] {
                const int c = every_count.fetch_add(1, std::memory_order_relaxed) + 1;
                if (c == 3) {
                    loop->cancel_timer(*every_id);
                    every_done.set_value();
                }
            });
        });

        assert(every_done_fut.wait_for(2s) == std::future_status::ready);
        every_done_fut.get();
        assert(every_count.load(std::memory_order_relaxed) == 3);

        std::this_thread::sleep_for(100ms);
        assert(every_count.load(std::memory_order_relaxed) == 3);
    }

    // 4) Immediate cross-thread cancel_timer right after run_after(50ms, ...):
    //    the cancelled callback must never fire.
    {
        std::atomic<bool> fired{false};
        const TimerId id = loop->run_after(50ms, [&fired] {
            fired.store(true, std::memory_order_relaxed);
        });
        loop->cancel_timer(id);
        std::this_thread::sleep_for(120ms);
        assert(!fired.load(std::memory_order_relaxed));
    }

    // 5) Deterministic pre-add cancellation: cancel arrives on the loop thread before the
    //    queued add_timer_in_loop functor drains. TimerQueue must remember the id in
    //    pre_cancelled_ so the callback is never installed.
    {
        std::atomic<TimerId> victim_id{0};
        std::atomic<bool> victim_fired{false};
        std::promise<void> blocker_entered;
        auto blocker_fut = blocker_entered.get_future();

        loop->run_in_loop([loop, &blocker_entered, &victim_id] {
            blocker_entered.set_value();
            TimerId id = 0;
            while ((id = victim_id.load(std::memory_order_acquire)) == 0) {
                std::this_thread::yield();
            }
            loop->cancel_timer(id);  // Executes on loop thread while add is still queued.
        });

        assert(blocker_fut.wait_for(2s) == std::future_status::ready);
        blocker_fut.get();

        const TimerId id = loop->run_after(50ms, [&victim_fired] {
            victim_fired.store(true, std::memory_order_relaxed);
        });
        victim_id.store(id, std::memory_order_release);

        std::this_thread::sleep_for(150ms);
        assert(!victim_fired.load(std::memory_order_relaxed));
    }

    loop->quit();
    loop_thread.join();

    std::cout << "[PASS] EventLoop cross-thread functors, run_after/run_every/cancel_timer\n";
}

struct ClientContext {
    int idx{0};
    EventLoop* loop{nullptr};
    std::unique_ptr<TcpClient> client;
    std::promise<EventLoop*> loop_ready;
    std::promise<void> connected;
    std::atomic<bool> connected_flag{false};
    std::atomic<int> received{0};
    std::atomic<bool> error{false};
    std::thread thread;
};

constexpr int kNumClients = 4;
constexpr int kMessagesPerClient = 200;
constexpr int kTotalMessages = kNumClients * kMessagesPerClient;

std::string make_payload(int client_idx, int msg_idx) {
    const std::size_t len = (msg_idx == 0)
                                ? 32768
                                : static_cast<std::size_t>(
                                      32 + ((msg_idx * 37 + client_idx * 11) % 200));
    std::string payload;
    payload.reserve(len);
    payload += 'C';
    payload += std::to_string(client_idx);
    payload += ":M";
    payload += std::to_string(msg_idx);
    payload += ':';

    const char fill = static_cast<char>('a' + ((client_idx + msg_idx) % 26));
    while (payload.size() < len) {
        payload.push_back(fill);
    }
    if (payload.size() > len) {
        payload.resize(len);
    }
    return payload;
}

std::string make_frame(int client_idx, int msg_idx) {
    const std::string payload = make_payload(client_idx, msg_idx);
    std::string frame;
    frame.resize(4 + payload.size());
    const uint32_t be_len = Buffer::host_to_be32(static_cast<uint32_t>(payload.size()));
    std::memcpy(frame.data(), &be_len, 4);
    std::memcpy(frame.data() + 4, payload.data(), payload.size());
    return frame;
}

void send_client_messages(const TcpConnectionPtr& conn, int client_idx) {
    int m = 0;
    while (m < kMessagesPerClient) {
        if (m == 0) {
            // 32KB payload forces partial writes/reads and multi-read buffering.
            std::string frame = make_frame(client_idx, m);
            conn->send(std::move(frame));
            ++m;
        } else if ((m % 21) == 0 && m + 4 < kMessagesPerClient) {
            // Concatenate 5 frames into a single send() to force TCP sticky packets.
            std::string batch;
            for (int k = 0; k < 5; ++k) {
                batch += make_frame(client_idx, m + k);
            }
            conn->send(std::move(batch));
            m += 5;
        } else {
            std::string frame = make_frame(client_idx, m);
            conn->send(std::move(frame));
            ++m;
        }
    }
}

void test_tcp_server_client_sticky_packets() {
    std::promise<EventLoop*> base_ready;
    auto base_ready_fut = base_ready.get_future();
    std::thread base_thread([&base_ready] {
        EventLoop loop;
        base_ready.set_value(&loop);
        loop.loop();
    });
    EventLoop* base_loop = base_ready_fut.get();

    {
        std::atomic<int> server_frames{0};

        TcpServer server(base_loop, "127.0.0.1", 0, "TestReactorServer");
        server.set_thread_num(2);  // Main-Sub Reactor with 2 I/O sub-loops.

        server.set_message_callback([&server_frames](const TcpConnectionPtr& conn, Buffer* buf) {
            while (buf->readable_bytes() >= 4) {
                const uint32_t len = buf->peek_uint32();
                if (static_cast<std::size_t>(len) > buf->readable_bytes() - 4) {
                    break;
                }
                const std::size_t frame_len = 4 + static_cast<std::size_t>(len);
                std::string frame(buf->peek(), frame_len);
                buf->retrieve(frame_len);
                server_frames.fetch_add(1, std::memory_order_relaxed);
                conn->send(std::move(frame));
            }
        });

        server.start();
        const uint16_t port = server.port();
        assert(port != 0);

        std::atomic<int> total_received{0};
        std::atomic<bool> done_set{false};
        std::promise<void> all_done;
        auto all_done_fut = all_done.get_future();

        std::vector<std::unique_ptr<ClientContext>> clients;
        std::vector<std::future<void>> connected_futs;
        clients.reserve(kNumClients);
        connected_futs.reserve(kNumClients);

        for (int i = 0; i < kNumClients; ++i) {
            auto ctx = std::make_unique<ClientContext>();
            ctx->idx = i;
            auto loop_fut = ctx->loop_ready.get_future();
            ctx->thread = std::thread([raw = ctx.get()] {
                EventLoop loop;
                raw->loop_ready.set_value(&loop);
                loop.loop();
            });
            ctx->loop = loop_fut.get();

            ctx->client = std::make_unique<TcpClient>(
                ctx->loop, "127.0.0.1", port, "TestClient" + std::to_string(i));
            ctx->client->enable_retry(false);

            ClientContext* raw = ctx.get();
            ctx->client->set_connection_callback([raw](const TcpConnectionPtr& conn) {
                if (!conn->connected()) {
                    return;
                }
                bool expected = false;
                if (raw->connected_flag.compare_exchange_strong(
                        expected, true, std::memory_order_acq_rel)) {
                    send_client_messages(conn, raw->idx);
                    raw->connected.set_value();
                }
            });
            ctx->client->set_message_callback(
                [raw, &all_done, &done_set, &total_received](const TcpConnectionPtr&, Buffer* buf) {
                    while (buf->readable_bytes() >= 4) {
                        const uint32_t len = buf->peek_uint32();
                        if (static_cast<std::size_t>(len) > buf->readable_bytes() - 4) {
                            break;
                        }
                        buf->retrieve(4);
                        std::string payload = buf->retrieve_as_string(static_cast<std::size_t>(len));

                        const int recv_idx =
                            raw->received.fetch_add(1, std::memory_order_relaxed);
                        if (recv_idx >= kMessagesPerClient ||
                            payload != make_payload(raw->idx, recv_idx)) {
                            raw->error.store(true, std::memory_order_relaxed);
                        }

                        const int prev =
                            total_received.fetch_add(1, std::memory_order_relaxed);
                        if (prev + 1 == kTotalMessages) {
                            bool expected = false;
                            if (done_set.compare_exchange_strong(
                                    expected, true, std::memory_order_acq_rel)) {
                                all_done.set_value();
                            }
                        }
                    }
                });

            connected_futs.push_back(ctx->connected.get_future());
            ctx->client->connect();
            clients.push_back(std::move(ctx));
        }

        bool connected_ok = true;
        for (auto& fut : connected_futs) {
            if (fut.wait_for(5s) != std::future_status::ready) {
                connected_ok = false;
                continue;
            }
            fut.get();
        }

        bool completed = false;
        if (connected_ok) {
            completed = (all_done_fut.wait_for(15s) == std::future_status::ready);
            if (completed) {
                all_done_fut.get();
            }
        }

        // Cleanly disconnect clients: SHUT_WR queued on each client loop, barrier flushes it.
        for (auto& ctx : clients) {
            ctx->client->disconnect();
        }
        for (auto& ctx : clients) {
            std::promise<void> barrier;
            auto barrier_fut = barrier.get_future();
            ctx->loop->run_in_loop([&barrier] { barrier.set_value(); });
            assert(barrier_fut.wait_for(2s) == std::future_status::ready);
            barrier_fut.get();
        }

        server.stop();

        bool any_error = false;
        for (auto& ctx : clients) {
            if (ctx->error.load(std::memory_order_relaxed) ||
                ctx->received.load(std::memory_order_relaxed) != kMessagesPerClient) {
                any_error = true;
            }
        }

        // Destroy each client on its own loop thread, then quit that loop and join.
        for (auto& ctx : clients) {
            ClientContext* raw = ctx.get();
            std::promise<void> destroyed;
            auto destroyed_fut = destroyed.get_future();
            raw->loop->run_in_loop([raw, &destroyed] {
                raw->client.reset();
                destroyed.set_value();
            });
            assert(destroyed_fut.wait_for(2s) == std::future_status::ready);
            destroyed_fut.get();
            raw->loop->quit();
        }
        for (auto& ctx : clients) {
            if (ctx->thread.joinable()) {
                ctx->thread.join();
            }
        }

        assert(connected_ok);
        assert(completed);
        assert(!any_error);
        assert(total_received.load(std::memory_order_relaxed) == kTotalMessages);
        assert(server_frames.load(std::memory_order_relaxed) == kTotalMessages);
    }

    base_loop->quit();
    base_thread.join();

    std::cout << "[PASS] TcpServer(2 sub-reactors)+4 TcpClients framed echo (sticky/32KB, 800 msgs)\n";
}

void test_coalesced_send_and_graceful_shutdown() {
    std::promise<EventLoop*> base_ready;
    auto base_ready_fut = base_ready.get_future();
    std::thread base_thread([&base_ready] {
        EventLoop loop;
        base_ready.set_value(&loop);
        loop.loop();
    });
    EventLoop* base_loop = base_ready_fut.get();

    {
        constexpr int kFrames = 10;
        std::atomic<int> server_frames_sent{0};

        TcpServer server(base_loop, "127.0.0.1", 0, "CoalesceShutdownServer");
        server.set_thread_num(2);
        server.set_message_callback([&](const TcpConnectionPtr& conn, Buffer* buf) {
            if (buf->readable_bytes() < 4) {
                return;
            }
            const uint32_t len = buf->peek_uint32();
            if (static_cast<std::size_t>(len) > buf->readable_bytes() - 4) {
                return;
            }
            buf->retrieve(4 + static_cast<std::size_t>(len));

            // Send 10 small framed messages inside one callback to trigger coalescing.
            for (int i = 0; i < kFrames; ++i) {
                const std::string payload = "resp-" + std::to_string(i);
                std::string frame(4 + payload.size(), '\0');
                const uint32_t be_len = Buffer::host_to_be32(static_cast<uint32_t>(payload.size()));
                std::memcpy(frame.data(), &be_len, 4);
                std::memcpy(frame.data() + 4, payload.data(), payload.size());
                conn->send(std::move(frame));
                server_frames_sent.fetch_add(1, std::memory_order_relaxed);
            }
            conn->shutdown();
        });
        server.start();
        const uint16_t port = server.port();
        assert(port != 0);

        std::promise<EventLoop*> client_loop_ready;
        auto client_loop_fut = client_loop_ready.get_future();
        std::thread client_thread([&client_loop_ready] {
            EventLoop loop;
            client_loop_ready.set_value(&loop);
            loop.loop();
        });
        EventLoop* client_loop = client_loop_fut.get();

        std::promise<void> connected;
        auto connected_fut = connected.get_future();
        std::promise<void> closed;
        auto closed_fut = closed.get_future();
        std::atomic<int> client_received{0};
        std::atomic<bool> client_error{false};
        std::atomic<bool> saw_eof{false};

        auto client =
            std::make_unique<TcpClient>(client_loop, "127.0.0.1", port, "CoalesceClient");
        client->enable_retry(false);

        client->set_connection_callback([&](const TcpConnectionPtr& conn) {
            if (conn->connected()) {
                // One length-prefixed request frame triggers the server response burst.
                std::string req(4, '\0');
                const uint32_t be_len = Buffer::host_to_be32(4);
                std::memcpy(req.data(), &be_len, 4);
                req.append("ping");
                conn->send(std::move(req));
                connected.set_value();
                return;
            }
            // EOF/disconnect must only arrive after all 10 response frames were delivered.
            saw_eof.store(true, std::memory_order_relaxed);
            if (client_received.load(std::memory_order_relaxed) != kFrames) {
                client_error.store(true, std::memory_order_relaxed);
            }
            closed.set_value();
        });

        client->set_message_callback([&](const TcpConnectionPtr&, Buffer* buf) {
            while (buf->readable_bytes() >= 4) {
                const uint32_t len = buf->peek_uint32();
                if (static_cast<std::size_t>(len) > buf->readable_bytes() - 4) {
                    break;
                }
                buf->retrieve(4);
                std::string payload = buf->retrieve_as_string(static_cast<std::size_t>(len));
                const int idx = client_received.fetch_add(1, std::memory_order_relaxed);
                if (idx >= kFrames || payload != "resp-" + std::to_string(idx)) {
                    client_error.store(true, std::memory_order_relaxed);
                }
            }
        });

        client->connect();
        assert(connected_fut.wait_for(5s) == std::future_status::ready);
        connected_fut.get();
        assert(closed_fut.wait_for(5s) == std::future_status::ready);
        closed_fut.get();

        assert(client_received.load(std::memory_order_relaxed) == kFrames);
        assert(!client_error.load(std::memory_order_relaxed));
        assert(saw_eof.load(std::memory_order_relaxed));
        assert(server_frames_sent.load(std::memory_order_relaxed) == kFrames);

        // Destroy client on its own loop thread, then quit that loop and join.
        std::promise<void> destroyed;
        auto destroyed_fut = destroyed.get_future();
        client_loop->run_in_loop([&client, &destroyed] {
            client.reset();
            destroyed.set_value();
        });
        assert(destroyed_fut.wait_for(2s) == std::future_status::ready);
        destroyed_fut.get();
        client_loop->quit();
        client_thread.join();

        server.stop();
    }

    base_loop->quit();
    base_thread.join();

    std::cout << "[PASS] Coalesced batch send + graceful shutdown delivers all frames before EOF\n";
}

void test_socket_address_parsing() {
    std::string err;

    auto v4 = SocketAddress::resolve("127.0.0.1", 8080, false, &err);
    assert(v4.size() == 1);
    assert(v4[0].is_ipv4());
    assert(v4[0].port() == 8080);
    assert(v4[0].to_string() == "127.0.0.1:8080");

    auto v6 = SocketAddress::resolve("[::1]", 9090, false, &err);
    assert(v6.size() == 1);
    assert(v6[0].is_ipv6());
    assert(v6[0].port() == 9090);
    assert(v6[0].to_string() == "[::1]:9090");

    auto v6_wild = SocketAddress::resolve("::", 0, true, &err);
    assert(v6_wild.size() == 1);
    assert(v6_wild[0].is_ipv6());

    auto dns = SocketAddress::resolve("localhost", 1234, false, &err);
    assert(!dns.empty());
    for (const auto& a : dns) {
        assert(a.port() == 1234);
    }

    auto uds = SocketAddress::resolve("unix:///tmp/nanorpc_addr_parse.sock", 0, false, &err);
    assert(uds.size() == 1);
    assert(uds[0].is_unix());
    assert(uds[0].unix_path() == "/tmp/nanorpc_addr_parse.sock");
    assert(uds[0].to_string() == "unix:///tmp/nanorpc_addr_parse.sock");

    auto empty_uds = SocketAddress::resolve("unix://", 0, false, &err);
    assert(empty_uds.empty());
    assert(!err.empty());

    const std::string overlong = "unix:///tmp/" + std::string(200, 'a') + ".sock";
    auto bad_uds = SocketAddress::resolve(overlong, 0, false, &err);
    assert(bad_uds.empty());
    assert(!err.empty());

    std::cout << "[PASS] SocketAddress parsing (IPv4, IPv6, DNS, UDS, bounds validation)\n";
}

void run_single_echo_roundtrip(const std::string& listen_host,
                               const std::string& connect_host,
                               const std::string& payload,
                               std::string* out_listen_endpoint = nullptr,
                               std::string* out_client_peer = nullptr) {
    std::promise<EventLoop*> base_ready;
    auto base_fut = base_ready.get_future();
    std::thread base_thread([&base_ready] {
        EventLoop loop;
        base_ready.set_value(&loop);
        loop.loop();
    });
    EventLoop* base_loop = base_fut.get();

    {
        TcpServer server(base_loop, listen_host, 0, "TransportEchoServer");
        server.set_thread_num(1);
        server.set_message_callback([](const TcpConnectionPtr& conn, Buffer* buf) {
            conn->send(buf->retrieve_all_as_string());
        });
        server.start();

        const uint16_t port = server.port();
        if (out_listen_endpoint) {
            *out_listen_endpoint = server.listen_endpoint();
        }

        std::promise<EventLoop*> client_ready;
        auto client_fut = client_ready.get_future();
        std::thread client_thread([&client_ready] {
            EventLoop loop;
            client_ready.set_value(&loop);
            loop.loop();
        });
        EventLoop* client_loop = client_fut.get();

        std::promise<std::string> echoed;
        auto echoed_fut = echoed.get_future();
        std::atomic<bool> promised{false};
        std::string rx_buf;

        auto client = std::make_unique<TcpClient>(client_loop, connect_host, port, "TransportClient");
        client->enable_retry(true);
        client->set_connection_callback([&](const TcpConnectionPtr& conn) {
            if (conn->connected()) {
                if (out_client_peer) {
                    *out_client_peer = conn->peer_addr();
                }
                conn->send(payload);
            }
        });
        client->set_message_callback([&](const TcpConnectionPtr&, Buffer* buf) {
            rx_buf.append(buf->retrieve_all_as_string());
            if (rx_buf.size() >= payload.size() && !promised.exchange(true)) {
                echoed.set_value(rx_buf);
            }
        });

        client->connect();
        assert(echoed_fut.wait_for(5s) == std::future_status::ready);
        assert(echoed_fut.get() == payload);

        std::promise<void> destroyed;
        auto destroyed_fut = destroyed.get_future();
        client_loop->run_in_loop([&client, &destroyed] {
            client.reset();
            destroyed.set_value();
        });
        assert(destroyed_fut.wait_for(2s) == std::future_status::ready);
        destroyed_fut.get();
        client_loop->quit();
        client_thread.join();

        server.stop();
    }

    base_loop->quit();
    base_thread.join();
}

void test_uds_ipv6_and_dns_transports() {
    // 1. Unix Domain Socket echo + automatic socket file cleanup on stop().
    const std::string uds_path =
        "/tmp/nanorpc_net_test_" + std::to_string(::getpid()) + ".sock";
    const std::string uds_ep = "unix://" + uds_path;
    std::string listen_ep;
    std::string client_peer;
    run_single_echo_roundtrip(uds_ep, uds_ep, "hello-over-unix-domain-socket",
                              &listen_ep, &client_peer);
    assert(listen_ep == uds_ep);
    assert(client_peer == uds_ep);

    struct stat st{};
    assert(::lstat(uds_path.c_str(), &st) != 0);

    // 2. Safety: TcpServer must refuse to unlink an existing regular file at UDS path.
    const std::string reg_path =
        "/tmp/nanorpc_not_a_socket_" + std::to_string(::getpid()) + ".tmp";
    {
        std::FILE* fp = std::fopen(reg_path.c_str(), "wb");
        assert(fp != nullptr);
        std::fwrite("keep", 1, 4, fp);
        std::fclose(fp);
    }
    {
        EventLoop loop;
        bool threw = false;
        try {
            TcpServer bad(&loop, "unix://" + reg_path, 0, "BadUdsServer");
        } catch (const std::runtime_error&) {
            threw = true;
        }
        assert(threw);
        assert(::lstat(reg_path.c_str(), &st) == 0);
        assert(S_ISREG(st.st_mode));
    }
    std::remove(reg_path.c_str());

    // 3. IPv6 loopback echo (listen "::1", connect "[::1]").
    listen_ep.clear();
    client_peer.clear();
    run_single_echo_roundtrip("::1", "[::1]", "hello-over-ipv6", &listen_ep, &client_peer);
    assert(listen_ep.rfind("[::1]:", 0) == 0);
    assert(client_peer.rfind("[::1]:", 0) == 0);

    // 4. DNS hostname "localhost" connecting to IPv4-only 127.0.0.1 server
    //    (verifies multi-address fallback when ::1 precedes 127.0.0.1).
    listen_ep.clear();
    client_peer.clear();
    run_single_echo_roundtrip("127.0.0.1", "localhost", "hello-via-dns-localhost",
                              &listen_ep, &client_peer);
    assert(listen_ep.rfind("127.0.0.1:", 0) == 0);
    assert(client_peer.rfind("127.0.0.1:", 0) == 0);

    std::cout << "[PASS] UDS (AF_UNIX + unlink safety), IPv6 ([::1]), and DNS (localhost fallback)\n";
}

void test_hardening_regressions() {
    // 1. Pre-loop quit() must not be overwritten by EventLoop::loop().
    {
        EventLoop loop;
        loop.quit();
        loop.loop();
    }

    // 2. TimerQueue: cancelling a sibling timer due in the same batch suppresses it,
    //    default_ms < 0 returns the timer delay, and huge durations saturate safely.
    {
        nanorpc::net::TimerQueue tq;
        const auto now = std::chrono::steady_clock::now();
        const auto id_a = nanorpc::net::TimerQueue::allocate_id();
        const auto id_b = nanorpc::net::TimerQueue::allocate_id();
        bool b_ran = false;
        tq.add_timer_in_loop(id_a, now, 0ms, [&tq, id_b] { tq.cancel_in_loop(id_b); });
        tq.add_timer_in_loop(id_b, now, 0ms, [&b_ran] { b_ran = true; });
        tq.process_expired(now);
        assert(!b_ran);

        const auto id_c = nanorpc::net::TimerQueue::allocate_id();
        tq.add_timer_in_loop(id_c, now + 50ms, 0ms, [] {});
        const int timeout_neg_default = tq.next_timeout_ms(now, -1);
        assert(timeout_neg_default > 0 && timeout_neg_default <= 50);

        const auto clamped = nanorpc::net::TimerQueue::add_duration_clamped(
            now, std::chrono::milliseconds::max());
        assert(clamped > now);
    }

    // 3. Buffer overflow protection.
    {
        Buffer buf;
        bool threw = false;
        try {
            buf.ensure_writable(std::numeric_limits<std::size_t>::max());
        } catch (const std::length_error&) {
            threw = true;
        }
        assert(threw);
    }

    // 4. SocketAddress IPv6 scope ID preservation, "[]" rejection, and NUL UDS rejection.
    {
        struct sockaddr_in6 sin6{};
        sin6.sin6_family = AF_INET6;
        sin6.sin6_port = htons(8443);
        sin6.sin6_addr.s6_addr[0] = 0xfe;
        sin6.sin6_addr.s6_addr[1] = 0x80;
        sin6.sin6_addr.s6_addr[15] = 0x01;
        sin6.sin6_scope_id = 1;
        const auto scoped = SocketAddress::from_sockaddr(
            reinterpret_cast<const struct sockaddr*>(&sin6), sizeof(sin6));
        const std::string formatted = scoped.to_string();
        assert(formatted.find('%') != std::string::npos);
        assert(formatted.find(":8443") != std::string::npos);

        std::string err;
        assert(SocketAddress::resolve("[]", 8080, true, &err).empty());
        assert(!err.empty());

        std::string nul_uds = "unix:///tmp/a";
        nul_uds.push_back('\0');
        nul_uds += "b.sock";
        assert(SocketAddress::resolve(nul_uds, 0, false, &err).empty());
        assert(!err.empty());
    }

    // 5. TcpServer refuses to hijack a live Unix domain socket listener.
    {
        const std::string uds_path =
            "/tmp/nanorpc_live_uds_" + std::to_string(::getpid()) + ".sock";
        const std::string uds_ep = "unix://" + uds_path;
        std::remove(uds_path.c_str());

        std::promise<EventLoop*> ready;
        auto fut = ready.get_future();
        std::thread loop_thread([&ready] {
            EventLoop loop;
            ready.set_value(&loop);
            loop.loop();
        });
        EventLoop* loop = fut.get();

        {
            TcpServer live_server(loop, uds_ep, 0, "LiveUdsServer");
            live_server.set_thread_num(0);
            live_server.start();

            bool second_threw = false;
            try {
                TcpServer hijacker(loop, uds_ep, 0, "HijackUdsServer");
            } catch (const std::runtime_error&) {
                second_threw = true;
            }
            assert(second_threw);

            struct stat st{};
            assert(::lstat(uds_path.c_str(), &st) == 0 && S_ISSOCK(st.st_mode));
            live_server.stop();
        }
        loop->quit();
        loop_thread.join();

        struct stat st{};
        assert(::lstat(uds_path.c_str(), &st) != 0);
    }

    // 6. Cross-thread TcpClient destruction while loop is running must not race or UAF.
    {
        std::promise<EventLoop*> ready;
        auto fut = ready.get_future();
        std::thread loop_thread([&ready] {
            EventLoop loop;
            ready.set_value(&loop);
            loop.loop();
        });
        EventLoop* loop = fut.get();

        {
            TcpClient client(loop, "127.0.0.1", 1, "OffLoopDestroyClient");
            client.enable_retry(true);
            client.connect();
            std::this_thread::sleep_for(20ms);
            // Destroy directly from main thread (non-loop thread).
        }

        loop->quit();
        loop_thread.join();
    }

    std::cout << "[PASS] Reactor net hardening regressions (pre-loop quit, timers, buffer, UDS hijack, off-loop TcpClient)\n";
}

}  // namespace

int main() {
    test_buffer();
    test_event_loop_and_timers();
    test_tcp_server_client_sticky_packets();
    test_coalesced_send_and_graceful_shutdown();
    test_socket_address_parsing();
    test_uds_ipv6_and_dns_transports();
    test_hardening_regressions();
    std::cout << "All reactor_net tests passed.\n";
    return 0;
}

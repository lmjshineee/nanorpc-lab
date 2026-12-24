#include "nanorpc/rpc/conn_pool.hpp"
#include "nanorpc/log/async_logger.hpp"

#include <chrono>
#include <future>

namespace nanorpc::rpc {

ConnPool::ConnPool(std::string server_ip, uint16_t server_port, ConnPoolOptions opts)
    : server_ip_(std::move(server_ip)),
      server_port_(server_port),
      opts_(opts) {
    if (opts_.pool_size == 0) {
        opts_.pool_size = 1;
    }
    if (opts_.io_threads == 0) {
        opts_.io_threads = 1;
    }
}

ConnPool::~ConnPool() {
    stop();
}

void ConnPool::start() {
    if (started_.exchange(true, std::memory_order_acq_rel)) {
        return;
    }

    loops_.resize(opts_.io_threads, nullptr);
    io_threads_.reserve(opts_.io_threads);
    for (std::size_t i = 0; i < opts_.io_threads; ++i) {
        std::promise<net::EventLoop*> ready;
        auto fut = ready.get_future();
        io_threads_.emplace_back([p = std::move(ready)]() mutable {
            net::EventLoop loop;
            p.set_value(&loop);
            loop.loop();
        });
        loops_[i] = fut.get();
    }

    clients_.reserve(opts_.pool_size);
    for (std::size_t i = 0; i < opts_.pool_size; ++i) {
        net::EventLoop* loop = loops_[i % loops_.size()];
        std::string cname = "RpcPoolConn-" + std::to_string(i);
        auto client = std::make_unique<net::TcpClient>(loop, server_ip_, server_port_, cname);
        client->enable_retry(true);
        client->set_connection_callback(
            [this](const net::TcpConnectionPtr& conn) { on_connection(conn); });
        client->set_message_callback(
            [this](const net::TcpConnectionPtr& conn, net::Buffer* buf) { on_message(conn, buf); });
        client->connect();
        clients_.push_back(std::move(client));
    }

    if (opts_.heartbeat_interval_ms > 0 && !loops_.empty()) {
        heartbeat_timer_ = loops_[0]->run_every(
            std::chrono::milliseconds(opts_.heartbeat_interval_ms),
            [this] { send_heartbeats(); });
    }
}

void ConnPool::stop() {
    if (stopped_.exchange(true, std::memory_order_acq_rel)) {
        return;
    }
    if (!started_.load(std::memory_order_acquire)) {
        return;
    }

    if (heartbeat_timer_ != 0 && !loops_.empty() && loops_[0]) {
        loops_[0]->cancel_timer(heartbeat_timer_);
        heartbeat_timer_ = 0;
    }

    for (auto& client : clients_) {
        if (!client) {
            continue;
        }
        net::EventLoop* loop = client->get_loop();
        auto teardown_one = [&client] {
            client->disconnect();
            client->stop();
            client.reset();
        };
        if (loop->is_in_loop_thread()) {
            teardown_one();
        } else {
            std::promise<void> done;
            auto fut = done.get_future();
            loop->run_in_loop([&teardown_one, &done] {
                teardown_one();
                done.set_value();
            });
            fut.get();
        }
    }

    for (net::EventLoop* loop : loops_) {
        if (loop) {
            loop->quit();
        }
    }
    for (auto& t : io_threads_) {
        if (t.joinable()) {
            t.join();
        }
    }
    clients_.clear();
    loops_.clear();
    io_threads_.clear();
    ready_cv_.notify_all();
}

net::EventLoop* ConnPool::timer_loop(uint64_t seed) const noexcept {
    if (loops_.empty()) {
        return nullptr;
    }
    return loops_[static_cast<std::size_t>(seed % loops_.size())];
}

net::TcpConnectionPtr ConnPool::try_pick_healthy() noexcept {
    if (stopped_.load(std::memory_order_acquire)) {
        return nullptr;
    }
    const std::size_t n = clients_.size();
    if (n == 0) {
        return nullptr;
    }
    const std::size_t start = rr_idx_.fetch_add(1, std::memory_order_relaxed);
    for (std::size_t i = 0; i < n; ++i) {
        auto conn = clients_[(start + i) % n]->connection();
        if (conn && conn->connected()) {
            return conn;
        }
    }
    return nullptr;
}

net::TcpConnectionPtr ConnPool::acquire_connection(uint32_t wait_ms) {
    if (auto conn = try_pick_healthy()) {
        return conn;
    }
    if (wait_ms == 0 || stopped_.load(std::memory_order_acquire)) {
        return nullptr;
    }

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(wait_ms);
    std::unique_lock<std::mutex> lock(ready_mtx_);
    while (!stopped_.load(std::memory_order_acquire)) {
        if (auto conn = try_pick_healthy()) {
            return conn;
        }
        if (ready_cv_.wait_until(lock, deadline) == std::cv_status::timeout) {
            break;
        }
    }
    return try_pick_healthy();
}

void ConnPool::on_connection(const net::TcpConnectionPtr& conn) {
    if (conn->connected()) {
        active_count_.fetch_add(1, std::memory_order_release);
        {
            std::lock_guard<std::mutex> lock(ready_mtx_);
        }
        ready_cv_.notify_all();
    } else {
        std::size_t cur = active_count_.load(std::memory_order_relaxed);
        while (cur > 0 && !active_count_.compare_exchange_weak(
                              cur, cur - 1, std::memory_order_release, std::memory_order_relaxed)) {
        }
    }
}

void ConnPool::on_message(const net::TcpConnectionPtr& conn, net::Buffer* buf) {
    while (true) {
        DecodedFrame frame;
        const DecodeStatus st = FrameCodec::try_decode(buf, &frame);
        if (st == DecodeStatus::kNeedMoreData) {
            break;
        }
        if (st == DecodeStatus::kBadMagic ||
            st == DecodeStatus::kUnsupportedVersion ||
            st == DecodeStatus::kFrameTooLarge) {
            LOG_ERROR("ConnPool closing bad stream on [%s], decode_status=%d",
                      conn->name().c_str(), static_cast<int>(st));
            conn->force_close();
            break;
        }
        if (st != DecodeStatus::kOk) {
            LOG_WARN("ConnPool dropped corrupted frame status=%d req_id=%llu",
                     static_cast<int>(st),
                     static_cast<unsigned long long>(frame.request_id));
            continue;
        }

        if (frame.meta.msg_type() == MSG_HEARTBEAT_PONG) {
            heartbeat_pongs_.fetch_add(1, std::memory_order_relaxed);
            continue;
        }
        if (frame_cb_) {
            frame_cb_(std::move(frame));
        }
    }
}

void ConnPool::send_heartbeats() {
    if (stopped_.load(std::memory_order_acquire)) {
        return;
    }
    RpcMeta ping;
    ping.set_msg_type(MSG_HEARTBEAT_PING);
    const std::string wire = FrameCodec::encode(0, ping, "", opts_.enable_crc);

    for (const auto& client : clients_) {
        auto conn = client->connection();
        if (conn && conn->connected()) {
            conn->send(std::string_view(wire));
        }
    }
}

}  // namespace nanorpc::rpc

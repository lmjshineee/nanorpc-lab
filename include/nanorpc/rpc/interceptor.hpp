#pragma once

#include <functional>
#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>
#include <google/protobuf/service.h>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "nanorpc/rpc/rpc_controller.hpp"

namespace nanorpc::rpc {

// ---------------------------------------------------------------------------
// Server-side Interceptor Chain (onion / middleware model)
// ---------------------------------------------------------------------------
struct ServerInterceptorContext {
    const std::string& service_name;
    const std::string& method_name;
    const google::protobuf::MethodDescriptor* method{nullptr};
    const google::protobuf::Message* request{nullptr};
    google::protobuf::Message* response{nullptr};
    NanoRpcController* controller{nullptr};
    std::string_view peer_addr;
};

using ServerNext = std::function<void()>;

class ServerInterceptor {
public:
    virtual ~ServerInterceptor() = default;

    // Invoke `next()` to continue down the chain to the target Service method.
    // To short-circuit (e.g., auth failure), set an error on `ctx.controller`
    // and return without calling `next()`.
    virtual void intercept(ServerInterceptorContext& ctx, const ServerNext& next) = 0;
};

template <typename Fn>
std::shared_ptr<ServerInterceptor> make_server_interceptor(Fn&& fn) {
    class LambdaServerInterceptor final : public ServerInterceptor {
    public:
        explicit LambdaServerInterceptor(std::decay_t<Fn> f) : fn_(std::move(f)) {}
        void intercept(ServerInterceptorContext& ctx, const ServerNext& next) override {
            fn_(ctx, next);
        }

    private:
        std::decay_t<Fn> fn_;
    };
    return std::make_shared<LambdaServerInterceptor>(std::forward<Fn>(fn));
}

// ---------------------------------------------------------------------------
// Client-side Interceptor Chain (supports both sync and async CallMethod)
// ---------------------------------------------------------------------------
struct ClientInterceptorContext {
    const google::protobuf::MethodDescriptor* method{nullptr};
    const google::protobuf::Message* request{nullptr};
    google::protobuf::Message* response{nullptr};
    NanoRpcController* controller{nullptr};
    google::protobuf::RpcController* raw_controller{nullptr};
    std::string_view endpoint;
};

using ClientNext = std::function<void(google::protobuf::Closure* done)>;

class ClientInterceptor {
public:
    virtual ~ClientInterceptor() = default;

    // Implementations may inspect/mutate headers, trace_id, or deadline on `ctx.controller`,
    // wrap `done` to observe completion (for both sync and async calls — inspect `ctx` BEFORE
    // invoking the wrapped `done->Run()`), and call `next(done)`.
    // To short-circuit without touching the network, set an error on `ctx.controller` (or
    // `ctx.raw_controller`) and invoke `done->Run()` directly.
    virtual void intercept(ClientInterceptorContext& ctx,
                           google::protobuf::Closure* done,
                           const ClientNext& next) = 0;
};

template <typename Fn>
std::shared_ptr<ClientInterceptor> make_client_interceptor(Fn&& fn) {
    class LambdaClientInterceptor final : public ClientInterceptor {
    public:
        explicit LambdaClientInterceptor(std::decay_t<Fn> f) : fn_(std::move(f)) {}
        void intercept(ClientInterceptorContext& ctx,
                       google::protobuf::Closure* done,
                       const ClientNext& next) override {
            fn_(ctx, done, next);
        }

    private:
        std::decay_t<Fn> fn_;
    };
    return std::make_shared<LambdaClientInterceptor>(std::forward<Fn>(fn));
}

}  // namespace nanorpc::rpc

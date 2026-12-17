#pragma once
#include "net/TcpServer.h"
#include "rpc/RpcProtocol.h"
#include "rpc/RpcWorkerPool.h"
#include <unordered_map>

namespace MyKVRaft::rpc {
class RpcDispatcher {
public:
    using Reply = std::function<void(Frame)>;
    template<class Request, class Response, class Func>
    bool bind(Method m, Func fn) {
        if (frozen_) return false;
        auto invoke = [fn](Frame f, Reply send) {
            Request input;
            bool valid = input.ParseFromArray(f.body.data(), int(f.body.size()));
            Frame head{true, f.id, f.method, Error::OK, {}};
            // 异步处理只保留值对象和回复入口，不能保存 Buffer 里的指针。
            auto sent = std::make_shared<std::atomic_bool>(false);
            auto done = [head, send, sent](Response output, Error err = Error::OK) {
                if (sent->exchange(true)) return;
                Frame reply = head;
                reply.error = err;
                if (err == Error::OK && !RpcCodec::pack(output, reply.body)) {
                    reply.error = Error::SERIALIZE_ERROR;
                    reply.body.clear();
                }
                send(std::move(reply));
            };
            if (!valid) return done({}, Error::DESERIALIZE_ERROR);
            try { fn(std::move(input), done); }
            catch (...) { done({}, Error::SERVER_ERROR); }
        };
        return services_[m.service].emplace(m.id, std::move(invoke)).second;
    }
    void freeze() { frozen_ = true; }
    void dispatch(Frame f, Reply reply) const;
private:
    using Handler = std::function<void(Frame, Reply)>;
    std::unordered_map<uint16_t, std::unordered_map<uint16_t, Handler>> services_;
    bool frozen_ = false;
};

class RpcServer {
public:
    using Options = RpcWorkerPool::Options;
    RpcServer(EventLoop *loop, const InetAddress &addr, Options options = {});
    ~RpcServer();
    RpcWorkerPool::Stats workerStats() const { return workers_.stats(); }
    uint16_t port() const { return server_.port(); }
    RpcDispatcher &dispatcher() { return *dispatcher_; }
    void start() { dispatcher_->freeze(); server_.start(); }
private:
    std::shared_ptr<RpcDispatcher> dispatcher_ = std::make_shared<RpcDispatcher>();
    struct Replies;
    std::shared_ptr<Replies> replies_;
    TcpServer server_;
    // 声明在最后，析构时先回收工作线程，再释放网络服务和分发表。
    RpcWorkerPool workers_;
};
} // namespace MyKVRaft::rpc

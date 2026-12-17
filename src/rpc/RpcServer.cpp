#include "rpc/RpcServer.h"

namespace MyKVRaft::rpc {
void RpcDispatcher::dispatch(Frame f, Reply send) const {
    auto service = services_.find(f.method.service);
    Error error = Error::SERVICE_NOT_FOUND;
    if (service != services_.end()) {
        auto it = service->second.find(f.method.id);
        if (it != service->second.end()) {
            it->second(std::move(f), std::move(send));
            return;
        }
        error = Error::METHOD_NOT_FOUND;
    }
    send({true, f.id, f.method, error, {}});
}

// 业务线程仅持有连接的弱引用。真正的连接检查和写入在 IO 线程完成。
struct RpcServer::Replies {
    explicit Replies(EventLoop *owner) : loop(owner) {}
    std::mutex mutex;
    EventLoop *loop;

    void post(std::weak_ptr<TcpConnection> weak, Frame out) {
        auto wire = RpcCodec::encode(out);
        std::lock_guard<std::mutex> lock(mutex);
        if (!loop) return;
        loop->queueInLoop([weak, wire = std::move(wire)] {
            if (auto conn = weak.lock(); conn && conn->connected()) conn->send(wire);
        });
    }
};

RpcServer::~RpcServer() {
    // 异步 done 可能比服务活得更久，停止后禁止再向 EventLoop 投递。
    std::lock_guard<std::mutex> lock(replies_->mutex);
    replies_->loop = nullptr;
}

RpcServer::RpcServer(EventLoop *loop, const InetAddress &addr, Options options)
    : replies_(std::make_shared<Replies>(loop)), server_(loop, addr, "rpc"), workers_(options) {
    server_.setMessageCallback([this](const TcpConnectionPtr &conn, Buffer *buf, Timestamp) {
        while (conn->connected()) {
            Frame f;
            auto result = RpcCodec::next(*buf, f);
            if (result == RpcCodec::Incomplete) return;
            if (result == RpcCodec::Invalid || f.response) return conn->forceClose();

            const auto id = f.id;
            const auto method = f.method;
            const auto bytes = f.body.size();
            auto reply = [gate = replies_, weak = conn->weak_from_this()](Frame out) {
                gate->post(weak, std::move(out));
            };
            // 帧拥有独立消息体，解析 Protobuf、查找方法和调用服务均移到池中。
            auto job = [d = dispatcher_, f = std::move(f), reply = std::move(reply)]() mutable {
                d->dispatch(std::move(f), std::move(reply));
            };
            if (!workers_.trySubmit(std::move(job), bytes)) {
                conn->send(RpcCodec::encode({true, id, method, Error::OVERLOADED, {}}));
            }
        }
    });
}
} // namespace MyKVRaft::rpc

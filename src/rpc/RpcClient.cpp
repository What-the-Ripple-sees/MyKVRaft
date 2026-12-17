#include "rpc/RpcClient.h"
#include <unordered_map>

namespace MyKVRaft::rpc {
using Clock = RpcController::Clock;
namespace {
const char *describe(Error e) {
    static const char *names[] = {"", "unknown service", "unknown method",
        "serialization failed", "invalid message", "deadline exceeded",
        "connection closed", "connection unavailable", "invalid request",
        "server error", "canceled", "overloaded"};
    return names[static_cast<unsigned>(e)];
}
}

struct RpcChannel::State : std::enable_shared_from_this<State> {
    struct Pending {
        Method method;
        RpcController ctl;
        Done done;
        uint64_t generation;
        Timer::ptr timer;
    };
    EventLoop *loop;
    TcpClient client;
    const std::string peer;
    const size_t limit;
    std::atomic<uint64_t> next{1};
    std::atomic<size_t> count{0};
    std::unordered_map<uint64_t, Pending> calls;
    std::function<void(bool)> change;
    uint64_t generation = 0;
    bool busy = false;
    bool stopped = false;

    State(EventLoop *l, const InetAddress &a, size_t n)
        : loop(l), client(l, a, "rpc"), peer(a.toIpPort()), limit(n) {}

    void init() {
        auto weak = weak_from_this();
        client.enableRetry();
        client.setConnectionCallback([weak](const TcpConnectionPtr &c) {
            if (auto s = weak.lock()) {
                s->busy = false;
                if (c->connected()) {
                    ++s->generation;
                    c->setHighWaterMarkCallback([weak](const auto &conn, size_t) {
                        if (auto p = weak.lock(); p && p->client.connection() == conn)
                            p->busy = true;
                    }, 4 * 1024 * 1024);
                } else {
                    s->failAll();
                }
                auto notify = s->change;
                if (notify) notify(c->connected());
            }
        });
        client.setWriteCompleteCallback([weak](const TcpConnectionPtr &c) {
            if (auto s = weak.lock(); s && s->client.connection() == c)
                s->busy = false;
        });
        client.setMessageCallback([weak](const auto &c, Buffer *buf, Timestamp) {
            if (auto s = weak.lock()) s->receive(c, *buf);
        });
    }

    void receive(const TcpConnectionPtr &c, Buffer &buf) {
        while (c->connected() && c == client.connection()) {
            Frame f;
            auto result = RpcCodec::next(buf, f);
            if (result == RpcCodec::Incomplete) return;
            if (result == RpcCodec::Invalid || !f.response) return c->forceClose();
            auto it = calls.find(f.id);
            if (it == calls.end() || it->second.generation != generation) continue;
            if (it->second.method.key() != f.method.key()) return c->forceClose();
            if (Clock::now() >= it->second.ctl.deadline) finish(f.id, Error::TIMEOUT);
            else finish(f.id, f.error, std::move(f.body));
        }
    }

    // 先摘除记录再执行回调，允许回调重入、取消或发起下一次调用。
    void finish(uint64_t id, Error err, std::string body = {}) {
        auto node = calls.extract(id);
        if (node.empty()) return;
        count = calls.size();
        auto &p = node.mapped();
        if (p.timer) p.timer->cancel();
        p.ctl.error = err;
        p.ctl.message = describe(err);
        p.done(std::move(p.ctl), std::move(body));
    }

    void failAll() {
        std::vector<uint64_t> ids;
        for (auto &entry : calls) ids.push_back(entry.first);
        for (auto id : ids) finish(id, Error::CONNECTION_CLOSED);
    }

    void submit(Pending p, std::string body, Error err) {
        auto c = client.connection();
        auto id = p.ctl.id;
        auto wait = std::chrono::ceil<std::chrono::milliseconds>(p.ctl.deadline - Clock::now());
        if (err == Error::OK) {
            if (body.size() > RpcCodec::MaxBody) err = Error::SERIALIZE_ERROR;
            else if (stopped) err = Error::CONNECTION_CLOSED;
            else if (!c || !c->connected()) err = Error::CONNECTION_FAILED;
            else if (wait.count() <= 0) err = Error::TIMEOUT;
            else if (busy || calls.size() >= limit) err = Error::OVERLOADED;
        }
        if (err != Error::OK) {
            p.ctl.error = err;
            p.ctl.message = describe(err);
            return p.done(std::move(p.ctl), {});
        }
        p.generation = generation;
        p.timer = loop->runAfter(wait.count(), [weak = weak_from_this(), id] {
            if (auto s = weak.lock()) s->finish(id, Error::TIMEOUT);
        });
        auto method = p.method;
        calls.emplace(id, std::move(p));
        count = calls.size();
        c->send(RpcCodec::encode({false, id, method, Error::OK, std::move(body)}));
    }
};

RpcChannel::RpcChannel(EventLoop *loop, const InetAddress &addr, size_t limit)
    : state_(std::make_shared<State>(loop, addr, limit)) {
    state_->init();
}
RpcChannel::~RpcChannel() {
    state_->change = {};
    stop();
}
void RpcChannel::connect(std::function<void(bool)> cb) {
    state_->loop->runInLoop([s = state_, cb = std::move(cb)] {
        s->change = cb;
        s->stopped = false;
        s->client.connect();
    });
}
void RpcChannel::stop() {
    state_->loop->runInLoop([s = state_] {
        s->stopped = true;
        s->client.stop();
        s->failAll();
    });
}
bool RpcChannel::connected() const {
    auto c = state_->client.connection();
    return c && c->connected();
}
size_t RpcChannel::pending() const { return state_->count.load(); }

uint64_t RpcChannel::call(Method m, std::string body, Done cb, uint32_t timeout, Error err) {
    auto s = state_;
    auto id = s->next++;
    RpcController ctl{id, Clock::now() + std::chrono::milliseconds(timeout), s->peer, Error::OK, {}};
    s->loop->runInLoop([s, m, ctl, cb = std::move(cb), bytes = std::move(body), err]() mutable {
        s->submit({m, ctl, std::move(cb), 0, nullptr}, std::move(bytes), err);
    });
    return id;
}
void RpcChannel::cancel(uint64_t id) {
    // 与其他线程已排队的提交操作保持 FIFO 顺序。
    state_->loop->queueInLoop([s = state_, id] { s->finish(id, Error::CANCELED); });
}
} // namespace MyKVRaft::rpc

#include "net/TcpClient.h"
#include "net/Connector.h"
#include "net/EventLoop.h"
#include <atomic>
#include <unistd.h>
#include <utility>

namespace MyKVRaft
{
    // TcpClient 可以放在栈上。异步任务只弱引用内部状态，避免回调访问已析构的客户端。
    struct TcpClient::State : std::enable_shared_from_this<State>
    {
        State(EventLoop *loop, const InetAddress &addr, const std::string &name)
            : loop(loop), name(name), connector(std::make_shared<Connector>(loop, addr))
        {
        }

        ~State()
        {
            if (auto conn = std::atomic_load(&connection))
                conn->forceClose();
        }

        void init()
        {
            connector->setNewConnectionCallback([weak = weak_from_this()](int fd, const InetAddress &local) {
                if (auto self = weak.lock())
                    self->newConnection(fd, local);
                else
                    ::close(fd);
            });
            connector->setErrorCallback([weak = weak_from_this()](int error) {
                if (auto self = weak.lock(); self && self->errorCallback)
                    self->errorCallback(error);
            });
        }

        void newConnection(int fd, const InetAddress &local)
        {
            auto conn = std::make_shared<TcpConnection>(loop, name + "#" + std::to_string(nextId++),
                                                        fd, local, connector->serverAddress());
            auto weak = weak_from_this();
            conn->setMessageCallback([weak](const TcpConnectionPtr &c, Buffer *buf, Timestamp time) {
                if (auto self = weak.lock(); self && self->messageCallback)
                    self->messageCallback(c, buf, time);
                else
                    buf->retrieveAll();
            });
            if (writeCompleteCallback)
            {
                conn->setWriteCompleteCallback([weak](const TcpConnectionPtr &c) {
                    if (auto self = weak.lock())
                        self->writeCompleteCallback(c);
                });
            }
            conn->setCloseCallback([weak](const TcpConnectionPtr &c) {
                c->connectDestoryed();
                // 即使由其他 Channel 的回调触发关闭，也要保留到本轮事件分发结束。
                c->getLoop()->queueInLoop([c] {});
                if (auto self = weak.lock())
                    self->removeConnection(c);
            });
            conn->connectEstablished();
            std::atomic_store(&connection, conn);
            if (connectionCallback)
                connectionCallback(conn);
        }

        void removeConnection(const TcpConnectionPtr &conn)
        {
            // 先清空 connection，再通知用户，允许在回调中重新 connect。
            std::atomic_store(&connection, TcpConnectionPtr{});
            connector->stop();
            const bool reconnect = retry || reconnectAfterShutdown;
            reconnectAfterShutdown = false;
            if (connectionCallback)
                connectionCallback(conn);
            if (wantConnection && reconnect)
                connector->start();
        }

        void start()
        {
            wantConnection = true;
            if (auto conn = std::atomic_load(&connection))
                reconnectAfterShutdown = !conn->connected();
            else
                connector->start();
        }

        void stop(bool force)
        {
            wantConnection = false;
            reconnectAfterShutdown = false;
            connector->stop();
            if (auto conn = std::atomic_load(&connection))
            {
                if (force)
                    conn->forceClose();
                else
                    conn->shutdown();
            }
        }

        EventLoop *const loop;
        const std::string name;
        const std::shared_ptr<Connector> connector;
        TcpConnectionPtr connection;
        ConnectionCallback connectionCallback;
        MessageCallback messageCallback;
        WriteCompleteCallback writeCompleteCallback;
        std::function<void(int)> errorCallback;
        std::atomic_bool retry{false};
        bool wantConnection = false;
        bool reconnectAfterShutdown = false;
        uint64_t nextId = 1;
    };

    TcpClient::TcpClient(EventLoop *loop, const InetAddress &serverAddr, const std::string &name)
        : state_(std::make_shared<State>(loop, serverAddr, name))
    {
        state_->init();
    }

    TcpClient::~TcpClient() = default;

    void TcpClient::connect()
    {
        state_->loop->runInLoop([weak = state_->weak_from_this()] {
            if (auto self = weak.lock())
                self->start();
        });
    }

    void TcpClient::disconnect()
    {
        state_->loop->runInLoop([weak = state_->weak_from_this()] {
            if (auto self = weak.lock())
                self->stop(false);
        });
    }

    void TcpClient::stop()
    {
        state_->loop->runInLoop([weak = state_->weak_from_this()] {
            if (auto self = weak.lock())
                self->stop(true);
        });
    }

    void TcpClient::enableRetry() { state_->retry = true; }
    TcpConnectionPtr TcpClient::connection() const { return std::atomic_load(&state_->connection); }
    EventLoop *TcpClient::getLoop() const { return state_->loop; }
    const std::string &TcpClient::name() const { return state_->name; }

    void TcpClient::setConnectionCallback(ConnectionCallback cb) { state_->connectionCallback = std::move(cb); }
    void TcpClient::setMessageCallback(MessageCallback cb) { state_->messageCallback = std::move(cb); }
    void TcpClient::setWriteCompleteCallback(WriteCompleteCallback cb) { state_->writeCompleteCallback = std::move(cb); }
    void TcpClient::setConnectErrorCallback(std::function<void(int)> cb) { state_->errorCallback = std::move(cb); }
} // namespace MyKVRaft

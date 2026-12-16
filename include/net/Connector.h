#pragma once

#include "net/InetAddress.h"
#include "util/MyTimer.h"
#include "util/NonCopyable.h"
#include <functional>
#include <memory>
#include <utility>

namespace MyKVRaft
{
    class Channel;
    class EventLoop;

    // 使用 shared_ptr 管理。连接成功后由 newConnectionCallback 接管 fd。
    class Connector : public std::enable_shared_from_this<Connector>, noncopyable
    {
    public:
        // 同时传递内核选定的本地地址，调用方无需再次查询。
        using NewConnectionCallback = std::function<void(int, const InetAddress &)>;
        using ErrorCallback = std::function<void(int)>;

        Connector(EventLoop *loop, const InetAddress &serverAddr);
        ~Connector();

        void setNewConnectionCallback(NewConnectionCallback cb) { newConnectionCallback_ = std::move(cb); }
        void setErrorCallback(ErrorCallback cb) { errorCallback_ = std::move(cb); }
        const InetAddress &serverAddress() const { return serverAddr_; }

        // 回调在 start 前设置。控制操作可跨线程调用。
        void start();
        void stop();
        void restart();

    private:
        enum State { kDisconnected, kConnecting, kConnected };
        void startInLoop();
        void stopInLoop();
        void finishConnect(int error);
        void retry(int error);

        static constexpr int kInitialDelayMs = 100;
        static constexpr int kMaxDelayMs = 5000;
        static constexpr int kConnectTimeoutMs = 10000;

        EventLoop *const loop_;
        const InetAddress serverAddr_;
        State state_ = kDisconnected;
        int retryDelayMs_ = kInitialDelayMs;
        std::shared_ptr<Channel> channel_;
        Timer::ptr timer_;
        NewConnectionCallback newConnectionCallback_;
        ErrorCallback errorCallback_;
    };
} // namespace MyKVRaft

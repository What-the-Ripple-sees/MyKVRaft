#pragma once

#include "net/TcpConnection.h"
#include <functional>
#include <memory>
#include <string>

namespace MyKVRaft
{
    // 一个客户端管理一条连接。EventLoop 的生命周期应覆盖客户端。
    class TcpClient : noncopyable
    {
    public:
        TcpClient(EventLoop *loop, const InetAddress &serverAddr, const std::string &name);
        ~TcpClient();

        // 在首次 connect 前设置回调。建连失败时回调参数为 errno。
        void setConnectionCallback(ConnectionCallback cb);
        void setMessageCallback(MessageCallback cb);
        void setWriteCompleteCallback(WriteCompleteCallback cb);
        void setConnectErrorCallback(std::function<void(int)> cb);

        void connect();
        void disconnect();  // 停止重试，待缓冲区写完后关闭写端
        void stop();        // 停止重试并立即断开
        void enableRetry(); // 建连失败默认重试，开启此选项后断线也会重连

        TcpConnectionPtr connection() const;
        EventLoop *getLoop() const;
        const std::string &name() const;

    private:
        struct State;
        std::shared_ptr<State> state_;
    };
} // namespace MyKVRaft

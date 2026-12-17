#pragma once

#include "net/EventLoop.h"
#include "net/Acceptor.h"
#include "net/InetAddress.h"
#include "util/NonCopyable.h"
#include "net/EventLoopThreadPool.h"
#include "net/Callbacks.h"
#include "net/TcpConnection.h"
#include "util/Buffer.h"
#include <functional>
#include <atomic>
#include <unordered_map>

namespace MyKVRaft
{
    // 对外服务器编程使用的类
    class TcpServer
    {
    public:
        using ThreadInitCallback = std::function<void(EventLoop *)>;

        enum Option
        {
            KNoReusePort,
            KReusePort,
        };

        TcpServer(EventLoop *loop, const InetAddress &listenAddr, const std::string &name, Option option = KNoReusePort);
        ~TcpServer();

        void setThreadInitCallback(const ThreadInitCallback &cb) { threadInitCallback_ = cb; }
        void setConnectionCallback(const ConnectionCallback &cb) { connectionCallback_ = cb; }
        void setMessageCallback(const MessageCallback &cb) { messageCallback_ = cb; }
        void setWriteCompleteCallback(const WriteCompleteCallback &cb) { writeCompleteCallback_ = cb; }

        void setThreadNum(int numThreads); // 设置subloop数量

        void start();
        uint16_t port() const { return acceptor_->port(); }

    private:
        void newConnection(int sockfd, const InetAddress &peerAddr);
        void removeConnection(const TcpConnectionPtr &conn);
        void removeConnectionInLoop(const TcpConnectionPtr &conn);
        using ConnectionMap = std::unordered_map<std::string, TcpConnectionPtr>;
        EventLoop *loop_; // mainloop,由用户定义

        const std::string ipPort_;
        const std::string name_;

        std::unique_ptr<Acceptor> acceptor_; // 运行在mainloop中监听新连接

        std::unique_ptr<EventLoopThreadPool> threadPool_;

        ConnectionCallback connectionCallback_;       // 有新连接时的回调
        MessageCallback messageCallback_;             // 有读写消息时的回调
        WriteCompleteCallback writeCompleteCallback_; // 消息发送完成后回调

        ThreadInitCallback threadInitCallback_; // loop线程初始化回调
        std::atomic_int started_;

        int nextConnId_;
        ConnectionMap connections_; // 保存所有的连接
    };

} // namespace MyKVRaft

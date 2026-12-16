#pragma once

#include "util/NonCopyable.h"
#include "net/InetAddress.h"
#include "net/Callbacks.h"
#include "util/Buffer.h"
#include "util/Timestamp.h"
#include <memory>
#include <string>
#include <atomic>

namespace MyKVRaft
{
    class Channel;
    class EventLoop;
    class Socket;

    /*
    ** TcpServer => Acceptor => 有新用户连接时，accept拿到connfd =>
    ** TcpConnection 设置回调 => Channel => Channel注册到Poller =>事件发生时触发Channel回调
    */
    class TcpConnection : public std::enable_shared_from_this<TcpConnection>, noncopyable
    {
    public:
        TcpConnection(EventLoop *loop,
                      const std::string name,
                      int sockfd,
                      const InetAddress &localAddr,
                      const InetAddress &peerAddr);
        ~TcpConnection();

        EventLoop *getLoop() const { return loop_; }
        const std::string &name() const { return name_; }
        const InetAddress &localAddress() const { return localAddr_; }
        const InetAddress &peerAddress() const { return peerAddr_; }

        bool connected() const { return state_ == kConnected; }
        bool disconnected() const { return state_ == kDisconnected; }

        void setConnectionCallback(const ConnectionCallback &cb) { connectionCallback_ = cb; }
        void setMessageCallback(const MessageCallback &cb) { messageCallback_ = cb; }
        void setWriteCompleteCallback(const WriteCompleteCallback &cb) { writeCompleteCallback_ = cb; }
        void setHighWaterMarkCallback(const HighWaterMarkCallback &cb, size_t highWaterMark)
        {
            highWaterMark_ = highWaterMark;
            highWaterMarkCallback_ = cb;
        }
        void setCloseCallback(const CloseCallback &cb) { closeCallback_ = cb; }

        void connectEstablished(); // 连接建立
        void connectDestoryed();   // 连接销毁

        void send(const std::string &buf); // 发送数据

        void shutdown(); // 关闭连接写端
        void forceClose(); // 立即停止读写，丢弃未发送的数据
    private:
        enum StateE // TODO：去掉kDisconnecting
        {
            kDisconnected,
            kConnecting,
            kConnected,
            kDisconnecting
        };
        void setState(StateE st) { state_ = st; }

        void handleRead(Timestamp receiveTime);
        void handleWrite();
        void handleClose();
        void handleError();

        void sendInLoop(const void *message, size_t len);

        void shutdownInLoop();

        EventLoop *loop_;
        const std::string name_;
        std::atomic_int state_;
        bool reading_;

        std::unique_ptr<Socket> socket_;
        std::unique_ptr<Channel> channel_;

        const InetAddress localAddr_;
        const InetAddress peerAddr_;

        ConnectionCallback connectionCallback_;
        MessageCallback messageCallback_;
        WriteCompleteCallback writeCompleteCallback_;
        HighWaterMarkCallback highWaterMarkCallback_;
        CloseCallback closeCallback_;

        size_t highWaterMark_;

        Buffer inputBuffer_;  // 读取
        Buffer outputBuffer_; // 写入
    };

} // namespace MyKVRaft

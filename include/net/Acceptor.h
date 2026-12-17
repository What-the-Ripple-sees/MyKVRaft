#pragma once
#include <cstdint>

#include "util/NonCopyable.h"
#include "net/Socket.h"
#include "net/Channel.h"
#include <functional>

namespace MyKVRaft
{
    class EventLoop;
    class InetAddress;

    class Acceptor : noncopyable
    {
    public:
        using NewConnectionCallback = std::function<void(int, const InetAddress &)>;
        Acceptor(EventLoop *loop, const InetAddress &listenaddr, bool reuserport);
        ~Acceptor();

        void setNewConnectionCallback(const NewConnectionCallback &cb) { newConnectionCallback_ = cb; }

        bool listenning() const { return listening_; }
        void listen();
        // 绑定端口 0 时，返回内核分配的实际端口。
        uint16_t port() const;

    private:
        void handleRead();

        EventLoop *loop_; // acceptor绑定的是mainloop
        Socket acceptSocket_;
        Channel acceptChannel_;
        NewConnectionCallback newConnectionCallback_;
        bool listening_;
    };

} // namespace MyKVRaft

#pragma once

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

    private:
        void handleRead();

        EventLoop *loop_; // acceptor绑定的是mainloop
        Socket acceptSocket_;
        Channel acceptChannel_;
        NewConnectionCallback newConnectionCallback_;
        bool listening_;
    };

} // namespace MyKVRaft

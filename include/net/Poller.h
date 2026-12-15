#pragma once

#include "util/NonCopyable.h"
#include "util/Timestamp.h"
#include <vector>
#include <unordered_map>

namespace MyKVRaft
{
    class Channel;
    class EventLoop;
    
    class Poller : noncopyable
    {
    public:
        using ChannelList = std::vector<Channel *>;

        Poller(EventLoop *loop);
        virtual ~Poller() = default;

        // 给所有IO复用保留统一的接口
        virtual Timestamp poll(int timeoutMs, ChannelList *activeChannels) = 0;
        virtual void updateChannel(Channel *channel) = 0;
        virtual void removeChannel(Channel *channel) = 0;

        // 判断channel是否在当前Poller中
        bool hasChannel(Channel *channel) const;

        // EventLoop通过该接口获取默认的IO复用的具体实现
        static Poller *newDefaultPoller(EventLoop *loop);

    protected:
        // key:fd value:Channel
        using ChannelMap = std::unordered_map<int, Channel *>;
        ChannelMap channels_;

    private:
        EventLoop *ownerLoop_;
    };
} // namespace MyKVRaft

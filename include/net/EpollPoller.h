#pragma once
#include "net/Poller.h"
#include "util/Timestamp.h"
#include <vector>
#include <sys/epoll.h>

namespace MyKVRaft
{
    // class Channel;

    class EpollPoller : public Poller
    {
    public:
        EpollPoller(EventLoop *loop);
        ~EpollPoller() override;

        Timestamp poll(int timeoutMs, ChannelList *activeChannels) override;
        void updateChannel(Channel *channel) override;
        void removeChannel(Channel *channel) override;

    private:
        static const int KInitEventListSize = 16;
        using EventList = std::vector<epoll_event>;

        // 填入活跃的连接
        void fillActiveChannels(int numEvents, ChannelList *activeChannels) const;
        // 更新Channel
        void update(int operation, Channel *channel);
        int epollfd_;
        EventList events_;
    };
} // namespace MyKVRaft

#include "net/EpollPoller.h"
#include "util/Logger.h"
#include "net/Channel.h"
#include <errno.h>
#include <unistd.h>
#include <cstring>

using namespace MyKVRaft;

// 表示Channel在poller中的状态：未加入，已加入，已删除，与Channel::index_对应
const int KNew = -1;
const int KAdded = 1;
const int KDeleted = 2;

EpollPoller::EpollPoller(EventLoop *loop) : Poller(loop),
                                            epollfd_(::epoll_create1(EPOLL_CLOEXEC)),
                                            events_(KInitEventListSize)
{
    if (epollfd_ < 0)
        LOG_FATAL("epoll_create error:%d \n", errno);
}

EpollPoller::~EpollPoller()
{
    ::close(epollfd_);
}

Timestamp EpollPoller::poll(int timeoutMs, ChannelList *activeChannels)
{
    // 实际应该用LOG_DEBUG避免输出导致运行效率降低
    LOG_INFO("func=%s => fd total count:%lu \n", __FUNCTION__, channels_.size());

    int numEvents = ::epoll_wait(epollfd_, &(*events_.begin()), static_cast<int>(events_.size()), timeoutMs);
    int saveErrno = errno;
    Timestamp now(Timestamp::now());
    if (numEvents > 0)
    {
        LOG_INFO("%d events happend \n", numEvents);
        fillActiveChannels(numEvents, activeChannels);
        if (numEvents == events_.size())
        {
            events_.resize(events_.size() * 2);
        }
    }
    else if (numEvents == 0)
    {
        LOG_DEBUG("%s timeout! \n", __FUNCTION__);
    }
    else
    {
        if (saveErrno != EINTR)
        {
            errno = saveErrno;
            LOG_ERROR("EpollPoller::poll() err!");
        }
    }
    return now;
}

// 调用顺序：Channel::update(remove) => EventLoop::updateChannel(removeChannel) => Epoller::updatechannel(removeChannel)
void EpollPoller::updateChannel(Channel *channel)
{
    const int index = channel->index();
    LOG_INFO("func=%s => fd=%d events=%d index=%d \n", __FUNCTION__, channel->fd(), channel->events(), index);
    if (index == KNew || index == KDeleted)
    {
        if (index == KNew)
        {
            channels_[channel->fd()] = channel;
        }
        channel->set_index(KAdded);
        update(EPOLL_CTL_ADD, channel);
    }
    else
    {
        int fd = channel->fd();
        if (channel->isNoneEvent())
        {
            update(EPOLL_CTL_DEL, channel);
            channel->set_index(KDeleted);
        }
        else
        {
            update(EPOLL_CTL_MOD, channel);
        }
    }
}
void EpollPoller::removeChannel(Channel *channel)
{
    int fd = channel->fd();
    channels_.erase(fd);
    int index = channel->index();
    LOG_INFO("func=%s => fd=%d \n", __FUNCTION__, fd);
    if (index == KAdded)
    {
        update(EPOLL_CTL_DEL, channel);
    }
    channel->set_index(KNew);
}
// 触发事件的Channel填入发生的事件
void EpollPoller::fillActiveChannels(int numEvents, ChannelList *activeChannels) const
{
    for (int i = 0; i < numEvents; ++i)
    {
        Channel *channel = static_cast<Channel *>(events_[i].data.ptr);
        channel->set_revents(events_[i].events);
        activeChannels->push_back(channel);
    }
}
// 更新Channel,即epoll_ctl
void EpollPoller::update(int operation, Channel *channel)
{
    epoll_event event;
    memset(&event, 0, sizeof(event));
    event.events = channel->events();
    event.data.ptr = channel;
    int fd = channel->fd();
    if (::epoll_ctl(epollfd_, operation, fd, &event) < 0)
    {
        if (operation == EPOLL_CTL_DEL)
        {
            LOG_ERROR("epoll_ctl del error:%d \n", errno);
        }
        else
            LOG_FATAL("epoll_ctl add/mod error:%d \n", errno);
    }
}
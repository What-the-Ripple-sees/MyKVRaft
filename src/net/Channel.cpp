#include "net/Channel.h"
#include "net/EventLoop.h"
#include "util/Logger.h"
#include <sys/epoll.h>

using namespace MyKVRaft;

const int Channel::KNoneEvent = 0;
const int Channel::KReadEvent = EPOLLIN | EPOLLPRI;
const int Channel::KWriteEvent = EPOLLOUT;

Channel::Channel(EventLoop *loop, int fd) : loop_(loop),
                                            fd_(fd),
                                            events_(0),
                                            revents_(0),
                                            index_(-1),
                                            tied_(false)
{
}

Channel::~Channel()
{
}

//在TcpConnection::connectEstablished使用，延长TcpConnection对象生命周期(因为Channel的有部分回调函数是绑定的TcpConnection类的成员函数)
void Channel::tie(const std::shared_ptr<void> &obj)
{
    tie_ = obj;
    tied_ = true;
}

// 修改epoll里监听的事件
void Channel::update()
{
    loop_->updateChannel(this);
}

// 在对应的EventLoop中删除Channel
void Channel::remove()
{
    loop_->removeChannel(this);
}

void Channel::handleEvent(Timestamp timestamp)
{
    std::shared_ptr<void> guard;
    if (tied_)
    {
        guard = tie_.lock();
        if (guard)
            handleEventWithGuard(timestamp);
    }
    else
    {
        handleEventWithGuard(timestamp);
    }
}

//根据fd发生的具体事件调用对应的回调
void Channel::handleEventWithGuard(Timestamp receiveTime)
{
    LOG_INFO("channel handleEvent revents:%d\n",revents_);
    if ((revents_ & EPOLLHUP) && !(revents_ & EPOLLIN))
    {
        if (closeCallback_)
        {
            closeCallback_();
        }
    }
    if (revents_ & EPOLLERR)
    {
        if (errorCallback_)
        {
            errorCallback_();
        }
    }
    if (revents_ & (EPOLLIN | EPOLLPRI))
    {
        if (readCallback_)
            readCallback_(receiveTime);
    }
    if (revents_ & EPOLLOUT)
    {
        if (writeCallback_)
            writeCallback_();
    }
}
#include "net/EventLoop.h"
#include "util/Logger.h"
#include "net/Poller.h"
#include "net/Channel.h"
#include <cerrno>
#include <chrono>
#include <sys/eventfd.h>
#include <memory>
#include <utility>

using namespace MyKVRaft;

__thread EventLoop *t_loopThisThread = nullptr; // 用于防止一个线程创建多个EventLoop，__thread标识这个是一个线程内的变量

const int KpollTimeMs = 10000; // 定义默认的poller的IO复用接口的超时时间

int createEventfd()
{
    int evfd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (evfd < 0)
    {
        LOG_FATAL("eventfd create error:%d \n", errno);
    }
    return evfd;
}

EventLoop::EventLoop()
    : Looping_(false),
      quit_(false),
      threadId_(CurrentThread::tid()),
      poller_(Poller::newDefaultPoller(this)),
      wakeupFd_(createEventfd()),
      wakeupChannel_(new Channel(this, wakeupFd_)),
      currentActiveChannel_(nullptr),
      callingPengdingFunctors_(false)
{
    LOG_DEBUG("EventLoop created %p in thread %d \n", this, threadId_);
    if (t_loopThisThread)
    {
        LOG_FATAL("Another EventLoop %p exists in this thread %d", t_loopThisThread, threadId_);
    }
    else
    {
        t_loopThisThread = this;
    }

    // 设置wakeupFd_读事件加入监听
    wakeupChannel_->setReadCallback(std::bind(&EventLoop::handleRead, this));
    wakeupChannel_->enableReading();

    // 其他线程提前了最早到期时间时，打断正在等待的 epoll_wait。
    timerManager_.setWakeup([this] {
        if (!isInLoopThread())
            wakeup();
    });
}

EventLoop::~EventLoop()
{
    timerManager_.setWakeup(nullptr);
    wakeupChannel_->disableAll();
    wakeupChannel_->remove();
    ::close(wakeupFd_);
    t_loopThisThread = nullptr;
}

// 开启事件循环
void EventLoop::loop()
{
    Looping_ = true;
    quit_ = false;
    LOG_INFO("EventLoop %p start looping \n", this);

    while (!quit_)
    {
        activeChannels_.clear();

        // Poller监听哪些Channel上发生了事件，向EventLoop传回触发的Channel，通知其处理
        const int timeoutMs = timerManager_.nextTimeoutMs(KpollTimeMs);
        pollReturnTime_ = poller_->poll(timeoutMs, &activeChannels_);

        for( Channel *channel : activeChannels_ )
        {
            channel->handleEvent( pollReturnTime_ );
        }

        timerManager_.runExpired();

        // 执行当前EventLoop需要处理的回调操作
        /*
        例如mainLoop接收到新连接后需要将其交给subLoop监听:利用weakupfd_唤醒subloop，执行下面的回调（由mainloop事先注册好）完成新连接的事件注册
        */
        doPendingFunctors();
    }
    LOG_INFO("EventLoop %p exit. \n", this);
    Looping_ = false;
}

Timer::ptr EventLoop::runAt(Timestamp time, Functor cb)
{
    // 只在注册时将绝对时间换算为延时，之后使用单调时钟计时。
    const auto now = Timestamp::now().microSecondsSinceEpoch();
    const auto target = time.microSecondsSinceEpoch();
    const auto delay = std::chrono::microseconds(target > now ? target - now : 0);
    return runAfter(std::chrono::ceil<std::chrono::milliseconds>(delay).count(), std::move(cb));
}

Timer::ptr EventLoop::runAfter(uint64_t delayMs, Functor cb)
{
    return timerManager_.addTimer(delayMs, std::move(cb));
}

Timer::ptr EventLoop::runEvery(uint64_t intervalMs, Functor cb)
{
    return timerManager_.addTimer(intervalMs, std::move(cb), true);
}

bool EventLoop::cancel(const Timer::ptr &timer)
{
    return timer && timer->cancel();
}

// 退出事件循环:1.loop在自己的线程内调用；2.在其他线程调用
void EventLoop::quit()
{
    quit_ = true;
    if (!isInLoopThread())
    {
        wakeup();
    }
}

// 在当前Loop线程执行cb
void EventLoop::runInLoop(Functor cb)
{
    if (isInLoopThread())
    {
        cb();
    }
    else
    {
        queueInLoop(std::move(cb));
    }
}

// 把cb 放入队列里，唤醒loop所在线程，执行cb
void EventLoop::queueInLoop(Functor cb)
{
    {
        std::unique_lock<std::mutex> lock(mutex_);
        pendingFunctors_.emplace_back(std::move(cb));
    }
    /*
    **即使当前loop正在执行上一次doPendingFunctors()，
    **当收到新的回调时，也触发一次wakeup()，
    **等到上一次执行完后又回到epoll_wait时，触发wakeupFd_读事件，执行新的回调
    */
    if (!isInLoopThread() || callingPengdingFunctors_)
    {
        wakeup();
    }
}

// 唤醒loop所在线程
void EventLoop::wakeup()
{
    uint64_t one = 1;
    ssize_t n;
    do
    {
        n = ::write(wakeupFd_, &one, sizeof(one));
    } while (n < 0 && errno == EINTR);
    if (n != sizeof(one) && !(n < 0 && errno == EAGAIN))
    {
        LOG_ERROR("EventLoop::wakeup() writes %zd bytes instead of 8 \n", n);
    }
}

// 调用poller里的成员函数
void EventLoop::updateChannel(Channel *channel)
{
    poller_->updateChannel(channel);
}
void EventLoop::removeChannel(Channel *channel)
{
    poller_->removeChannel(channel);
}
bool EventLoop::hasChannel(Channel *channel)
{
    return poller_->hasChannel(channel);
}

void EventLoop::doPendingFunctors()
{
    std::vector<Functor> tmp_functors;
    callingPengdingFunctors_ = true;
    {
        std::unique_lock<std::mutex> lock(mutex_);
        tmp_functors.swap( pendingFunctors_ );
    }
    for( const Functor &functor : tmp_functors )
    {
        functor(); // 执行回调
    }
    callingPengdingFunctors_ = false;
}

void EventLoop::handleRead()
{
    uint64_t one = 1;
    ssize_t n = read(wakeupFd_, &one, sizeof(one));
    if (n != sizeof(one))
    {
        LOG_ERROR("EventLoop::handleRead() reads %ld bytes instead of 8", n);
    }
}

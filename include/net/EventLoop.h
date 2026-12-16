#pragma once
#include "util/NonCopyable.h"
#include "util/MyTimer.h"
#include "util/Timestamp.h"
#include "util/CurrentThread.h"
#include <functional>
#include <vector>
#include <atomic>
#include <sched.h>
#include <memory>
#include <mutex>

namespace MyKVRaft
{
    class Channel;
    class Poller;
    
    // 事件循环类 包含Channel(fd封装) epoll
    class EventLoop : noncopyable
    {
    public:
        using Functor = std::function<void()>;
        EventLoop();
        ~EventLoop();

        // 开启事件循环
        void loop();
        // 退出事件循环
        void quit();

        Timestamp pollReturnTime() const { return pollReturnTime_; }

        // 可跨线程注册，回调在当前 EventLoop 线程执行。相对时间单位为毫秒。
        Timer::ptr runAt(Timestamp time, Functor cb);
        Timer::ptr runAfter(uint64_t delayMs, Functor cb);
        Timer::ptr runEvery(uint64_t intervalMs, Functor cb);
        bool cancel(const Timer::ptr &timer);

        // 在当前Loop线程执行cb
        // TODO:使用权限太大，是否在同一个线程调用分开
        void runInLoop(Functor cb);
        // 把cb 放入队列里，唤醒loop所在线程，执行cb
        void queueInLoop(Functor cb);

        // 唤醒loop所在线程
        void wakeup();

        // 调用poller里的成员函数
        void updateChannel(Channel *channel);
        void removeChannel(Channel *channel);
        bool hasChannel(Channel *channel);

        bool isInLoopThread() const { return threadId_ == CurrentThread::tid(); }

    private:
        void handleRead();        // 用于wakeup()
        void doPendingFunctors(); // 执行回调

        using ChannelList = std::vector<Channel *>;
        std::atomic_bool Looping_;
        std::atomic_bool quit_;    // 标志事件循环退出
        const pid_t threadId_;     // loop的线程ID
        Timestamp pollReturnTime_; // poller返回事件发生的时间点
        std::unique_ptr<Poller> poller_;

        int wakeupFd_; // 当mainLoop获取一个新用户连接建立的Channel，选择一个subLoop，通过该wakeupFd_唤醒subLoop处理新连接加入
        std::unique_ptr<Channel> wakeupChannel_;
        TimerManager timerManager_;

        ChannelList activeChannels_;
        Channel *currentActiveChannel_;

        std::atomic_bool callingPengdingFunctors_; // 标识当前loop是否有需要执行的回调操作
        std::vector<Functor> pendingFunctors_;     // 存储loop需要执行的所有回调操作
        std::mutex mutex_;                         // 互斥访问pendingFunctors_
    };
} // namespace MyKVRaft

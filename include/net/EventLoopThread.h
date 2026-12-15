#pragma once

#include "util/NonCopyable.h"
#include "util/Thread.h"
#include <functional>
#include <mutex>
#include <condition_variable>
#include <string>

namespace MyKVRaft
{

    class EventLoop;
    class EventLoopThread
    {
    public:
        using ThreadInitCallback = std::function<void(EventLoop *)>;
        EventLoopThread(const ThreadInitCallback &cb = ThreadInitCallback(), const std::string &name = std::string());
        ~EventLoopThread();

        EventLoop *startLoop();

    private:
        void threadFunc_();

        EventLoop *loop_;
        bool exiting_;
        Thread thread_;
        std::mutex mutex_;
        std::condition_variable cond_;
        ThreadInitCallback callback_;
    };

} // namespace MyKVRaft

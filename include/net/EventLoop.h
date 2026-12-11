#pragma once

#include "util/NonCopyable.h"
#include "net/EventLoop.h"
namespace MyKVRaft
{
    namespace Net
    {
        class File;

        class EventLoop:noncopyable
        {
        friend class File;
        public:
            EventLoop();
            ~EventLoop();
            void run();
            void exit();

        private:
            int epollfd_;
            int wakeupfd_;
            std::mutex mutex_;

        };
    }
}
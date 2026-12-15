#pragma once

#include "util/NonCopyable.h"
#include "util/Timestamp.h"
#include <memory>
#include <functional>

namespace MyKVRaft
{
    class Timer : public std::enable_shared_from_this<Timer>
    {
        //friend class TimerManager;

    public:
        typedef std::shared_ptr<Timer> ptr;

        bool cancel();
        bool refresh();
        bool reset(uint64_t ms, bool from_now);

    private:
        Timer(uint64_t ms, std::function<void()> cb, bool recuring);
        Timer(uint64_t next);

        // 是否是循环定时器
        bool recurring_ = false;
        // 执行周期
        uint64_t ms_ = 0;
        // 精确的执行时间
        uint64_t next_ = 0;
        // 回调函数
        std::function<void()> cb_;

    private:
        struct Comparator
        {
            bool operator()(const Timer::ptr &lhs, const Timer::ptr &rhs) const;
        };
    };
} // namespace MyKVRaft

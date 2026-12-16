#pragma once

#include "util/NonCopyable.h"
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>

namespace MyKVRaft
{
    class TimerManager;

    // 句柄可跨线程使用。一次性定时器已触发、已取消或所属队列销毁后，操作返回 false。
    class Timer : public std::enable_shared_from_this<Timer>, noncopyable
    {
        friend class TimerManager;

    public:
        using ptr = std::shared_ptr<Timer>;

        bool cancel();
        bool refresh(); // 保持原周期，从现在重新计时
        // from_now 为 false 时，从本轮开始时间重新计算到期时间。
        bool reset(uint64_t ms, bool from_now);

    private:
        using Clock = std::chrono::steady_clock;
        struct Queue;

        Timer(const std::shared_ptr<Queue> &queue, uint64_t ms, bool recurring);
        bool reschedule(std::optional<uint64_t> ms, bool from_now);

        std::weak_ptr<Queue> queue_;
        const bool recurring_;
        uint64_t ms_;
        Clock::time_point next_;
    };

    class TimerManager : noncopyable
    {
        friend class EventLoop;

    public:
        TimerManager();
        // 空回调、零周期循环定时器或超出时钟范围的延时返回 nullptr。
        Timer::ptr addTimer(uint64_t ms, std::function<void()> cb, bool recurring = false);
        // 与 epoll_wait 一致，负数表示没有等待上限。
        int nextTimeoutMs(int maxWaitMs = -1) const;
        void runExpired(); // 仅由所属事件循环调用

    private:
        void setWakeup(std::function<void()> wakeup);
        std::shared_ptr<Timer::Queue> queue_;
    };
} // namespace MyKVRaft

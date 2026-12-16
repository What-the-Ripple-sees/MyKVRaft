#include "util/MyTimer.h"
#include <limits>
#include <map>
#include <mutex>
#include <utility>
#include <vector>

namespace MyKVRaft
{
    using namespace std::chrono;

    struct Timer::Queue
    {
        struct Comparator
        {
            bool operator()(const Timer::ptr &lhs, const Timer::ptr &rhs) const
            {
                if (lhs->next_ != rhs->next_)
                    return lhs->next_ < rhs->next_;
                return lhs.owner_before(rhs); // 同时到期的定时器也要分别保留
            }
        };

        // 队列拥有回调。执行时保留一份引用，允许回调取消自身且保留可变状态。
        using Callback = std::shared_ptr<std::function<void()>>;
        std::map<Timer::ptr, Callback, Comparator> timers;
        std::mutex mutex;
        std::function<void()> wakeup;

        Clock::time_point earliest() const
        {
            return timers.empty() ? Clock::time_point::max() : timers.begin()->first->next_;
        }

        void notifyIfEarlier(Clock::time_point previous)
        {
            if (wakeup && earliest() < previous)
                wakeup();
        }
    };

    static bool fitsDelay(steady_clock::time_point start, uint64_t ms)
    {
        auto remaining = steady_clock::time_point::max() - start;
        return ms <= static_cast<uint64_t>(duration_cast<milliseconds>(remaining).count());
    }

    Timer::Timer(const std::shared_ptr<Queue> &queue, uint64_t ms, bool recurring)
        : queue_(queue), recurring_(recurring), ms_(ms)
    {
    }

    bool Timer::cancel()
    {
        auto queue = queue_.lock();
        if (!queue)
            return false;

        // 在锁外释放回调，避免其捕获对象的析构函数再次操作定时器时死锁。
        Queue::Callback cb;
        std::lock_guard<std::mutex> lock(queue->mutex);
        auto it = queue->timers.find(shared_from_this());
        if (it == queue->timers.end())
            return false;
        cb = std::move(it->second);
        queue->timers.erase(it);
        return true;
    }

    bool Timer::refresh()
    {
        return reschedule(std::nullopt, true);
    }

    bool Timer::reset(uint64_t ms, bool from_now)
    {
        return reschedule(ms, from_now);
    }

    bool Timer::reschedule(std::optional<uint64_t> ms, bool from_now)
    {
        auto queue = queue_.lock();
        if (!queue)
            return false;

        std::lock_guard<std::mutex> lock(queue->mutex);
        auto it = queue->timers.find(shared_from_this());
        if (it == queue->timers.end())
            return false;

        const auto start = from_now ? Clock::now() : next_ - milliseconds(ms_);
        const auto delay = ms.value_or(ms_);
        if ((recurring_ && delay == 0) || !fitsDelay(start, delay))
            return false;

        const auto previous = queue->earliest();
        auto node = queue->timers.extract(it); // 修改排序依据前先从队列取出
        ms_ = delay;
        next_ = start + milliseconds(ms_);
        queue->timers.insert(std::move(node));
        queue->notifyIfEarlier(previous);
        return true;
    }

    TimerManager::TimerManager() : queue_(std::make_shared<Timer::Queue>()) {}

    void TimerManager::setWakeup(std::function<void()> wakeup)
    {
        std::lock_guard<std::mutex> lock(queue_->mutex);
        queue_->wakeup = std::move(wakeup);
    }

    Timer::ptr TimerManager::addTimer(uint64_t ms, std::function<void()> cb, bool recurring)
    {
        const auto now = Timer::Clock::now();
        if (!cb || (recurring && ms == 0) || !fitsDelay(now, ms))
            return nullptr;

        Timer::ptr timer(new Timer(queue_, ms, recurring));
        timer->next_ = now + milliseconds(ms);
        auto callback = std::make_shared<std::function<void()>>(std::move(cb));
        std::lock_guard<std::mutex> lock(queue_->mutex);
        const auto previous = queue_->earliest();
        queue_->timers.emplace(timer, std::move(callback));
        queue_->notifyIfEarlier(previous);
        return timer;
    }

    int TimerManager::nextTimeoutMs(int maxWaitMs) const
    {
        std::lock_guard<std::mutex> lock(queue_->mutex);
        if (queue_->timers.empty())
            return maxWaitMs;
        if (maxWaitMs < 0)
            maxWaitMs = std::numeric_limits<int>::max();
        const auto remaining = queue_->earliest() - Timer::Clock::now();
        if (remaining <= Timer::Clock::duration::zero())
            return 0;
        // 向上取整，避免不足 1ms 时反复进行非阻塞轮询。
        const auto wait = ceil<milliseconds>(remaining).count();
        return wait < maxWaitMs ? static_cast<int>(wait) : maxWaitMs;
    }

    void TimerManager::runExpired()
    {
        const auto now = Timer::Clock::now();
        std::vector<Timer::ptr> expired;
        {
            std::lock_guard<std::mutex> lock(queue_->mutex);
            for (const auto &entry : queue_->timers)
            {
                if (entry.first->next_ > now)
                    break;
                expired.push_back(entry.first);
            }
        }

        for (const auto &timer : expired)
        {
            Timer::Queue::Callback cb;
            {
                std::lock_guard<std::mutex> lock(queue_->mutex);
                // 前面的回调可能取消或推迟了同一批中的其他定时器。
                auto it = queue_->timers.find(timer);
                if (it == queue_->timers.end() || timer->next_ > now)
                    continue;

                cb = it->second;
                auto node = queue_->timers.extract(it);
                // 先安排下一轮，回调中即可取消或重置自身。错过多个周期只触发一次。
                if (timer->recurring_ && fitsDelay(now, timer->ms_))
                {
                    timer->next_ = now + milliseconds(timer->ms_);
                    queue_->timers.insert(std::move(node));
                }
            }
            (*cb)();
        }
    }
} // namespace MyKVRaft

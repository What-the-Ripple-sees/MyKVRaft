#include "util/MyTimer.h"
#undef NDEBUG
#include <cassert>
#include <limits>
#include <thread>
#include <vector>

using namespace MyKVRaft;
using namespace std::chrono_literals;

int main()
{
    TimerManager timers;
    assert(timers.nextTimeoutMs() == -1);
    assert(timers.nextTimeoutMs(1000) == 1000);
    assert(!timers.addTimer(1, {}));
    assert(!timers.addTimer(0, [] {}, true));
    assert(!timers.addTimer(std::numeric_limits<uint64_t>::max(), [] {}));
    auto longWait = timers.addTimer(1ULL << 32, [] {});
    assert(timers.nextTimeoutMs() == std::numeric_limits<int>::max());
    assert(longWait->cancel());

    int count = 0;
    auto once = timers.addTimer(0, [&] { ++count; });
    assert(timers.nextTimeoutMs(1000) == 0);
    timers.runExpired();
    timers.runExpired();
    assert(count == 1);
    assert(!once->cancel() && !once->refresh() && !once->reset(0, false));

    // 同一批次中，前一个回调可以取消另一个定时器，也可以安排下一批任务。
    Timer::ptr other;
    timers.addTimer(0, [&] {
        assert(other->cancel());
        timers.addTimer(0, [&] { ++count; });
    });
    std::this_thread::sleep_for(2ms);
    other = timers.addTimer(0, [] { assert(false); });
    timers.runExpired();
    assert(count == 1 && !other->cancel());
    timers.runExpired();
    assert(count == 2);

    auto delayed = timers.addTimer(0, [&] { ++count; });
    std::this_thread::sleep_for(5ms);
    assert(delayed->reset(2, false)); // 原起点加 2ms，已经到期
    assert(timers.nextTimeoutMs(1000) == 0);
    assert(delayed->reset(10000, true));
    assert(delayed->refresh());
    assert(timers.nextTimeoutMs(1000) == 1000);
    assert(delayed->reset(0, true));
    timers.runExpired();
    assert(count == 3);

    Timer::ptr repeating;
    repeating = timers.addTimer(2, [&, calls = 0]() mutable {
        ++count;
        if (++calls == 2)
            assert(repeating->cancel());
    }, true);
    assert(!repeating->reset(0, true));
    for (int i = 0; i < 3; ++i)
    {
        std::this_thread::sleep_for(5ms);
        timers.runExpired();
    }
    assert(count == 5);

    // 取消和触发竞争时，每个一次性任务只能有一种结果。
    std::vector<Timer::ptr> batch;
    int fired = 0;
    int canceled = 0;
    for (int i = 0; i < 1000; ++i)
        batch.push_back(timers.addTimer(0, [&] { ++fired; }));
    std::thread worker([&] {
        for (const auto &timer : batch)
            if (timer->cancel())
                ++canceled;
    });
    timers.runExpired();
    worker.join();
    assert(fired + canceled == 1000);
    assert(timers.nextTimeoutMs() == -1);

    Timer::ptr orphan;
    {
        TimerManager temporary;
        orphan = temporary.addTimer(100, [] {});
    }
    assert(!orphan->cancel() && !orphan->refresh() && !orphan->reset(1, true));
}

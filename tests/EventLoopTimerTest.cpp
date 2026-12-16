#include "net/EventLoop.h"
#undef NDEBUG
#include <cassert>
#include <future>
#include <thread>

using namespace MyKVRaft;
using namespace std::chrono_literals;

int main()
{
    EventLoop loop;
    int ticks = 0;
    bool atFired = false;
    const auto target = Timestamp::now().microSecondsSinceEpoch() + 20000;
    loop.runAt(Timestamp(target), [&] {
        assert(Timestamp::now().microSecondsSinceEpoch() >= target);
        atFired = true;
        if (ticks == 3)
            loop.quit();
    });
    Timer::ptr periodic;
    periodic = loop.runEvery(5, [&] {
        assert(loop.isInLoopThread());
        if (++ticks == 3)
        {
            assert(loop.cancel(periodic));
            if (atFired)
                loop.quit();
        }
    });
    loop.loop();
    assert(ticks == 3 && atFired);

    // 让事件循环先进入长等待，再从其他线程插入更早的任务、提前已有任务。
    std::promise<void> started;
    std::promise<void> inserted;
    auto ready = started.get_future();
    auto first = inserted.get_future();
    loop.runAt(Timestamp(), [&] { started.set_value(); });
    auto late = loop.runAfter(10000, [&] {
        assert(loop.isInLoopThread());
        loop.quit();
    });
    std::thread worker([&] {
        ready.wait();
        std::this_thread::sleep_for(20ms);
        loop.runAfter(5, [&] {
            assert(loop.isInLoopThread());
            inserted.set_value();
        });
        first.wait();
        std::this_thread::sleep_for(20ms);
        assert(late->reset(5, true));
    });
    loop.loop();
    worker.join();
    assert(!late->cancel());
}

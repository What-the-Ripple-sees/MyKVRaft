基于KV存储的raft算法实现尝试

## 网络库定时器

`EventLoop` 支持跨线程注册定时器，回调在所属事件循环线程中执行。相对延时和周期均以毫秒为单位。

```cpp
#include "net/EventLoop.h"
#include <iostream>

int main()
{
    MyKVRaft::EventLoop loop;
    auto tick = loop.runEvery(1000, [] { std::cout << "tick\n"; });
    loop.runAfter(3500, [&] {
        loop.cancel(tick);
        loop.quit();
    });
    loop.loop();
}
```

- `runAt(Timestamp, cb)` 接受 Unix 纪元以来的微秒时间戳。注册时将其换算为延时，后续用单调时钟计时。已到期的任务和 `runAfter(0, cb)` 都在事件循环中异步执行。
- `runEvery(ms, cb)` 每轮从本次到期检查时刻重新计时，错过多个周期只回调一次。空回调、零周期或超出时钟范围的延时会返回空指针。
- 队列持有定时器，丢弃句柄不会取消任务。`timer->cancel()` 取消后续触发，已开始执行的回调会继续运行。
- `timer->refresh()` 按原间隔从现在重新计时。`timer->reset(ms, true)` 从现在计算新间隔，`timer->reset(ms, false)` 从本轮的起点计算。已取消、一次性触发完毕或所属循环已销毁的句柄返回 `false`。

在 Linux 下构建并运行定时器测试

```sh
cmake -S . -B build -DBUILD_TESTING=ON
cmake --build build --target timer_test event_loop_timer_test
ctest --test-dir build --output-on-failure
```

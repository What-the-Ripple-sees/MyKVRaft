基于KV存储的raft算法实现尝试

## TCP 客户端

以下示例连接 `example/testnet/testServer.cpp` 中监听 8000 端口的回显服务。服务端返回消息后关闭写端，客户端收到断开通知后退出。

```cpp
#include "net/EventLoop.h"
#include "net/TcpClient.h"
#include <iostream>

int main()
{
    using namespace MyKVRaft;
    EventLoop loop;
    TcpClient client(&loop, InetAddress(8000, "127.0.0.1"), "echo");
    client.setConnectionCallback([&](const TcpConnectionPtr &conn) {
        if (conn->connected())
            conn->send("hello\n");
        else
            loop.quit();
    });
    client.setMessageCallback([](const TcpConnectionPtr &, Buffer *buf, Timestamp) {
        std::cout << buf->retrieveAllAsString();
    });
    client.connect();
    loop.loop();
}
```

- 在首次 `connect()` 前配置回调。每次建连最多等待 10 秒，失败后从 100 毫秒开始重试，间隔逐次加倍，上限为 5 秒。`setConnectErrorCallback` 可以获取每次失败的错误码。
- `enableRetry()` 开启已建立连接意外断开后的自动重连。`disconnect()` 停止重试并在发送缓冲区排空后半关闭写端，`stop()` 停止重试并立即断开。重连后不会自动重发旧连接的数据。
- `connection()` 可跨线程获取当前连接，尚未连上或已断开时返回空指针。跨线程调用 `send()` 会复制消息并保留连接到任务执行时。请让 `EventLoop` 的生命周期覆盖客户端及其清理任务。
- 单独使用 `Connector` 时需要用 `std::make_shared` 创建实例。成功回调接收已连接的文件描述符和本地地址，并接管描述符的所有权。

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

## Linux 下构建并运行测试

```sh
cmake -S . -B build -DBUILD_TESTING=ON
cmake --build build --target timer_test event_loop_timer_test tcp_client_test
ctest --test-dir build --output-on-failure
```

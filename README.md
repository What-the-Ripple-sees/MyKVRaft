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

## Linux 构建与测试

需要 C++17、CMake、`protoc` 和配套的 Protobuf C++ 头文件及运行库。已验证 Ubuntu 22.04、GCC 11.4、CMake 3.22 和 Protobuf 3.14。生成的消息类位于 `build/proto/`，库位于 `build/lib/`，TCP 示例位于 `build/bin/`。

```sh
cmake -S . -B build -DBUILD_TESTING=ON
cmake --build build -j2
ctest --test-dir build --output-on-failure
./build/example/testrpc/rpc_demo
```

## Protobuf RPC

[示例](example/testrpc/main.cpp) 启动回环服务，执行 Add 和二进制 Echo。[协议文件](proto/) 定义消息结构，[RpcProtocol.h](include/rpc/RpcProtocol.h) 定义方法编号、状态码和帧。每条消息以 28 字节大端帧头开头，魔数为 `MKRP`，版本为 1，正文上限为 16 MiB。完整字段布局见 [开发记录](TODO.md)。

- 在 `RpcServer::start()` 前调用 `dispatcher().bind<Request, Response>()` 注册方法。异步处理函数按值保存请求和完成回调，处理结束后调用 `done(response, error)`。
- 在连接成功通知中通过 `RpcClient::asyncCall<Response>()` 或服务代理发起请求。默认超时 3 秒，每条通道默认最多挂起 1024 个调用。用返回的请求编号调用 `cancel(id)`。回调在所属事件循环执行，先检查 `RpcController::error`，再检查业务结果。
- 在所属线程创建和销毁通道，事件循环应覆盖通道和服务的整个生命周期。超时、取消和断线不会撤销服务端操作。重连只恢复连接，业务层决定是否重试。

### RPC 业务线程池

每个 `RpcServer` 有独立的 [RpcWorkerPool](include/rpc/RpcWorkerPool.h)，创建服务时可指定上限。直接使用原有的双参数构造函数时采用以下默认值。

```cpp
MyKVRaft::rpc::RpcServer::Options options;
options.maxThreads = 4;                         // 每个服务端的业务线程上限
options.maxQueued = 256;                        // 等待执行的任务数上限
options.maxQueuedBytes = 64 * 1024 * 1024;      // 排队消息体的累计字节上限
options.idleTimeout = std::chrono::seconds(30);
MyKVRaft::rpc::RpcServer server(&loop, MyKVRaft::InetAddress(9000), options);
```

- 启动时工作线程数为零。IO 线程负责拆帧，工作线程执行方法查找、Protobuf 解析和业务回调。待处理的任务多于空闲线程时按需增添线程。到达上限后排队，队列满时直接回复 `OVERLOADED`。空闲线程超时退出，下次请求可重新创建。
- `server.workerStats()` 返回存活线程数、忙碌线程数、排队任务数和排队字节数。队列限制不包含已开始执行的任务和处理函数另行提交的异步操作。配置项都须为正数。
- 同一条连接的处理函数可以并发执行，回复按 RequestId 匹配。业务共享数据需要同步。Raft 和 KV 在池中解析和校验请求，再将涉及共识状态的操作交给节点专属的 Raft 逻辑线程串行执行。`RaftService` 构造函数的最后一个参数可传入同一组选项。
- 完成回调将响应投递到原连接的 IO 线程，连接已关闭时丢弃。应在所属 IO 线程销毁服务，析构时等待已接收的任务执行完毕。业务任务不能同步等待该 IO 线程，捕获的资源须覆盖任务生命周期。

## Raft 专属逻辑线程

每次成功启动节点都会创建一条名为 `raft-<节点 ID>` 的线程。多个节点可以共用网络 EventLoop，互不共用状态机执行线程。具体实现见 [RaftThread.cpp](src/raft/RaftThread.cpp) 和 [RaftCore.h](src/raft/RaftCore.h)。

| 执行位置 | 职责 |
|---|---|
| IO EventLoop | TCP 读写、拆帧、RPC 响应匹配、请求超时、用户完成回调 |
| RPC 业务线程池 | 解析和校验请求、编码 KV 命令、分发普通服务 |
| 节点逻辑线程 | 选举和心跳定时器、投票、日志复制与提交、状态机应用、快照生成和恢复 |

- 在 IO 线程创建、启动和销毁节点。节点停止时拒绝新任务，排空已接收的任务，结束尚未提交的回调并等待逻辑线程退出。网络循环必须覆盖节点的生命周期。
- `campaign()` 异步发起选举。`propose(command, done)` 和 `compact(done)` 的返回值表示是否成功入队。返回 false 时不会调用回调。成功入队后，最终结果由 IO 线程执行回调。需要在快照生成后执行的操作应放在 `compact` 回调中。状态查询返回各字段的原子读数。
- 外部任务队列限制为 4096 个任务和 64 MiB 消息体，节点间在途 RPC 的应答可以继续入队。队列满时拒绝新提案或返回 `OVERLOADED`。
- `StateMachine::apply/save/restore` 在同一条逻辑线程执行。慢操作会推迟本节点后续心跳和选举。实现状态机时应避免同步等待 IO 线程或其他依赖本节点的操作。
- `ctest --test-dir build -R raft_thread --output-on-failure` 会暂停一个节点的状态机，检查同一 IO 循环上的 TCP Echo 和另一节点的快照恢复、日志应用能否继续完成。

## 三节点 KV 示例

在三个终端分别运行下列命令。节点 ID 从 1 开始，指向共同地址列表中的位置。示例用于本机测试，通信未配置认证或加密。

```sh
./build/example/testrpc/kv_demo node 1 127.0.0.1:9101 127.0.0.1:9102 127.0.0.1:9103
./build/example/testrpc/kv_demo node 2 127.0.0.1:9101 127.0.0.1:9102 127.0.0.1:9103
./build/example/testrpc/kv_demo node 3 127.0.0.1:9101 127.0.0.1:9102 127.0.0.1:9103
```

在第四个终端访问任一节点。若输出 `RESULT NOT_LEADER`，等待选举结束并将地址换成其他节点。写入命令末尾的两个数字是客户端 ID 和请求序号，均为正整数。

```sh
demo=./build/example/testrpc/kv_demo
peer=127.0.0.1:9101
"$demo" put "$peer" fruit apple 21 1
"$demo" append "$peer" fruit pie 21 2
"$demo" append "$peer" fruit pie 21 2
"$demo" get "$peer" fruit
```

相同写请求重试时保留两个数字，读回应为 `RESULT OK applepie`。同一标识用于不同写入会返回 `CONFLICT`。命令行示例接收文本参数，C++ 接口支持含零字节的键和值。

**实现边界**　一个节点使用一条独立的 Raft 逻辑线程。读和写都进日志并等待多数派确认。调用 `RaftService::compact()` 可生成内存快照，按 64 KiB 分块传输，当前快照上限为 64 MiB。去重记录随快照传输，尚无自动淘汰。任期、投票、日志和快照均未持久化。可测试单节点离线和剩余多数派换主，请勿以相同节点 ID 和空状态重新加入正在运行的集群。

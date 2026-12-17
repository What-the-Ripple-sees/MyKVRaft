# MyKVRaft RPC 开发计划

在现有 C++17 网络库上实现异步 RPC，供 Raft 节点和 KV 客户端使用。沿用 TCP 长连接、固定帧头和请求编号。用 Protobuf 定义请求与响应，由 `protoc` 生成 C++ 消息类，框架负责拆包、分发、并发调用和超时处理。

**当前进度**　第一至第九阶段已完成。新增 Raft 专属逻辑线程后，15 项 CTest 在原生 Linux 下各重复 5 次，全部通过。三个独立进程验证了自动选举、换主后读取、重复追加去重和继续写入。构建与运行见 [README](README.md)。

**范围**　Raft 使用内存日志与内存快照。每个节点的专属逻辑线程串行执行 Raft 状态变更。节点掉线后可由剩余多数派继续服务，进程重启恢复需要持久化支持。

| 阶段 | 开发任务 | 验收目标 |
|---|---|---|
| 1 | TCP 客户端与连接管理 | 原生 Linux 下完成重连、跨线程发送和连接清理 |
| 2 | Protobuf 构建与消息定义 | 从干净的构建目录生成 C++ 代码，通过消息往返测试 |
| 3 | RPC 帧与消息编解码 | 正确处理半包、粘包、空消息和非法输入 |
| 4 | 服务注册与分发 | 按稳定编号选取对应的 Protobuf 请求和响应类型 |
| 5 | RPC 服务端 | 通过 TCP 调用 Add 和 Echo，单次参数错误不影响后续请求 |
| 6 | 异步客户端与服务代理 | 同一连接上并发调用，正确匹配乱序响应 |
| 7 | 超时、取消与断线清理 | 每个请求只完成一次，释放定时器和回调 |
| 8 | Raft 节点通信 | 三节点交换投票、心跳、批量日志和分块快照 |
| 9 | KV 客户端与服务 | 读写二进制数据，重试写请求时避免重复执行 |

## 1. TCP 客户端与连接管理

- [x] [Connector](src/net/Connector.cpp) 使用非阻塞连接，通过可写事件和 `SO_ERROR` 判断结果，检查自连接并移交已连接的文件描述符。
- [x] 复用 [EventLoop](src/net/EventLoop.cpp) 定时器。单次建连最多等待 10 秒，失败后从 100 ms 开始重试，间隔逐次翻倍，最大 5 秒。
- [x] [TcpClient](include/net/TcpClient.h) 支持主动连接、优雅断开、立即停止、连接状态回调和可选的断线自动重连。
- [x] [TcpConnection](src/net/TcpConnection.cpp) 的跨线程发送任务持有连接和消息副本，执行前再次检查连接状态。
- [x] [TcpClientTest](tests/TcpClientTest.cpp) 覆盖拒绝连接、重试、断线重连、跨线程发送二进制消息、停止和析构。
- [x] 在 Ubuntu 22.04.5 上通过原生 Linux 验证。`timer_queue`、`event_loop_timer` 和 `tcp_client` 各重复 20 次，60 次全部通过。使用 `strace` 确认了 `epoll_wait` 和跨线程 `eventfd` 唤醒。

```sh
cmake -S . -B build -DBUILD_TESTING=ON
cmake --build build -j2
ctest --test-dir build --output-on-failure
```

## 2. Protobuf 构建与消息定义

- [x] 在 [根 CMakeLists.txt](CMakeLists.txt) 中使用 `find_package(Protobuf REQUIRED)`。确认 `protoc`、头文件和运行库版本一致。当前验证环境为 Ubuntu 22.04、CMake 3.22.1、Protobuf 3.14.0。
- [x] 新建 `proto/`，先加入 `test_service.proto`。用 `protobuf_generate_cpp` 生成 `.pb.h` 和 `.pb.cc`，将生成文件编入 `myproto`，公开构建目录和 `protobuf::libprotobuf` 链接依赖。只提交源协议文件，生成文件留在构建目录。
- [x] 调整 [src/CMakeLists.txt](src/CMakeLists.txt)，限定 `mynet` 只编译 `src/net/` 和 `src/util/`。在 `include/rpc/`、`src/rpc/` 实现 RPC，建立 `myrpc`，链接 `mynet` 和 `myproto`。保持网络库独立于 Protobuf。
- [x] 使用 `proto3` 和包名 `mykvraft.test`。按下表定义首批消息。字段号仅在所属消息内有效，删除字段时用 `reserved` 保留旧编号和名称。新增字段要兼容旧端缺省值。
- [x] 在 [tests/CMakeLists.txt](tests/CMakeLists.txt) 注册 `protobuf_message_test`，后续各阶段的测试也接入 CTest。

| 方法 | 请求消息与字段 | 响应消息与字段 |
|---|---|---|
| Add | `AddRequest` 含 `sint32 a = 1`、`sint32 b = 2` | `AddResponse` 含 `sint64 sum = 1` |
| Echo | `EchoRequest` 含 `bytes data = 1` | `EchoResponse` 含 `bytes data = 1` |

**验收**　从空构建目录编译，修改协议后能自动重新生成并编译。用 `SerializeToString` 和 `ParseFromArray` 验证负数、整数边界、默认值、空字节串和内嵌零字节。用新旧两版样例验证新增字段的兼容性，比较解析后的字段值。

## 3. RPC 帧与消息编解码

- [x] 在 `RpcProtocol.h` 中定义下表的 28 字节帧头。多字节头字段按网络字节序读写。消息体直接使用对应 Protobuf 消息的序列化结果，`BodyLength` 记录实际字节数。
- [x] `RpcCodec` 基于 [Buffer](include/util/Buffer.h) 增量拆包。头不足时等待，头完整后先检查魔数、版本、类型、标志和长度。收齐整帧后再消费数据，循环处理剩余帧。
- [x] 消息体上限为 16 MiB。发送前用 `ByteSizeLong()` 检查大小，接收时在分配内存和转换为 `int` 前校验长度。允许默认值消息编码为零字节。
- [x] 帧头非法或长度超限时关闭连接。完整请求的消息体解析失败时返回 `DESERIALIZE_ERROR`，业务字段不合法时返回 `INVALID_REQUEST`。错误响应使用非零状态码和空消息体，客户端先检查状态码再解析成功响应。

| 字节偏移 | 字段 | 字节数 | 含义 |
|---:|---|---:|---|
| 0 | Magic | 4 | 协议标识 |
| 4 | Version | 1 | 协议版本 |
| 5 | MessageType | 1 | 1 请求，2 响应，预留 3 探活请求、4 探活响应 |
| 6 | Flags | 2 | 预留标志，第一版置零 |
| 8 | RequestId | 8 | 请求编号，响应原样返回 |
| 16 | ServiceId | 2 | 服务编号 |
| 18 | MethodId | 2 | 方法编号 |
| 20 | StatusCode | 4 | 请求置零，响应填写 RPC 状态码 |
| 24 | BodyLength | 4 | 仅计算消息体的字节数 |

**验收**　`rpc_codec` 覆盖逐字节输入、头部截断、消息体截断、多帧拼接、完整帧后跟半帧、零长度、恰好 16 MiB 和超限长度。验证每个完整帧只交付一次，残缺帧保留在缓冲区。

## 4. 服务注册与分发

- [x] 维护客户端和服务端共用的服务号、方法号。编号独立于 Protobuf 字段号和声明顺序，已发布的编号不复用。
- [x] 实现 `RpcDispatcher`，按 `(ServiceId, MethodId)` 注册请求类型、响应类型和处理函数。用模板将生成的消息类绑定到处理函数，启动监听前拒绝重复注册。
- [x] 分发时先查找方法，再将完整消息体解析为对应请求，校验业务字段后调用处理函数。完成回调序列化响应并检查返回值。异步处理期间保留消息对象，避免引用已被消费的接收缓冲区。
- [x] 统一使用第 7 节的状态码，区分未知服务、未知方法、解析失败、业务校验失败和响应序列化失败。

| ServiceId | 服务 | MethodId 与方法 |
|---:|---|---|
| 1 | RaftService | 1 RequestVote，2 AppendEntries，3 InstallSnapshot |
| 2 | KvService | 1 Get，2 Put，3 Append |
| 3 | TestService | 1 Add，2 Echo |

**验收**　`rpc_dispatcher` 在无网络环境下调用 Add 和 Echo。重复注册、未知编号、长度字段损坏的 Protobuf 请求均有明确错误，非法请求不进入业务函数。

## 5. RPC 服务端

- [x] 用 `RpcServer` 封装 [TcpServer](include/net/TcpServer.h)，在消息回调中通过 `RpcCodec` 拆帧，把完整请求交给 `RpcDispatcher`。
- [x] 在 `example/testrpc/` 实现 `TestService`。Add 先扩展到 64 位再相加，Echo 按字节原样返回。响应沿用请求的 RequestId、ServiceId 和 MethodId。
- [x] 简单处理函数可在 IO 线程执行。耗时任务交给业务线程，完成后回到原连接的 `EventLoop` 发送响应。原连接已关闭时丢弃结果。

**验收**　`rpc_server` 通过回环 TCP 验证 Add(10, 20) 返回 30，Echo 保留内嵌零字节。同一连接依次发送损坏的 Protobuf 消息和合法请求，分别收到错误响应和正确结果。

## 6. 异步客户端与服务代理

- [x] 每个远端节点使用一个 `RpcChannel`，管理 [TcpClient](include/net/TcpClient.h)、连接代次、64 位 RequestId 和待处理请求表。
- [x] 实现类型化的 `RpcClient::asyncCall`。序列化请求成功后，先登记请求再发送。记录来源连接、服务号、方法号、响应解析函数和完成回调。序列化失败立即返回错误。
- [x] 响应到达时校验连接代次和三个编号。按登记的类型解析成功响应，解析失败只结束对应请求。忽略重复、迟到及旧连接的响应。
- [x] 用生成的消息类实现轻量的 `TestStub`，封装 Add、Echo 的编号和参数类型。服务代理复用自有 TCP 通道。

**验收**　`rpc_integration` 在一条 TCP 长连接上并发发送 Add 和 Echo，服务端按逆序返回。验证响应各归其主，错误响应不会被当成默认值成功消息，最终请求表为空。

## 7. 超时、取消与断线清理

- [x] 定义 `RpcController` 和 `RpcError`，记录请求编号、截止时间、远端地址、错误码、错误信息和取消状态。
- [x] 用 `EventLoop::runAfter()` 注册请求超时。通过 `runInLoop()` 或 `queueInLoop()` 将请求表的所有修改集中到所属 IO 线程。
- [x] 响应、超时、主动取消和连接断开共用一条完成路径。先移除记录，再取消定时器，最后执行用户回调。找不到记录时直接返回。
- [x] 断线时结束该连接上的全部请求。允许恢复连接，禁止框架自动重发业务请求。超时后服务端可能已经执行了操作。
- [x] 限制每条连接的待处理请求数，结合发送缓冲区高水位回调控制积压。禁止在负责收取响应的 IO 线程阻塞等待 RPC 结果。

| 状态码 | 含义 |
|---|---|
| 0 | OK |
| 1、2 | SERVICE_NOT_FOUND、METHOD_NOT_FOUND |
| 3、4 | SERIALIZE_ERROR、DESERIALIZE_ERROR |
| 5、6、7 | TIMEOUT、CONNECTION_CLOSED、CONNECTION_FAILED |
| 8、9 | INVALID_REQUEST、SERVER_ERROR |
| 10、11 | CANCELED、OVERLOADED |

**验收**　`rpc_timeout` 覆盖正常返回、超时后响应、主动取消、响应与断线竞争、重连及过载。每个请求只完成一次，结束后无残留记录或定时器。

## 8. Raft 节点通信

- [x] 新增 `proto/raft.proto` 并纳入 `myproto`。定义 `RaftService` 和 `RaftStub`，复用第 4 节编号。用静态配置维护节点 ID、IP 和端口，每个节点启动一个服务端，为其他节点各建一条通道。
- [x] 定义 RequestVote 请求与响应。任期和日志索引用 `uint64`，候选节点 ID 用 `uint32`。请求携带任期、候选节点 ID、最后日志索引和任期，响应携带任期与 `bool vote_granted`。
- [x] 定义 AppendEntries。请求包含任期、领导者 ID、前一日志索引和任期、`repeated LogEntry entries` 与提交索引。日志项包含任期、索引和 `bytes command`。空列表表示心跳，响应包含任期和复制结果。
- [x] 定义 InstallSnapshot。请求包含任期、领导者 ID、快照标识、最后包含的日志索引和任期、偏移量、`bytes data` 和结束标记。按完整请求的序列化大小限制分块，校验偏移量和重组结果，响应携带任期和下一期望偏移量。
- [x] 将请求和响应提交给节点的 Raft 专属逻辑线程，串行更新任期、投票、日志和复制进度。由 Raft 层决定重试策略。

**验收**　`raft_rpc` 用三个本地节点验证投票、心跳、批量日志和分块快照，模拟单节点离线和恢复。`raft_failover` 验证领导者下线后重新选举和提交。拒绝投票时 RPC 状态仍为 OK，业务字段 `vote_granted` 为 false。

## 9. KV 客户端与服务

- [x] 新增 `proto/kv.proto`，定义 Get、Put、Append 的请求与响应。键和值使用 `bytes`，响应区分成功、键不存在和非领导者等业务结果。
- [x] 实现 `KvService` 和 `KvStub`。写请求携带稳定的客户端 ID 和业务请求序号，将写命令序列化后交给 Raft，待提交并应用后返回结果。
- [x] 重试保留原业务请求序号，每次 RPC 使用独立的 RequestId。状态机记录已执行的写请求和结果，快照恢复时一并恢复去重信息。

**验收**　`kv_rpc` 验证 Put、Append、Get 的二进制数据往返。模拟写入成功后响应丢失，重试相同的 Append，确认值只追加一次。

## RPC 业务线程池

- [x] IO 线程负责拆帧和发送，业务线程执行 RPC 分发、Protobuf 解析及处理函数。Raft 和 KV 的共享状态由节点专属逻辑线程串行更新。
- [x] 按需创建线程，支持设置最大线程数、空闲超时、排队任务数和排队字节数。超出队列限制时返回 `OVERLOADED`。
- [x] `rpc_worker_pool` 验证慢请求不阻塞 IO、扩容上限、过载处理、空闲退出、再次启动、异常响应和析构时排空任务。

## Raft 专属逻辑线程

- [x] 通过有界任务队列投递提案和节点 RPC，已发出请求的应答回到逻辑线程处理。用户完成回调投递到 IO 线程。
- [x] 每个节点独立驱动心跳与选举定时器，串行执行状态机应用、快照生成和恢复，关闭时回收逻辑线程。
- [x] `raft_thread` 验证阻塞期间的 IO 可用性、节点隔离、任务顺序、回调线程及快速启动退出。

## 后续扩展

- [ ] 持久化任期、投票、日志和快照，验证节点崩溃重启与恢复。
- [ ] 为日志压缩、快照大小和写入去重记录设计容量控制与回收策略。
- [ ] 根据压测结果调整线程池参数，增加重连随机抖动和连接探活。Raft 心跳继续使用 AppendEntries。
- [ ] 保存跨版本消息样例，持续验证新旧节点互通。单独评估帧头变更的版本协商和升级顺序。
##当前架构需要注意的地方
现在 IO 线程、RPC 业务线程池和 Raft 逻辑线程已经完成分离。

不过，同一个节点的心跳、选举、日志应用和快照操作仍然在同一条 Raft 逻辑线程上串行执行。如果将来加入耗时的磁盘写入或大型快照生成，仍可能延迟该节点的心跳和选举。

因此，后续实现持久化时，建议增加独立的持久化线程，并通过完成通知与 Raft 逻辑线程协调日志落盘和提交顺序。

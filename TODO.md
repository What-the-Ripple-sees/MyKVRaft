# MyKVRaft RPC 开发计划

在现有网络库上实现支持 TCP 长连接、并发请求和异步回调的 RPC 框架，供 Raft 节点和 KV 客户端使用。只依赖 C++17 标准库、Linux 系统调用和项目自身代码。手写协议、序列化和服务代理，不引入 Protobuf、protoc 或其他第三方库。

**当前进度**　第一阶段代码和测试已完成，原生 Linux 验证待补。下一步从第二阶段的整数编码、字符串编码和边界测试开始。

| 阶段 | 交付内容 | 验收目标 |
|---|---|---|
| 1 | Connector、TcpClient、跨线程发送修复 | 客户端能连接回显服务，断开后可重连 |
| 2 | Serializer、Deserializer | 按统一规则读写基础类型和嵌套结构 |
| 3 | RpcProtocol、RpcMessage、RpcCodec | 正确处理 TCP 粘包和半包 |
| 4 | RpcService、RpcDispatcher | 根据服务号和方法号调用对应的处理函数 |
| 5 | RpcServer、TestService | 通过 TCP 处理 Add、Echo 请求并返回结果 |
| 6 | RpcChannel、RpcClient、Stub | 在同一连接上并发调用，正确匹配乱序响应 |
| 7 | RpcController、超时、取消、断线清理 | 每个请求的完成回调只执行一次 |
| 8 | RaftService、RaftStub | 三个节点之间能交换投票、日志和快照消息 |

## 1. TCP 客户端与连接管理

- [x] [Connector](src/net/Connector.cpp) 使用非阻塞连接，通过可写事件和 `SO_ERROR` 判断结果，检查自连接并移交已连接的文件描述符。
- [x] 复用 [EventLoop](src/net/EventLoop.cpp) 定时器。单次建连最多等待 10 秒，失败后从 100 ms 开始重试，间隔逐次翻倍，最大 5 秒。
- [x] [TcpClient](include/net/TcpClient.h) 支持主动连接、优雅断开、立即停止、连接状态回调和可选的断线自动重连。
- [x] [TcpConnection](src/net/TcpConnection.cpp) 的跨线程发送任务持有连接和消息副本，执行前再次检查连接状态。
- [x] [TcpClientTest](tests/TcpClientTest.cpp) 覆盖拒绝连接、重试、断线重连、跨线程发送二进制消息、停止和析构。
- [ ] 在原生 Linux 环境运行下方测试，确认真实 `epoll` 和 `eventfd` 下的行为。此前网络测试使用 Windows 本机 TCP 回环和临时系统接口适配层。

```sh
cmake -S . -B build -DBUILD_TESTING=ON
cmake --build build --target timer_test event_loop_timer_test tcp_client_test
ctest --test-dir build --output-on-failure
```

## 2. 二进制序列化

- [ ] 新建 `include/rpc/`、`src/rpc/`。调整 [src/CMakeLists.txt](src/CMakeLists.txt) 的递归搜索范围，避免 RPC 源文件同时编入 `mynet` 和 `myrpc`。让 `myrpc` 链接 `mynet`。
- [ ] 实现 `Serializer` 写入字节序列，`Deserializer` 维护读取位置、剩余长度和错误状态。
- [ ] 按下表实现基础类型，再使用模板支持容器和自定义结构体。模板定义放在头文件中。
- [ ] 每次读取前检查剩余长度。分配内存前限制字符串长度、容器元素数和嵌套深度，防止长度计算溢出。
- [ ] 在 [tests/CMakeLists.txt](tests/CMakeLists.txt) 注册 `SerializerTest`，后续各阶段的测试也接入 CTest。

| 类型 | 第一版编码规则 |
|---|---|
| 固定宽度整数 | 按声明的字节数编码，多字节整数统一使用大端序 |
| `bool` | 1 字节，仅接受 0 或 1 |
| `string` | 4 字节无符号字节数，后接原始数据，允许内嵌零字节 |
| `vector<T>` | 4 字节无符号元素数，后接逐个编码的元素 |
| 自定义结构体 | 双方按约定顺序逐字段编码，避免直接复制结构体内存 |

**验收**　核对已知字节序列，例如 `0x01020304` 对应 `01 02 03 04`。测试整数边界、空容器、二进制字符串和嵌套日志列表的往返结果，并拒绝截断数据、非法布尔值和超限长度。

## 3. 通信协议与拆包

- [ ] 在 `RpcProtocol.h` 固定魔数、版本、消息类型和编号。用 `RpcMessage` 表示消息头与消息体。
- [ ] 实现 `RpcCodec`，按下表逐字段编解码。第一版消息头固定为 **28 字节**，消息体长度上限建议为 16 MiB。
- [ ] 基于 [Buffer](include/util/Buffer.h) 实现增量解析。先检查可读长度，再用 `peek()` 查看头部。收到完整帧后才消费数据，并继续处理后续帧。
- [ ] 遇到非法魔数、未知版本、非法消息类型或超限长度时关闭连接。已知帧边界内的业务参数错误由服务端返回 RPC 错误。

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

**验收**　`RpcCodecTest` 覆盖逐字节输入、消息头截断、消息体截断、多帧拼接、完整帧后跟半帧、零长度消息体及超限长度。每条完整消息只交付一次。

## 4. 服务注册与方法分发

- [ ] 在客户端和服务端共用的头文件中维护编号。已发布的编号不复用。
- [ ] 定义 `RpcService` 和 `RpcDispatcher`。将两个 16 位编号合并为 32 位键，用 `std::unordered_map` 存储统一的 `std::function` 处理函数。
- [ ] 注册时通过模板绑定请求类型、响应类型和业务函数。包装器负责解码请求、调用业务函数、编码响应，并通过完成回调交付结果。
- [ ] 启动监听前完成注册，拒绝重复编号。分别处理未知服务、未知方法和参数解码失败。

| ServiceId | 服务 | MethodId 与方法 |
|---:|---|---|
| 1 | RaftService | 1 RequestVote，2 AppendEntries，3 InstallSnapshot |
| 2 | KvService | 1 Get，2 Put，3 Append |
| 3 | TestService | 1 Add，2 Echo |

**验收**　`RpcDispatcherTest` 无需启动网络即可分发 Add 和 Echo 两种不同签名的方法。非法请求不会进入业务函数。

## 5. RPC 服务端

- [ ] 用 `RpcServer` 封装 [TcpServer](include/net/TcpServer.h)，在消息回调中调用 `RpcCodec`，把完整请求交给 `RpcDispatcher`。
- [ ] 响应沿用请求的 RequestId、ServiceId 和 MethodId。成功时编码返回值，失败时填写明确的错误码。
- [ ] 异步任务持有独立的请求数据，完成后回到原连接所属的 `EventLoop` 发送响应。原连接已关闭时丢弃结果。
- [ ] 在 `example/testrpc/` 增加 Add 和 Echo 服务示例。简单处理函数可直接在 IO 线程执行，耗时任务交给业务线程。

**验收**　用测试端发送编码后的请求，确认 Add(10, 20) 返回 30，Echo 能原样返回含零字节的数据。同一连接上的一次参数错误不影响下一条合法请求。

## 6. 异步客户端与并发调用

- [ ] 每个远程节点对应一个 `RpcChannel`，持有 `TcpClient`、编解码器、请求编号生成器和待处理请求表 `PendingRequests`。
- [ ] 实现 `RpcClient::asyncCall`。分配 64 位 RequestId，序列化请求，先登记待处理记录，再发送消息。
- [ ] 每条记录保存服务号、方法号、响应解码函数、完成回调、截止时间和定时器句柄。
- [ ] 收到响应后校验来源连接和编号，按 RequestId 匹配请求。忽略重复、迟到及旧连接的响应。
- [ ] 手写 `TestStub`，封装方法编号和请求、响应类型。同步与 `std::future` 接口可在异步接口之上按需扩展。

**验收**　`RpcIntegrationTest` 在一条 TCP 长连接上并发发送多个请求，让服务端按不同顺序返回。每个调用方都收到自己的结果，完成后待处理请求表为空。

## 7. 超时、取消与断线清理

- [ ] 定义 `RpcController` 和 `RpcError`，记录请求编号、截止时间、远端地址、错误码、错误信息和取消状态。
- [ ] 用 `EventLoop::runAfter()` 注册请求超时。通过 `runInLoop()` 或 `queueInLoop()` 将请求表的所有修改集中到所属 IO 线程。
- [ ] 响应、超时、主动取消和连接断开共用一条完成路径。先移除记录，再取消定时器，最后执行用户回调。找不到记录时直接返回。
- [ ] 断线时结束该连接上的全部请求。允许恢复连接，禁止框架自动重发业务请求。超时后服务端可能已经执行了操作。
- [ ] 限制每条连接的待处理请求数，结合发送缓冲区高水位回调控制积压。禁止在负责收取响应的 IO 线程阻塞等待 RPC 结果。

| 状态码 | 含义 |
|---|---|
| 0 | OK |
| 1、2 | SERVICE_NOT_FOUND、METHOD_NOT_FOUND |
| 3、4 | SERIALIZE_ERROR、DESERIALIZE_ERROR |
| 5、6、7 | TIMEOUT、CONNECTION_CLOSED、CONNECTION_FAILED |
| 8、9 | INVALID_REQUEST、SERVER_ERROR |
| 10、11 | CANCELED、OVERLOADED |

**验收**　`RpcTimeoutTest` 覆盖正常返回、超时后响应、主动取消、响应与断线竞争、重连及过载。每个请求只完成一次，结束后无残留记录或定时器。

## 8. Raft 通信接入

- [ ] 使用静态配置维护节点 ID、IP 和端口。每个节点启动一个 `RpcServer`，为其他节点分别建立 `RpcChannel`。
- [ ] 在 `include/raft/` 和 `src/raft/` 定义消息类型、`RaftService` 和 `RaftStub`，复用前述方法编号。
- [ ] 实现 RequestVote。请求按顺序编码 term、candidateId、lastLogIndex、lastLogTerm，分别占 8、4、8、8 字节。响应携带任期和投票结果。
- [ ] 实现 AppendEntries，支持空日志心跳和多条日志复制。每条日志包含任期、索引和二进制命令。
- [ ] 实现 InstallSnapshot，按消息体上限分块发送，校验偏移量、结束标记和重组结果。
- [ ] 将请求和响应提交给 Raft 逻辑线程，串行更新任期、投票、日志和复制进度。由 Raft 层决定重试策略。

**验收**　在三个本地节点之间验证投票、心跳、批量日志和分块快照的传输。模拟一个节点离线并恢复，确认其他节点仍能通信。拒绝投票时 RPC 状态为 OK，业务字段 `voteGranted` 为 false。

## 后续扩展

- [ ] 接入 `KvService` 和 `KvStub`，用 ClientId 与业务请求序号对重复写请求去重。
- [ ] 按需增加独立的业务线程池、重连随机抖动和连接探活。Raft 心跳继续使用 AppendEntries。
- [ ] 需要跨版本兼容时，评估带字段编号和长度的 TLV 编码，保留旧版协议的兼容性测试。

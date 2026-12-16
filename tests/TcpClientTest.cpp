#include "net/EventLoop.h"
#include "net/TcpClient.h"
#undef NDEBUG
#include <cassert>
#include <chrono>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

using namespace MyKVRaft;
using namespace std::chrono_literals;

// 第一条连接由服务端主动关闭，第二条等待客户端写完并半关闭。
static void echoTwice(int listener, const std::string &payload)
{
    for (int i = 0; i < 2; ++i)
    {
        int peer = ::accept(listener, nullptr, nullptr);
        assert(peer >= 0);
        std::string received;
        char data[4096];
        while (received.size() < payload.size())
        {
            auto n = ::recv(peer, data, sizeof(data), 0);
            assert(n > 0);
            received.append(data, n);
        }
        assert(received == payload);
        if (i == 1)
            assert(::recv(peer, data, sizeof(data), 0) == 0);
        size_t offset = 0;
        while (offset < received.size())
        {
            auto n = ::send(peer, received.data() + offset, received.size() - offset, MSG_NOSIGNAL);
            assert(n > 0);
            offset += n;
        }
        ::close(peer);
    }
}

int main()
{
    // 先只绑定临时端口，不监听。首轮连接应被拒绝。
    int listener = ::socket(AF_INET, SOCK_STREAM, 0);
    assert(listener >= 0);
    sockaddr_in addr = *InetAddress(0).getSocketAddr();
    assert(::bind(listener, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) == 0);
    socklen_t len = sizeof(addr);
    assert(::getsockname(listener, reinterpret_cast<sockaddr *>(&addr), &len) == 0);
    InetAddress server(addr);

    EventLoop loop;
    {
        // 在可写事件分发之前停止并销毁，旧事件不能影响后续复用相同 fd 的连接。
        TcpClient pending(&loop, server, "pending");
        pending.setConnectionCallback([](const TcpConnectionPtr &) { assert(false); });
        pending.connect();
        pending.stop();
        pending.connect();
    }
    TcpClient client(&loop, server, "echo");
    int failures = 0;
    int up = 0;
    int down = 0;
    int writes = 0;
    std::string payload(128 * 1024, 'x');
    payload[1] = '\0';
    payload.back() = '!';
    std::string reply;
    std::thread serverThread;
    std::chrono::steady_clock::time_point failedAt;

    client.enableRetry();
    client.setConnectErrorCallback([&](int error) {
        assert(loop.isInLoopThread() && error != 0);
        assert(++failures == 1);
        failedAt = std::chrono::steady_clock::now();
        assert(::listen(listener, 8) == 0);
        serverThread = std::thread(echoTwice, listener, std::cref(payload));
    });
    client.setConnectionCallback([&](const TcpConnectionPtr &conn) {
        assert(loop.isInLoopThread());
        if (conn->connected())
        {
            assert(++up <= 2);
            assert(client.connection() == conn);
            assert(conn->peerAddress().toPort() == server.toPort());
            assert(conn->localAddress().toPort() != 0);
            assert(std::chrono::steady_clock::now() - failedAt >= 90ms);

            // 阻止事件循环提前消费任务，确保原字符串在发送前已被覆盖和销毁。
            std::thread sender([&] {
                auto connection = client.connection();
                std::string temporary = payload;
                connection->send(temporary);
                temporary.assign(temporary.size(), 'z');
                if (up == 2)
                    client.disconnect();
            });
            sender.join();
        }
        else
        {
            assert(!client.connection());
            assert(reply == payload);
            reply.clear();
            if (++down == 2)
                loop.runAfter(150, [&] { loop.quit(); });
        }
    });
    client.setMessageCallback([&](const TcpConnectionPtr &, Buffer *buf, Timestamp) {
        reply += buf->retrieveAllAsString();
    });
    client.setWriteCompleteCallback([&](const TcpConnectionPtr &) { ++writes; });
    client.connect();
    client.connect(); // 重复调用不创建第二条连接
    loop.loop();
    serverThread.join();
    assert(failures == 1 && up == 2 && down == 2 && writes == 2);

    // 在发送任务排队后销毁客户端。连接关闭后，任务应安全退出，不能发送旧数据。
    auto transient = std::make_unique<TcpClient>(&loop, server, "transient");
    std::weak_ptr<TcpConnection> oldConnection;
    transient->setConnectionCallback([&](const TcpConnectionPtr &conn) {
        assert(conn->connected());
        oldConnection = conn;
        std::thread sender([conn] { conn->send(std::string(4096, 'x')); });
        sender.join();
        transient.reset();
        loop.runAfter(30, [&] { loop.quit(); });
    });
    transient->connect();
    loop.loop();
    assert(!transient && oldConnection.expired());
    int peer = ::accept(listener, nullptr, nullptr);
    assert(peer >= 0);
    char data;
    assert(::recv(peer, &data, 1, 0) == 0);
    ::close(peer);
    ::close(listener);

    // 在失败回调内停止，不能留下重试任务。
    TcpClient stopped(&loop, server, "stop");
    int attempts = 0;
    stopped.setConnectErrorCallback([&](int) {
        ++attempts;
        stopped.stop();
        loop.runAfter(250, [&] { loop.quit(); });
    });
    stopped.connect();
    loop.loop();
    assert(attempts == 1 && !stopped.connection());
}

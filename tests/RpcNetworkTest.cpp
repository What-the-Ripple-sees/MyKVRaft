#include "rpc/TestService.h"
#undef NDEBUG
#include <cassert>
#include <thread>
#include <future>

using namespace MyKVRaft;
using namespace MyKVRaft::rpc;

void serverTest() {
    EventLoop loop;
    RpcServer server(&loop, InetAddress(0));
    assert(registerTestService(server.dispatcher()));
    server.start();
    RpcClient client(&loop, InetAddress(server.port()));
    TestStub stub{client};
    int completed = 0;
    client.connect([&](bool up) {
        assert(up);
        client.call(Echo, "\x0a\x04z", [&](auto ctl, auto body) {
            assert(ctl.error == Error::DESERIALIZE_ERROR && body.empty());
            ++completed;
            test::AddRequest r;
            r.set_a(10);
            r.set_b(20);
            stub.add(r, [&](auto c, auto result) {
                assert(c.error == Error::OK && result.sum() == 30);
                ++completed;
                loop.quit();
            });
        }, 500);
    });
    loop.loop();
    assert(completed == 2 && !client.pending());
}

void integration() {
    EventLoop loop;
    std::promise<void> echoed;
    auto ready = echoed.get_future();
    RpcServer server(&loop, InetAddress(0), {2});
    auto &d = server.dispatcher();
    bool ok = d.bind<test::AddRequest,test::AddResponse>(Add, [&](auto r, auto done) {
        assert(!loop.isInLoopThread());
        // 不依赖两个线程的启动次序，确保 Echo 先回复。
        assert(ready.wait_for(std::chrono::seconds(2)) == std::future_status::ready);
        test::AddResponse out;
        out.set_sum(int64_t(r.a()) + r.b());
        done(out);
        done(out);
    });
    assert(ok);
    ok = d.bind<test::EchoRequest,test::EchoResponse>(Echo, [&](auto r, auto done) {
        assert(!loop.isInLoopThread());
        test::EchoResponse out;
        out.set_data(r.data());
        done(out);
        echoed.set_value();
    });
    assert(ok);
    server.start();
    RpcClient client(&loop, InetAddress(server.port()));
    TestStub stub{client};
    int count = 0;
    client.connect([&](bool up) {
        assert(up);
        test::AddRequest r;
        r.set_a(42);
        stub.add(r, [&](auto ctl, auto result) {
            assert(count++ == 1 && ctl.error == Error::OK && result.sum() == 42);
            assert(client.pending() == 0);
            loop.quit();
        });
        std::thread worker([&] {
            test::EchoRequest echo;
            echo.set_data("x\0y",3);
            stub.echo(echo, [&](auto ctl, auto result) {
                assert(count++ == 0 && ctl.error == Error::OK);
                assert(result.data() == std::string("x\0y",3));
            });
        });
        worker.join();
    });
    loop.loop();
    assert(count == 2);
}

void failures() {
    EventLoop loop;
    RpcServer server(&loop, InetAddress(0));
    bool ok = server.dispatcher().bind<test::AddRequest,test::AddResponse>(
        Add, [&](auto, auto done) { loop.runAfter(60, [done] { done({}); }); });
    assert(ok);
    server.start();
    RpcClient client(&loop, InetAddress(server.port()), 2);
    TestStub stub{client};
    int count = 0, upCount = 0;
    auto expect = [&](Error error) {
        return [&,error](RpcController ctl, auto) {
            assert(ctl.error == error && ctl.id && !ctl.message.empty());
            assert(ctl.canceled() == (error == Error::CANCELED));
            ++count;
        };
    };
    stub.add({},expect(Error::CONNECTION_FAILED));
    std::function<void(bool)> change = [&](bool up) {
        if (!up) return;
        if (++upCount == 1) {
            stub.add({},expect(Error::TIMEOUT),10);
            auto id = stub.add({},expect(Error::CANCELED));
            stub.add({},expect(Error::OVERLOADED));
            client.cancel(id);
            loop.runAfter(130, [&] {
                assert(count == 4 && !client.pending());
                stub.add({},expect(Error::CONNECTION_CLOSED));
                client.stop();
                assert(count == 5);
                client.connect(change);
            });
        } else {
            stub.add({}, [&](auto ctl, auto) {
                assert(ctl.error == Error::OK);
                ++count;
                loop.quit();
            });
        }
    };
    client.connect(change);
    loop.loop();
    assert(count == 6 && upCount == 2 && client.pending() == 0);
}

int main(int argc, char **argv) {
    assert(argc == 2);
    std::string mode = argv[1];
    if (mode == "server") serverTest();
    else if (mode == "integration") integration();
    else failures();
}

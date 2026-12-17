#include "rpc/TestService.h"
#undef NDEBUG
#include <cassert>
#include <future>
#include <stdexcept>

using namespace MyKVRaft;
using namespace MyKVRaft::rpc;
using namespace std::chrono_literals;

static void limitsAndShutdown() {
    bool rejected = false;
    try {
        RpcWorkerPool invalid({0});
    } catch (const std::invalid_argument &) {
        rejected = true;
    }
    assert(rejected);
    std::atomic<int> completed{0};
    std::promise<void> entered, release;
    auto gate = release.get_future();
    {
        RpcWorkerPool pool({1, 4, 1s, 16});
        assert(!pool.trySubmit([] {}, 17));
        assert(pool.stats().threads == 0);
        assert(pool.trySubmit([&] {
            entered.set_value();
            gate.wait();
            ++completed;
        }, 1));
        entered.get_future().wait();
        assert(pool.trySubmit([&] { ++completed; }, 16));
        assert(!pool.trySubmit([] {}, 1));
        assert(pool.stats().queuedBytes == 16);
        release.set_value();
    }
    assert(completed == 2);
}

int main() {
    limitsAndShutdown();
    EventLoop loop;
    std::promise<void> release;
    auto gate = release.get_future().share();
    std::atomic<int> entered{0};
    RpcServer server(&loop, InetAddress(0), {2, 1, 100ms});
    bool ok = server.dispatcher().bind<test::AddRequest, test::AddResponse>(
        Add, [&](auto r, auto done) {
            assert(!loop.isInLoopThread());
            if (r.a() < 0) {
                ++entered;
                assert(gate.wait_for(3s) == std::future_status::ready);
            }
            if (r.a() == 5) throw std::runtime_error("test");
            test::AddResponse response;
            response.set_sum(r.a());
            done(response);
        });
    assert(ok);
    server.start();
    assert(server.workerStats().threads == 0);

    RpcClient client(&loop, InetAddress(server.port()));
    TestStub stub{client};
    int phase = 0, completed = 0;
    auto send = [&](int n, Error expected = Error::OK) {
        test::AddRequest req;
        req.set_a(n);
        stub.add(req, [&, n, expected](RpcController ctl, auto response) {
            assert(loop.isInLoopThread() && ctl.error == expected);
            if (expected == Error::OK) assert(response.sum() == n);
            ++completed;
        });
    };

    client.connect([&](bool up) {
        assert(up);
        send(-1);
    });
    // 用定时器观察池状态。两个工作线程都阻塞时，IO 线程仍能拆包并返回过载。
    auto tick = loop.runEvery(5, [&] {
        auto stats = server.workerStats();
        assert(stats.threads <= 2 && stats.busy <= stats.threads && stats.queued <= 1);
        if (phase == 0 && entered == 1) {
            assert(stats.threads == 1);
            send(-2);
            ++phase;
        } else if (phase == 1 && entered == 2) {
            assert(stats.busy == 2);
            send(3);
            send(4, Error::OVERLOADED);
            ++phase;
        } else if (phase == 2 && completed == 1) {
            assert(stats.busy == 2 && stats.queued == 1);
            release.set_value();
            ++phase;
        } else if (phase == 3 && completed == 4 && stats.threads == 0) {
            assert(stats.queuedBytes == 0);
            send(5, Error::SERVER_ERROR);
            ++phase;
        } else if (phase == 4 && completed == 5) {
            send(6);
            ++phase;
        } else if (phase == 5 && completed == 6) {
            loop.quit();
        }
    });
    loop.loop();
    tick->cancel();
    assert(phase == 5 && completed == 6 && !client.pending());
}

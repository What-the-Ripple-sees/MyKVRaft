#include "raft/RaftService.h"
#include "rpc/TestService.h"
#undef NDEBUG
#include <cassert>
#include <future>

using namespace MyKVRaft;
using namespace std::chrono_literals;

struct Probe : raft::StateMachine {
    const int io = CurrentThread::tid();
    mutable std::atomic<int> owner{0};
    std::atomic<bool> blocked{false};
    std::promise<void> release;
    std::string value;

    void checkThread() const {
        int tid = CurrentThread::tid();
        assert(tid != io);
        int unset = 0;
        owner.compare_exchange_strong(unset, tid);
        assert(owner == tid);
    }
    std::string apply(const std::string &cmd) override {
        checkThread();
        if (cmd == "slow") {
            // 只允许收到真实 TCP 应答后解锁。若 apply 占用 IO，测试必定超时。
            auto ready = release.get_future();
            blocked = true;
            assert(ready.wait_for(4s) == std::future_status::ready);
            blocked = false;
        }
        value += cmd;
        return value;
    }
    std::string save() const override {
        checkThread();
        return value;
    }
    bool restore(const std::string &data) override {
        checkThread();
        value = data;
        return true;
    }
};

int main() {
    EventLoop io;
    using Node = raft::RaftService;
    auto a = std::make_shared<Probe>();
    auto b = std::make_shared<Probe>();
    auto first = std::make_shared<Node>(&io, 1, InetAddress(0), a);
    auto second = std::make_shared<Node>(&io, 2, InetAddress(0), b);
    assert(rpc::registerTestService(first->dispatcher()));
    InetAddress addr1(first->port()), addr2(second->port());
    first->start({{1,addr1}},false);
    second->start({{1,addr1},{2,addr2}},false);
    first->campaign();

    rpc::RpcClient client(&io,addr1), peer(&io,addr2);
    rpc::TestStub test{client};
    raft::RaftStub raftClient{peer};
    client.connect();
    peer.connect();
    bool echo = false, replicated = false, saved = false;
    int phase = 0, callbacks = 0;
    auto tick = io.runEvery(5,[&] {
        if (phase == 0 && first->leader() && client.connected() && peer.connected()) {
            ++phase;
            assert(first->propose("slow",[&](bool ok, auto value) {
                assert(io.isInLoopThread() && ok && value == "slow");
                assert(++callbacks == 1);
            }));
            assert(first->propose("!",[&](bool ok, auto value) {
                assert(io.isInLoopThread() && ok && value == "slow!");
                assert(++callbacks == 2);
                assert(first->compact([&](bool ok) {
                    assert(io.isInLoopThread() && ok && first->snapshotIndex()==2);
                    saved = true;
                }));
            }));
        } else if (phase == 1 && a->blocked) {
            ++phase;
            rpc::test::EchoRequest req;
            req.set_data("still alive");
            test.echo(req,[&](auto ctl, auto out) {
                assert(io.isInLoopThread() && a->blocked && ctl.error == rpc::Error::OK);
                assert(out.data() == "still alive");
                echo = true;
            });
            // 两个节点共用一个 IO 线程。节点 1 阻塞时节点 2 仍须恢复快照并应用日志。
            raft::pb::SnapshotRequest snap;
            snap.set_term(1);
            snap.set_leader_id(1);
            snap.set_last_included_term(1);
            snap.set_last_included_index(1);
            snap.set_snapshot_id(1);
            snap.set_data("old");
            snap.set_done(true);
            raftClient.installSnapshot(snap,[&](auto c, auto r) {
                assert(c.error == rpc::Error::OK && r.accepted());
                raft::pb::AppendRequest append;
                append.set_term(1);
                append.set_leader_id(1);
                append.set_prev_log_index(1);
                append.set_prev_log_term(1);
                append.set_leader_commit(2);
                auto entry = append.add_entries();
                entry->set_index(2);
                entry->set_term(1);
                entry->set_command("new");
                raftClient.appendEntries(append,[&](auto c, auto r) {
                    assert(io.isInLoopThread() && c.error == rpc::Error::OK && r.success());
                    assert(a->blocked && second->committed()==2 && b->owner != a->owner);
                    replicated = true;
                });
            });
        } else if (phase == 2 && echo && replicated) {
            assert(first->committed() == 0 && !callbacks);
            ++phase;
            a->release.set_value();
        } else if (phase == 3 && saved) {
            io.quit();
        }
    });
    io.loop();
    tick->cancel();
    assert(phase == 3 && callbacks == 2);
    first.reset();
    second.reset();
    assert(a->value == "slow!" && b->value == "oldnew");

    // 刚创建就关闭，覆盖启动与退出交错的情况。
    for (int i = 0; i < 10; ++i) {
        auto node = std::make_shared<Node>(&io, 1, InetAddress(0), std::make_shared<Probe>());
        node->start({{1, InetAddress(node->port())}});
        node->campaign();
    }
}

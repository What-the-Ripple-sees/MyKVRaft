#include "kv/KvService.h"
#undef NDEBUG
#include <array>
#include <cassert>

using namespace MyKVRaft;

int main() {
    EventLoop loop;
    std::array<std::shared_ptr<raft::RaftService>, 3> nodes;
    std::array<std::shared_ptr<kv::KvState>, 3> states;
    raft::Cluster config;
    for (unsigned i = 0; i < nodes.size(); ++i) {
        states[i] = std::make_shared<kv::KvState>();
        nodes[i] = std::make_shared<raft::RaftService>(&loop, i+1, InetAddress(0), states[i]);
        config.emplace(i+1, InetAddress(nodes[i]->port()));
    }
    for (auto &n : nodes) n->start(config);

    int stage = 0, applied = 0;
    uint64_t firstTerm = 0;
    auto propose = [&](raft::RaftService &leader, uint64_t sequence) {
        mykvraft::kv::Command cmd;
        auto *w = cmd.mutable_append();
        w->set_key("key");
        w->set_value(std::to_string(sequence));
        w->set_client_id(7);
        w->set_sequence(sequence);
        assert(leader.propose(cmd.SerializeAsString(), [&](bool ok, auto) {
            assert(ok);
            ++applied;
        }));
    };
    // 让节点使用真实选举超时，确认原领导者退出后仍可组成多数派。
    auto timer = loop.runEvery(20, [&] {
        if (stage == 1) {
            for (auto &n : nodes) if (n->committed() < 1) return;
            for (auto &n : nodes) {
                if (n->leader()) {
                    firstTerm = n->term();
                    n.reset();
                    ++stage;
                    return;
                }
            }
        }
        if (stage == 3) {
            for (size_t i = 0; i < nodes.size(); ++i) {
                if (!nodes[i]) continue;
                if (nodes[i]->committed() < 2) return;
                assert(states[i]->get("key") == "12");
            }
            loop.quit();
            return;
        }
        for (auto &n : nodes) {
            if (!n || !n->leader()) continue;
            if (stage == 0) {
                propose(*n, 1);
                ++stage;
            } else if (stage == 2) {
                assert(n->term() > firstTerm);
                propose(*n, 2);
                ++stage;
            }
            break;
        }
    });
    loop.loop();
    timer->cancel();
    assert(stage == 3 && applied == 2);
}

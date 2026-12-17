#include "kv/KvService.h"
#undef NDEBUG
#include <cassert>
#include <array>

using namespace MyKVRaft;
namespace wire = mykvraft::kv;
using Node = raft::RaftService;

struct Cluster {
    EventLoop loop;
    raft::Cluster config;
    std::array<std::shared_ptr<kv::KvState>,3> states;
    std::array<std::shared_ptr<Node>,3> nodes;
    Cluster() {
        for (unsigned i=0; i<3; ++i) {
            states[i] = std::make_shared<kv::KvState>();
            nodes[i] = std::make_shared<Node>(&loop,i+1,InetAddress(0),states[i]);
            assert(kv::KvService::bind(nodes[i]));
            config.emplace(i+1, InetAddress(nodes[i]->port()));
        }
        nodes[0]->start(config,false);
        nodes[1]->start(config,false);
        loop.runAfter(120, [this] { nodes[0]->campaign(); });
    }
};

wire::WriteRequest write(uint64_t seq, std::string bytes) {
    wire::WriteRequest r;
    r.set_client_id(42);
    r.set_sequence(seq);
    r.set_key("a\0b",3);
    r.set_value(std::move(bytes));
    return r;
}

void raftTest() {
    Cluster c;
    auto leader = c.nodes[0];
    rpc::RpcClient probe(&c.loop,c.config.at(2));
    probe.connect();
    raft::RaftStub stub{probe};
    std::string value(150000,'x');
    value[5]='\0';
    int applied = 0, rejected = 0, step = 0;
    wire::Command last;
    auto timer = c.loop.runEvery(15,[&] {
        if (step == 0 && leader->leader() && probe.connected()) {
            ++step;
            // 已给节点 1 投票，同一任期不能再给节点 3 投票。
            raft::pb::VoteRequest vote;
            vote.set_candidate_id(3);
            vote.set_term(leader->term());
            stub.requestVote(vote,[&](auto ctl, auto r) {
                assert(ctl.error == rpc::Error::OK && !r.vote_granted());
                ++rejected;
            });
            raft::pb::SnapshotRequest bad;
            bad.set_term(leader->term());
            bad.set_leader_id(1);
            bad.set_offset(123);
            bad.set_data("no");
            bad.set_last_included_index(100);
            bad.set_snapshot_id(100);
            bad.set_last_included_term(1);
            stub.installSnapshot(bad,[&](auto ctl, auto r) {
                assert(ctl.error == rpc::Error::OK && !r.accepted());
                ++rejected;
            });
            for (int i=1; i<=4; ++i) {
                wire::Command cmd;
                if (i==1) *cmd.mutable_put() = write(i,value);
                else *cmd.mutable_append() = write(i,"!");
                last = cmd;
                assert(leader->propose(cmd.SerializeAsString(),[&](bool ok,auto) {
                    assert(ok);
                    ++applied;
                }));
            }
        }
        if (step == 1 && applied==4 && c.nodes[1]->committed()==4 && rejected==2) {
            ++step;
            assert(leader->compact([&](bool ok) {
                assert(c.loop.isInLoopThread() && ok && leader->snapshotIndex()==4);
                // 压缩完成后第三个节点才上线，强制走分块快照恢复。
                c.nodes[2]->start(c.config,false);
            }));
        }
        if (step == 2 && c.nodes[2]->snapshotIndex()==4) {
            ++step;
            assert(leader->propose(last.SerializeAsString(),[&](bool ok,auto) {
                assert(ok);
                ++applied;
            }));
        }
        if (step == 3 && applied==5 && c.nodes[2]->committed()==5 && c.nodes[1]->committed()==5) {
            for (auto &state : c.states)
                assert(state->get(std::string("a\0b",3)) == value+"!!!");
            c.loop.quit();
        }
    });
    c.loop.loop();
    timer->cancel();
    assert(applied==5 && rejected==2 && step==3);
}

void kvTest() {
    Cluster c;
    c.nodes[2]->start(c.config,false);
    rpc::RpcClient client(&c.loop,c.config.at(1)), follower(&c.loop,c.config.at(2));
    client.connect();
    follower.connect();
    kv::KvStub stub{client}, other{follower};
    wire::GetRequest get;
    get.set_key("a\0b",3);
    auto append = write(2,std::string("!\0",2));
    int step=0, checks=0;
    auto timer = c.loop.runEvery(10,[&] {
        if (step==0 && c.nodes[0]->leader() && client.connected() && follower.connected()) {
            ++step;
            other.get(get,[&](auto ctl, auto r) {
                assert(ctl.error==rpc::Error::OK && r.result()==wire::NOT_LEADER);
                ++checks;
            });
            stub.put({},[&](auto ctl,auto) {
                assert(ctl.error==rpc::Error::INVALID_REQUEST);
                ++checks;
            });
            stub.get(get,[&](auto ctl,auto r) {
                assert(ctl.error==rpc::Error::OK && r.result()==wire::NOT_FOUND);
                stub.put(write(1,"v"),[&](auto ctl,auto r) {
                    assert(ctl.error==rpc::Error::OK && r.result()==wire::OK);
                    // 请求已发送，客户端放弃接收第一次结果，再用同一业务序号重试。
                    auto id = stub.append(append,[&](auto ctl,auto) {
                        assert(ctl.canceled());
                        ++checks;
                    });
                    client.cancel(id);
                    ++step;
                });
            });
        }
        if (step==2 && c.states[0]->get(get.key())==std::string("v!\0",3)) {
            ++step;
            stub.append(append,[&](auto ctl,auto r) {
                assert(ctl.error==rpc::Error::OK && r.result()==wire::OK);
                stub.get(get,[&](auto ctl,auto r) {
                    assert(ctl.error==rpc::Error::OK && r.result()==wire::OK);
                    assert(r.value()==std::string("v!\0",3));
                    ++checks;
                });
            });
        }
        if (checks==4 && step==3) c.loop.quit();
    });
    c.loop.loop();
    timer->cancel();
    assert(!client.pending() && !follower.pending());
}

int main(int argc,char **argv) {
    assert(argc==2);
    if (std::string(argv[1])=="raft") raftTest();
    else kvTest();
}

#pragma once
#include "rpc/RpcClient.h"
#include "rpc/RpcServer.h"
#include "raft.pb.h"
#include <map>
#include <optional>
#include <memory>

namespace MyKVRaft::raft {
namespace pb = mykvraft::raft;
using Id = uint32_t;
inline constexpr size_t maxSnapshot = 64u << 20;
using Cluster = std::map<Id, InetAddress>;

struct RaftStub {
    rpc::RpcClient &client;
    template<class F> void requestVote(const pb::VoteRequest &r, F cb) {
        client.asyncCall<pb::VoteResponse>(rpc::Vote, r, std::move(cb), 500);
    }
    template<class F> void appendEntries(const pb::AppendRequest &r, F cb) {
        client.asyncCall<pb::AppendResponse>(rpc::Entries, r, std::move(cb), 500);
    }
    template<class F> void installSnapshot(const pb::SnapshotRequest &r, F cb) {
        client.asyncCall<pb::SnapshotResponse>(rpc::Snapshot, r, std::move(cb), 1000);
    }
};

struct StateMachine {
    virtual ~StateMachine() = default;
    virtual std::string apply(const std::string &command) = 0;
    virtual std::string save() const = 0;
    virtual bool restore(const std::string &snapshot) = 0;
};

class RaftCore;

// IO 线程管理网络对象。每个节点的 RaftCore 只在自己的逻辑线程修改共识状态。
class RaftService : public std::enable_shared_from_this<RaftService> {
public:
    using Done = std::function<void(bool, std::string)>;
    RaftService(EventLoop *, Id, InetAddress, std::shared_ptr<StateMachine>,
                rpc::RpcServer::Options options = {});
    ~RaftService();
    EventLoop *getLoop() const { return loop_; }
    uint16_t port() const { return server_.port(); }
    rpc::RpcDispatcher &dispatcher() { return server_.dispatcher(); }
    void start(const Cluster &, bool autoElection = true);
    void campaign();
    bool leader() const;
    uint64_t term() const;
    uint64_t committed() const;
    uint64_t snapshotIndex() const;

    // true 表示已入队，最终结果通过 IO 线程回调返回。
    bool propose(std::string command, Done);
    bool compact(std::function<void(bool)> done = {});

private:
    EventLoop *const loop_;
    const Id id_;
    std::map<Id, std::unique_ptr<rpc::RpcClient>> channels_;
    std::shared_ptr<RaftCore> core_;
    rpc::RpcServer server_;
};
} // namespace MyKVRaft::raft

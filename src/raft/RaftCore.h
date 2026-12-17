#pragma once
#include "raft/RaftService.h"
#include <atomic>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <random>
#include <thread>

namespace MyKVRaft::raft {
class RaftCore : public std::enable_shared_from_this<RaftCore> {
    friend class RaftService;
    using Done = RaftService::Done;
    using Task = std::function<void(RaftCore &)>;
    struct Job {
        Task fn;
        size_t bytes;
    };
    std::mutex mutex_;
    std::condition_variable ready_;
    std::deque<Job> queue_;
    std::atomic<size_t> outstanding_{0};
    size_t queuedBytes_ = 0;
    bool accepting_ = false;
    std::thread worker_;

    void start();
    void stop();
    void run();
    bool post(Task, size_t bytes = 0, bool internal = false);
    void campaign();
    bool leader() const { return role_ == Leader; }
    bool propose(std::string, Done);
    bool compact();

    // RPC 应答到达 IO 线程后，按值转交给逻辑线程。迟到的应答不会延长节点寿命。
    template<class F>
    auto onLogic(F fn) {
        return [weak = weak_from_this(), fn](rpc::RpcController ctl, auto response) {
            if (auto core = weak.lock()) {
                core->post([fn, ctl = std::move(ctl), r = std::move(response)](RaftCore &s) {
                    fn(&s, ctl, r);
                }, 0, true);
            }
        };
    }

    enum Role { Follower, Candidate, Leader };
    struct Peer {
        rpc::RpcClient *channel = nullptr; // 由 IO 线程持有，逻辑线程退出后才释放
        uint64_t next = 1, match = 0, offset = 0;
        bool busy = false;
    };
    Id id_;
    std::shared_ptr<StateMachine> machine_;
    std::map<Id, Peer> peers_;
    TimerManager timers_;
    Timer::ptr election_;
    bool autoElection_ = false;
    std::mt19937 random_{std::random_device{}()};
    // 外部只读取这四个原子值，不跨线程访问日志、投票和复制进度。
    std::atomic<Role> role_{Follower};
    std::atomic<uint64_t> term_{0}, commit_{0}, base_{0};
    uint64_t baseTerm_ = 0;
    std::optional<Id> vote_;
    size_t votes_ = 0;
    std::vector<pb::LogEntry> log_;
    std::map<uint64_t, Done> pending_;
    std::string snapshot_, incoming_;
    uint64_t incomingId_ = 0, incomingTerm_ = 0;
    Id source_ = 0;

    uint64_t last() const { return base_ + log_.size(); }
    uint64_t termAt(uint64_t i) const;
    size_t majority() const { return (peers_.size() + 1) / 2 + 1; }
    void resetElection();
    void follow(uint64_t);
    void win();
    void replicate();
    void send(Id);
    void sendSnapshot(Id);
    void checkCommit();
    void applyThrough(uint64_t);
    pb::VoteResponse vote(const pb::VoteRequest &);
    pb::AppendResponse append(const pb::AppendRequest &);
    pb::SnapshotResponse install(const pb::SnapshotRequest &);
};
} // namespace MyKVRaft::raft

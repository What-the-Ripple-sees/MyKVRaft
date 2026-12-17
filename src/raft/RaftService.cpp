#include "RaftCore.h"
#include <algorithm>
#include <stdexcept>

namespace MyKVRaft::raft {
using rpc::Error;

RaftService::RaftService(EventLoop *loop, Id id, InetAddress addr,
                         std::shared_ptr<StateMachine> machine, rpc::RpcServer::Options options)
    : loop_(loop), id_(id), core_(std::make_shared<RaftCore>()), server_(loop, addr, options) {
    if (!machine) throw std::invalid_argument("missing state machine");
    core_->id_ = id;
    core_->machine_ = std::move(machine);
}

RaftService::~RaftService() {
    // 网络对象归 IO 线程。先停止逻辑线程对通道的使用，再析构服务和各条通道。
    core_->stop();
}

void RaftService::start(const Cluster &nodes, bool autoElection) {
    if (!loop_->isInLoopThread() || core_->worker_.joinable() || !nodes.count(id_) ||
        nodes.at(id_).toPort() != port() || weak_from_this().expired())
        throw std::logic_error("invalid node configuration or lifetime");
    core_->autoElection_ = autoElection;
    for (const auto &[id, addr] : nodes) {
        if (id == id_) continue;
        auto &c = channels_[id];
        c = std::make_unique<rpc::RpcClient>(loop_, addr);
        core_->peers_[id].channel = c.get();
        c->connect();
    }
    auto &d = dispatcher();
    // 池内完成解析与校验。业务线程只投递消息，不持有 RaftService。
    auto enqueue = [weak = core_->weak_from_this()](Id peer, auto fn, auto r, auto done) {
        auto core = weak.lock();
        const auto bytes = r.ByteSizeLong();
        auto request = [peer, fn, r = std::move(r), done](RaftCore &s) {
            if (!s.peers_.count(peer)) return done({}, Error::INVALID_REQUEST);
            done((s.*fn)(r));
        };
        if (!core || !core->post(std::move(request), bytes)) done({}, Error::OVERLOADED);
    };
    bool ok = d.bind<pb::VoteRequest, pb::VoteResponse>(rpc::Vote, [enqueue](auto r, auto done) {
        if (!r.term()) return done({}, Error::INVALID_REQUEST);
        auto id = r.candidate_id();
        enqueue(id, &RaftCore::vote, std::move(r), done);
    }) && d.bind<pb::AppendRequest, pb::AppendResponse>(rpc::Entries, [enqueue](auto r, auto done) {
        if (!r.term()) return done({}, Error::INVALID_REQUEST);
        auto i = r.prev_log_index();
        for (const auto &entry : r.entries()) {
            if (!entry.term() || entry.term() > r.term() || ++i != entry.index())
                return done({}, Error::INVALID_REQUEST);
        }
        auto id = r.leader_id();
        enqueue(id, &RaftCore::append, std::move(r), done);
    }) && d.bind<pb::SnapshotRequest, pb::SnapshotResponse>(rpc::Snapshot, [enqueue](auto r, auto done) {
        if (!r.term() || !r.last_included_term() || r.last_included_term() > r.term() ||
            !r.snapshot_id() || r.snapshot_id() != r.last_included_index() ||
            r.offset() > maxSnapshot || r.data().size() > maxSnapshot - r.offset())
            return done({}, Error::INVALID_REQUEST);
        auto id = r.leader_id();
        enqueue(id, &RaftCore::install, std::move(r), done);
    });
    if (!ok) throw std::logic_error("duplicate Raft method");
    core_->start();
    server_.start();
}

bool RaftService::leader() const { return core_->leader(); }
uint64_t RaftService::term() const { return core_->term_; }
uint64_t RaftService::committed() const { return core_->commit_; }
uint64_t RaftService::snapshotIndex() const { return core_->base_; }

void RaftService::campaign() {
    core_->post([](RaftCore &s) { s.campaign(); });
}

bool RaftService::propose(std::string command, Done cb) {
    auto bytes = command.size();
    if (!cb || !leader() || bytes > rpc::RpcCodec::MaxBody - 256) return false;
    // 已排队和正在等待多数派确认的写入共用一个限额。
    if (core_->outstanding_.fetch_add(1) >= 4096) {
        --core_->outstanding_;
        return false;
    }
    auto task = [loop = loop_, bytes = std::move(command), cb = std::move(cb)](RaftCore &s) {
        auto finish = [loop, cb, &s](bool ok, std::string result) {
            --s.outstanding_;
            loop->queueInLoop([cb, ok, result = std::move(result)]() mutable {
                cb(ok, std::move(result));
            });
        };
        // 请求排队后可能已经换主，必须在逻辑线程再次检查。
        if (!s.propose(std::move(bytes), finish)) finish(false, {});
    };
    if (core_->post(std::move(task), bytes)) return true;
    --core_->outstanding_;
    return false;
}

bool RaftService::compact(std::function<void(bool)> done) {
    if (committed() <= snapshotIndex()) return false;
    return core_->post([loop = loop_, done = std::move(done)](RaftCore &s) {
        bool ok = s.compact();
        if (done) loop->queueInLoop([done, ok] { done(ok); });
    });
}

uint64_t RaftCore::termAt(uint64_t i) const {
    return i == base_ ? baseTerm_ : log_.at(i - base_ - 1).term();
}

void RaftCore::resetElection() {
    if (!autoElection_) return;
    if (election_) election_->cancel();
    auto delay = std::uniform_int_distribution<int>(350, 650)(random_);
    election_ = timers_.addTimer(delay, [this] { campaign(); });
}

void RaftCore::follow(uint64_t term) {
    if (term > term_) {
        term_ = term;
        vote_.reset();
    }
    role_ = Follower;
    resetElection();
    auto old = std::move(pending_);
    pending_.clear();
    for (auto &[index, cb] : old) cb(false, {});
}

pb::VoteResponse RaftCore::vote(const pb::VoteRequest &r) {
    if (r.term() > term_) follow(r.term());
    pb::VoteResponse out;
    out.set_term(term_);
    bool fresh = r.last_log_term() > termAt(last()) ||
        (r.last_log_term() == termAt(last()) && r.last_log_index() >= last());
    if (r.term() == term_ && fresh && (!vote_ || *vote_ == r.candidate_id())) {
        vote_ = r.candidate_id();
        out.set_vote_granted(true);
        resetElection();
    }
    return out;
}

void RaftCore::campaign() {
    if (leader()) return;
    ++term_;
    role_ = Candidate;
    vote_ = id_;
    votes_ = 1;
    resetElection();
    if (votes_ >= majority()) return win();
    pb::VoteRequest r;
    r.set_term(term_);
    r.set_candidate_id(id_);
    r.set_last_log_term(termAt(last()));
    r.set_last_log_index(last());
    for (auto &[id, peer] : peers_) {
        RaftStub{*peer.channel}.requestVote(r, onLogic([t = term_.load()](RaftCore *s, const auto &c, const auto &v) {
            if (c.error != Error::OK) return;
            if (v.term() > s->term_) return s->follow(v.term());
            if (s->term_ == t && s->role_ == Candidate && v.term() == t &&
                v.vote_granted() && ++s->votes_ >= s->majority()) s->win();
        }));
    }
}

void RaftCore::win() {
    role_ = Leader;
    if (election_) election_->cancel();
    for (auto &[id, p] : peers_) {
        p.next = last() + 1;
        p.match = p.offset = 0;
        p.busy = false;
    }
    replicate();
}

pb::AppendResponse RaftCore::append(const pb::AppendRequest &r) {
    pb::AppendResponse out;
    if (r.term() >= term_) {
        follow(r.term());
        auto i = r.prev_log_index();
        if (i >= base_ && i <= last() && termAt(i) == r.prev_log_term()) {
            for (const auto &entry : r.entries()) {
                ++i;
                if (i <= last() && termAt(i) != entry.term()) {
                    if (i <= commit_) {
                        out.set_term(term_);
                        return out;
                    }
                    log_.resize(i - base_ - 1);
                }
                if (i > last()) log_.push_back(entry);
            }
            // 只能推进到这次已确认一致的最后一项，不能提交未匹配的旧后缀。
            applyThrough(std::min(i, r.leader_commit()));
            out.set_success(true);
            out.set_match_index(i);
        }
    }
    out.set_term(term_);
    return out;
}

} // namespace MyKVRaft::raft

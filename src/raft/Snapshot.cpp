#include "RaftCore.h"
#include <algorithm>

namespace MyKVRaft::raft {
bool RaftCore::compact() {
    if (commit_ <= base_) return false;
    auto data = machine_->save();
    if (data.size() > maxSnapshot) return false;
    snapshot_ = std::move(data);
    baseTerm_ = termAt(commit_);
    log_.erase(log_.begin(), log_.begin() + (commit_ - base_));
    base_ = commit_.load();
    for (auto &[id, p] : peers_) p.offset = 0;
    return true;
}

void RaftCore::sendSnapshot(Id id) {
    auto &p = peers_.at(id);
    pb::SnapshotRequest r;
    r.set_term(term_);
    r.set_leader_id(id_);
    r.set_snapshot_id(base_);
    r.set_last_included_index(base_);
    r.set_last_included_term(baseTerm_);
    r.set_offset(p.offset);
    size_t n = std::min<size_t>(64 * 1024, snapshot_.size() - p.offset);
    r.set_data(snapshot_.data() + p.offset, n);
    r.set_done(p.offset + n == snapshot_.size());
    if (r.ByteSizeLong() > rpc::RpcCodec::MaxBody) return;
    p.busy = true;
    RaftStub{*p.channel}.installSnapshot(r,
        onLogic([id, t = term_.load(), index = base_.load(), end = p.offset+n]
                (RaftCore *s, const auto &c, const auto &reply) {
            if (reply.term() > s->term_) return s->follow(reply.term());
            if (!s->leader() || t != s->term_) return;
            auto &p = s->peers_.at(id);
            p.busy = false;
            if (index != s->base_ || c.error != rpc::Error::OK || reply.term() != t) return;
            if (!reply.accepted() || reply.next_offset() != end) {
                p.offset = 0;
                return;
            }
            p.offset = end;
            if (end == s->snapshot_.size()) {
                p.match = index;
                p.next = index + 1;
                p.offset = 0;
            }
            s->send(id);
        }));
}

pb::SnapshotResponse RaftCore::install(const pb::SnapshotRequest &r) {
    pb::SnapshotResponse out;
    out.set_term(term_);
    if (r.term() < term_) return out;
    follow(r.term());
    out.set_term(term_);
    const auto index = r.last_included_index();
    if (index > commit_) {
        if (!r.offset()) {
            incoming_.clear();
            incomingId_ = r.snapshot_id();
            incomingTerm_ = r.last_included_term();
            source_ = r.leader_id();
        }
        if (incomingId_ != r.snapshot_id() || source_ != r.leader_id() ||
            incomingTerm_ != r.last_included_term() || r.offset() != incoming_.size() ||
            (!r.done() && r.data().empty())) return out;
        incoming_ += r.data();
        if (r.done()) {
            // 校验并恢复完整状态后再替换日志前缀，分块过程中保持旧状态可读。
            if (!machine_->restore(incoming_)) {
                incoming_.clear();
                return out;
            }
            snapshot_.swap(incoming_);
            incoming_.clear();
            if (index <= last() && termAt(index) == incomingTerm_)
                log_.erase(log_.begin(), log_.begin() + (index - base_));
            else log_.clear();
            base_ = commit_ = index;
            baseTerm_ = incomingTerm_;
        }
    }
    out.set_accepted(true);
    out.set_next_offset(r.offset() + r.data().size());
    return out;
}
} // namespace MyKVRaft::raft

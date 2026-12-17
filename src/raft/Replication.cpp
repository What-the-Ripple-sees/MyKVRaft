#include "RaftCore.h"
#include <algorithm>

namespace MyKVRaft::raft {
bool RaftCore::propose(std::string command, Done cb) {
    // 预留日志项和 AppendEntries 的标签、长度及元数据空间。
    if (!leader() || command.size() > rpc::RpcCodec::MaxBody - 256 ||
        pending_.size() >= 4096 || !cb) return false;
    auto index = last() + 1;
    auto &entry = log_.emplace_back();
    entry.set_index(index);
    entry.set_term(term_);
    entry.set_command(std::move(command));
    pending_[index] = std::move(cb);
    checkCommit();
    replicate();
    return true;
}

void RaftCore::applyThrough(uint64_t end) {
    while (commit_ < end) {
        auto result = machine_->apply(log_.at(commit_ - base_).command());
        auto node = pending_.extract(++commit_);
        if (!node.empty()) node.mapped()(true, std::move(result));
    }
}

void RaftCore::checkCommit() {
    std::vector<uint64_t> matches{last()};
    for (auto &[id, p] : peers_) matches.push_back(p.match);
    std::sort(matches.begin(), matches.end(), std::greater<uint64_t>());
    auto n = matches[majority() - 1];
    // 必须由本任期的日志获得多数确认，才能顺带提交更早的条目。
    if (n > commit_ && termAt(n) == term_) applyThrough(n);
}

void RaftCore::replicate() {
    if (!leader()) return;
    for (auto &[id, p] : peers_) {
        if (!p.busy) send(id);
    }
}

void RaftCore::send(Id id) {
    auto &p = peers_.at(id);
    if (p.next <= base_) return sendSnapshot(id);
    pb::AppendRequest r;
    r.set_term(term_);
    r.set_leader_id(id_);
    r.set_prev_log_index(p.next - 1);
    r.set_prev_log_term(termAt(p.next - 1));
    r.set_leader_commit(commit_);
    size_t bytes = r.ByteSizeLong();
    for (auto i = p.next; i <= last() && r.entries_size() < 64; ++i) {
        const auto &entry = log_[i - base_ - 1];
        bytes += entry.ByteSizeLong() + 6;
        if (bytes > rpc::RpcCodec::MaxBody) break;
        *r.add_entries() = entry;
    }
    auto end = r.prev_log_index() + r.entries_size();
    p.busy = true;
    RaftStub{*p.channel}.appendEntries(r,
        onLogic([id, t = term_.load(), end](RaftCore *s, const auto &ctl, const auto &reply) {
            if (reply.term() > s->term_) return s->follow(reply.term());
            if (t != s->term_ || !s->leader()) return;
            auto &p = s->peers_.at(id);
            p.busy = false;
            if (ctl.error != rpc::Error::OK || reply.term() != t) return;
            if (!reply.success()) {
                if (p.next > 1) --p.next;
                return;
            }
            if (reply.match_index() != end) return;
            p.match = end;
            p.next = end + 1;
            s->checkCommit();
            if (s->leader() && !p.busy && p.next <= s->last()) s->send(id);
        }));
}
} // namespace MyKVRaft::raft

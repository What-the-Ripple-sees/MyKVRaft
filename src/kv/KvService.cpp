#include "kv/KvService.h"

namespace MyKVRaft::kv {
namespace {
const pb::WriteRequest &writeOf(const pb::Command &cmd) {
    return cmd.has_put() ? cmd.put() : cmd.append();
}
bool valid(const pb::Command &cmd) {
    return cmd.has_get() || ((cmd.has_put() || cmd.has_append()) &&
           writeOf(cmd).client_id() && writeOf(cmd).sequence());
}
}

std::optional<std::string> KvState::get(const std::string &key) const {
    std::shared_lock lock(mutex_);
    auto it = data_.find(key);
    if (it == data_.end()) return std::nullopt;
    return it->second;
}

std::string KvState::apply(const std::string &bytes) {
    pb::Command cmd;
    pb::Reply reply;
    if (!cmd.ParseFromString(bytes) || !valid(cmd)) {
        reply.set_result(pb::CONFLICT);
    } else if (cmd.has_get()) {
        auto value = get(cmd.get().key());
        if (value) reply.set_value(*value);
        else reply.set_result(pb::NOT_FOUND);
    } else {
        std::unique_lock lock(mutex_);
        const auto &w = writeOf(cmd);
        Token token{w.client_id(), w.sequence()};
        auto [it, first] = applied_.try_emplace(token);
        auto &record = it->second;
        // 两次 RPC 的 RequestId 可以不同，写入去重只认业务标识。
        if (first) {
            auto &value = data_[w.key()];
            if (cmd.has_put()) value = w.value();
            else value += w.value();
            *record.mutable_command() = std::move(cmd);
            *record.mutable_reply() = reply;
        } else {
            const auto &previous = writeOf(record.command());
            if (cmd.has_put() != record.command().has_put() || w.key() != previous.key() ||
                w.value() != previous.value()) reply.set_result(pb::CONFLICT);
            else reply = record.reply();
        }
    }
    return reply.SerializeAsString();
}

std::string KvState::save() const {
    std::shared_lock lock(mutex_);
    pb::State s;
    for (const auto &[key, value] : data_) {
        auto item = s.add_items();
        item->set_key(key);
        item->set_value(value);
    }
    for (const auto &[token, record] : applied_) *s.add_applied() = record;
    return s.SerializeAsString();
}

bool KvState::restore(const std::string &data) {
    pb::State snapshot;
    if (!snapshot.ParseFromString(data)) return false;
    KvState tmp;
    for (const auto &item : snapshot.items())
        if (!tmp.data_.emplace(item.key(), item.value()).second) return false;
    for (const auto &record : snapshot.applied()) {
        const auto &cmd = record.command();
        if (!valid(cmd) || cmd.has_get() || !record.has_reply()) return false;
        const auto &w = writeOf(cmd);
        Token token{w.client_id(), w.sequence()};
        if (!tmp.applied_.emplace(token, record).second) return false;
    }
    // 先在临时状态中校验键和值、去重记录，再一起切换。
    std::unique_lock lock(mutex_);
    data_.swap(tmp.data_);
    applied_.swap(tmp.applied_);
    return true;
}

bool KvService::bind(const std::shared_ptr<raft::RaftService> &node) {
    auto submit = [weak = node->weak_from_this(), loop = node->getLoop()](pb::Command cmd, auto done) {
        if (!valid(cmd)) return done({}, rpc::Error::INVALID_REQUEST);
        auto complete = [done](bool applied, std::string bytes) {
            pb::Reply reply;
            if (!applied) reply.set_result(pb::NOT_LEADER);
            else if (!reply.ParseFromString(bytes)) return done({}, rpc::Error::SERVER_ERROR);
            done(std::move(reply));
        };
        // 读也经过多数派确认，避免失去多数派的旧领导者直接返回过期值。
        if (cmd.ByteSizeLong() > rpc::RpcCodec::MaxBody - 256)
            return done({}, rpc::Error::INVALID_REQUEST);
        // IO 线程只负责取得节点引用和提交，实际提案在 Raft 线程处理。
        loop->queueInLoop([weak, bytes = cmd.SerializeAsString(), complete, done]() mutable {
            auto n = weak.lock();
            if (!n || !n->leader()) return complete(false, {});
            if (!n->propose(std::move(bytes), complete)) {
                if (!n->leader()) return complete(false, {});
                done({}, rpc::Error::OVERLOADED);
            }
        });
    };
    auto &d = node->dispatcher();
    return d.bind<pb::GetRequest,pb::Reply>(rpc::Get, [submit](auto r, auto done) {
        pb::Command cmd;
        *cmd.mutable_get() = std::move(r);
        submit(std::move(cmd), done);
    }) && d.bind<pb::WriteRequest,pb::Reply>(rpc::Put, [submit](auto r, auto done) {
        pb::Command cmd;
        *cmd.mutable_put() = std::move(r);
        submit(std::move(cmd), done);
    }) && d.bind<pb::WriteRequest,pb::Reply>(rpc::Append, [submit](auto r, auto done) {
        pb::Command cmd;
        *cmd.mutable_append() = std::move(r);
        submit(std::move(cmd), done);
    });
}
} // namespace MyKVRaft::kv

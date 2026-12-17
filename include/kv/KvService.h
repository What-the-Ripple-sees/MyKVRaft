#pragma once
#include "raft/RaftService.h"
#include "kv.pb.h"
#include <shared_mutex>

namespace MyKVRaft::kv {
namespace pb = mykvraft::kv;
class KvState : public raft::StateMachine {
public:
    std::string apply(const std::string &) override;
    std::string save() const override;
    bool restore(const std::string &) override;
    std::optional<std::string> get(const std::string &key) const;
private:
    // 逻辑线程独占写入，允许诊断代码在其他线程读取键值副本。
    mutable std::shared_mutex mutex_;
    using Token = std::pair<uint64_t, uint64_t>;
    std::map<std::string, std::string> data_;
    std::map<Token, pb::Applied> applied_;
};

struct KvService {
    static bool bind(const std::shared_ptr<raft::RaftService> &);
};

struct KvStub {
    rpc::RpcClient &client;
    template<class F> uint64_t get(const pb::GetRequest &r, F cb) {
        return client.asyncCall<pb::Reply>(rpc::Get, r, std::move(cb));
    }
    template<class F> uint64_t put(const pb::WriteRequest &r, F cb) {
        return client.asyncCall<pb::Reply>(rpc::Put, r, std::move(cb));
    }
    template<class F> uint64_t append(const pb::WriteRequest &r, F cb) {
        return client.asyncCall<pb::Reply>(rpc::Append, r, std::move(cb));
    }
};
} // namespace MyKVRaft::kv

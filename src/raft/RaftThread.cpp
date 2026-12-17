#include "RaftCore.h"
#include <chrono>
#include <pthread.h>

namespace MyKVRaft::raft {

void RaftCore::start() {
    std::lock_guard<std::mutex> lock(mutex_);
    worker_ = std::thread(&RaftCore::run, this);
    accepting_ = true;
}

void RaftCore::stop() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        accepting_ = false;
    }
    ready_.notify_one();
    // 不持队列锁等待，也不要求 IO 线程先处理某个应答才能退出。
    if (worker_.joinable()) worker_.join();
}

bool RaftCore::post(Task fn, size_t bytes, bool internal) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!accepting_) return false;
        // 发出请求的应答必须回到逻辑线程，否则 peer.busy 无法清除。
        // 内部应答不携带日志正文，数量由已发出的 RPC 限定。
        if (!internal && (queue_.size() >= 4096 || bytes > (64u << 20) - queuedBytes_))
            return false;
        queue_.push_back({std::move(fn), bytes});
        queuedBytes_ += bytes;
    }
    ready_.notify_one();
    return true;
}

void RaftCore::run() {
    auto name = "raft-" + std::to_string(id_);
    pthread_setname_np(pthread_self(), name.c_str());
    timers_.addTimer(60, [this] {
        if (leader()) replicate();
    }, true);
    resetElection();
    for (;;) {
        // 在两条任务之间检查单调时钟，连续收到请求也不能饿死心跳和选举。
        timers_.runExpired();
        Job job;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            if (queue_.empty() && accepting_) {
                auto wake = std::chrono::system_clock::now() +
                            std::chrono::milliseconds(timers_.nextTimeoutMs(60));
                ready_.wait_until(lock, wake, [this] { return !queue_.empty() || !accepting_; });
            }
            if (queue_.empty()) {
                if (!accepting_) break;
                continue;
            }
            job = std::move(queue_.front());
            queue_.pop_front();
            queuedBytes_ -= job.bytes;
        }
        // 不在队列锁内执行状态机，慢操作期间 IO 和业务线程仍能提交任务。
        job.fn(*this);
    }
    role_ = Follower;
    for (auto &[index, done] : pending_) done(false, {});
    pending_.clear();
}
} // namespace MyKVRaft::raft

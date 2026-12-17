#include "rpc/RpcWorkerPool.h"
#include <algorithm>
#include <stdexcept>

namespace MyKVRaft::rpc {

RpcWorkerPool::RpcWorkerPool(Options options) : options_(options) {
    if (!options.maxThreads || !options.maxQueued || !options.maxQueuedBytes ||
        options.idleTimeout.count() <= 0)
        throw std::invalid_argument("RPC worker limits and idle timeout must be positive");
}

RpcWorkerPool::~RpcWorkerPool() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stopping_ = true;
    }
    ready_.notify_all();
    // 先处理完已接收的任务。等待线程退出时不能持有队列锁。
    for (auto &worker : workers_)
        if (worker.thread.joinable()) worker.thread.join();
}

RpcWorkerPool::Stats RpcWorkerPool::stats() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return {live_, busy_, jobs_.size(), bytes_};
}

// 调用方持锁。线程退出前标记槽位，复用时回收旧句柄，槽位总数有界。
bool RpcWorkerPool::grow() {
    auto it = std::find_if(workers_.begin(), workers_.end(),
                           [](const Worker &slot) { return slot.retired; });
    Worker &slot = it == workers_.end() ? workers_.emplace_back() : *it;
    if (slot.thread.joinable()) slot.thread.join();
    try {
        slot.thread = std::thread(&RpcWorkerPool::run, this, std::ref(slot));
    } catch (const std::system_error &) {
        slot.retired = true;
        return false;
    }
    slot.retired = false;
    ++live_;
    return true;
}

bool RpcWorkerPool::trySubmit(std::function<void()> task, size_t bytes) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!task || stopping_ || jobs_.size() >= options_.maxQueued ||
            bytes > options_.maxQueuedBytes - bytes_) return false;

        // 已唤醒但还没取走任务的线程也计入空闲数，突发流量才需要新线程。
        if (jobs_.size() >= live_ - busy_ && live_ < options_.maxThreads) {
            if (!grow() && !live_) return false;
        }
        jobs_.push_back({std::move(task), bytes});
        bytes_ += bytes;
    }
    ready_.notify_one();
    return true;
}

void RpcWorkerPool::run(Worker &self) {
    std::unique_lock<std::mutex> lock(mutex_);
    for (;;) {
        const auto deadline = std::chrono::system_clock::now() + options_.idleTimeout;
        ready_.wait_until(lock, deadline,
                        [this] { return stopping_ || !jobs_.empty(); });
        if (jobs_.empty()) {
            self.retired = true;
            --live_;
            return;
        }
        Job job = std::move(jobs_.front());
        jobs_.pop_front();
        bytes_ -= job.bytes;
        ++busy_;
        lock.unlock();
        // 业务代码及捕获对象的析构均在锁外执行。
        try {
            job.task();
        } catch (...) {
            // 单个任务抛出异常不能导致工作线程退出。
        }
        job.task = {};
        lock.lock();
        --busy_;
    }
}
} // namespace MyKVRaft::rpc

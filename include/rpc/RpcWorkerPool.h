#pragma once
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <list>
#include <mutex>
#include <thread>

namespace MyKVRaft::rpc {

// 每个 RpcServer 独享一个池。启动时不创建线程，首次请求到达再扩容。
class RpcWorkerPool {
public:
    struct Options {
        size_t maxThreads = 4;
        size_t maxQueued = 256;
        std::chrono::milliseconds idleTimeout{30000};
        size_t maxQueuedBytes = 64 * 1024 * 1024;
    };
    struct Stats {
        size_t threads;
        size_t busy;
        size_t queued;
        size_t queuedBytes;
    };
    explicit RpcWorkerPool(Options options);
    ~RpcWorkerPool();
    RpcWorkerPool(const RpcWorkerPool &) = delete;
    RpcWorkerPool &operator=(const RpcWorkerPool &) = delete;

    // 不等待空闲工作线程。返回 false 时调用方负责发送过载响应。
    bool trySubmit(std::function<void()> task, size_t bytes);
    Stats stats() const;

private:
    struct Job {
        std::function<void()> task;
        size_t bytes;
    };
    struct Worker {
        std::thread thread;
        bool retired = false;
    };
    void run(Worker &self);
    bool grow();

    const Options options_;
    mutable std::mutex mutex_;
    std::condition_variable ready_;
    std::deque<Job> jobs_;
    std::list<Worker> workers_;
    size_t live_ = 0, busy_ = 0, bytes_ = 0;
    bool stopping_ = false;
};
} // namespace MyKVRaft::rpc

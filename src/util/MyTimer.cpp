#include "util/MyTimer.h"
#include <time.h>

using namespace MyKVRaft;

// 获取当前启动的毫秒数
// 系统从启动到当前时刻的毫秒数
static uint64_t GetElapsedMS() {
  struct timespec ts = {0};
  clock_gettime(CLOCK_MONOTONIC_RAW, &ts);
  return ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

bool Timer::Comparator::operator()(const Timer::ptr &lhs, const Timer::ptr &rhs) const {
  if (!lhs && !rhs) {
    return false;
  }
  if (!lhs) {
    return true;
  }
  if (!rhs) {
    return false;
  }
  if (lhs->next_ < rhs->next_) {
    return true;
  }
  if (rhs->next_ < lhs->next_) {
    return false;
  }
  return lhs.get() < rhs.get();//防止set只根据next_字段认为二者相同而去重
}

Timer::Timer(uint64_t ms, std::function<void()> cb, bool recuring)
    : recurring_(recuring), ms_(ms), cb_(cb), manager_(manager) {
  next_ = GetElapsedMS() + ms_;
}
Timer::Timer(uint64_t next) : next_(next) {}
bool Timer::cancel() {
  RWMutex::WriteLock lock(manager_->mutex_);
  if (cb_) {
    cb_ = nullptr;
    auto it = manager_->timers_.find(shared_from_this());
    manager_->timers_.erase(it);
    return true;
  }
  return false;
}
bool Timer::refresh() {
  RWMutex::RWMutex::WriteLock lock(manager_->mutex_);
  if (!cb_) {
    return false;
  }
  auto it = manager_->timers_.find(shared_from_this());
  if (it == manager_->timers_.end()) {
    return false;
  }
  manager_->timers_.erase(it);
  next_ = GetElapsedMS() + ms_;
  manager_->timers_.insert(shared_from_this());
  return true;
}

// 重置定时器，重新设置定时器触发时间
// from_now = true: 下次出发时间从当前时刻开始计算
// from_now = false: 下次触发时间从上一次开始计算
bool Timer::reset(uint64_t ms, bool from_now) {
  if (ms == ms_ && !from_now) {
    return true;
  }
  RWMutex::WriteLock lock(manager_->mutex_);
  if (!cb_) {
    return true;
  }
  auto it = manager_->timers_.find(shared_from_this());
  if (it == manager_->timers_.end()) {
    return false;
  }
  manager_->timers_.erase(it);
  uint64_t start = 0;
  if (from_now) {
    start = GetElapsedMS();
  } else {
    start = next_ - ms_;
  }
  ms_ = ms;
  next_ = start + ms_;
  manager_->addTimer(shared_from_this(), lock);
  return true;
}
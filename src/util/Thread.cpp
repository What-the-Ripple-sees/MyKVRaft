#include "util/Thread.h"
#include "util/CurrentThread.h"
#include<semaphore.h>
#include<assert.h>

using namespace MyKVRaft;

std::atomic_int Thread::numCreated_(0);

Thread::Thread(ThreadFunc func, const std::string &name)
    : started_(false),
      joined_(false),
      tid_(0),
      func_(std::move(func)),
      name_(name)
{
    setDefaultName();
}
Thread::~Thread()
{
    if(started_&&!joined_)
    {
        thread_->detach(); 
    }
}

void Thread::start()
{
    assert(!started_);
    started_=true;
    auto func = func_;                    // 值捕获,脱离 this
    auto sem  = std::make_shared<sem_t>(); // 堆上,生命周期不依赖栈
    sem_init(sem.get(), false, 0);
    thread_ = std::make_shared<std::thread>([this, func, sem]() {
        tid_ = CurrentThread::tid();      // 仍访问 this,需保证对象存活
        sem_post(sem.get());
        func();
    });

    /*
    **上面匿名函数在成员函数里捕获的是 this 指针的副本。
    **子线程执行时通过 this 访问 tid_ 和 func_。
    **如果 Thread 对象在子线程跑完之前被析构，这两个访问就是悬空指针，属于未定义行为。
    */
    sem_wait(sem.get());
}
void Thread::join()
{
    joined_=true;
    thread_->join();
}

void Thread::setDefaultName()
{
    int num=++numCreated_;
    if(name_.empty())
    {
        char buf[32]={0};
        snprintf(buf,sizeof(buf),"Thread%d",num);
        name_=buf;
    }
}
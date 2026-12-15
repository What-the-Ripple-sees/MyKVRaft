#include "net/EventLoopThread.h"
#include "net/EventLoop.h"
#include <memory>

using namespace MyKVRaft;

EventLoopThread::EventLoopThread(const ThreadInitCallback &cb,
                                 const std::string &name)
                                 :loop_(nullptr),
                                 exiting_(false),
                                 thread_(std::bind(&EventLoopThread::threadFunc_,this),name),
                                 mutex_(),
                                 cond_(),
                                 callback_(cb)
{
}
EventLoopThread::~EventLoopThread()
{
    exiting_=true;
    if(loop_!=nullptr)
    {
        loop_->quit();
        thread_.join();
    }
}

EventLoop *EventLoopThread::startLoop()
{
    thread_.start();//启动新线程
    EventLoop* loop=nullptr;
    {
        std::unique_lock<std::mutex> lock(mutex_);
        while(loop_==nullptr)
        {
            cond_.wait(lock);
        }
        loop=loop_;
    }
    return loop;
}

//实际为新线程的线程体函数
void EventLoopThread::threadFunc_()
{
    EventLoop loop; //创建一个EventLoop并在EventLoopThread::startLoop返回
    if(callback_)
    {
        callback_(&loop);
    }
    {
        std::unique_lock<std::mutex> lock(mutex_);
        loop_=&loop;
        cond_.notify_one();
    }
    loop.loop();
    {
        std::unique_lock<std::mutex> lock(mutex_);
        loop_=nullptr;
    }
}
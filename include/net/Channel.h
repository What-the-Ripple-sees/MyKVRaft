#pragma once
#include "util/NonCopyable.h"
#include "util/Timestamp.h"
#include <functional>
#include <memory>

namespace MyKVRaft
{
    class EventLoop;

    // 封装socketfd和感兴趣的事件，并绑定触发返回的具体事件
    class Channel : noncopyable
    {
    public:
        using EventCallback = std::function<void()>;
        using ReadEventCallback = std::function<void(Timestamp)>;
        Channel(EventLoop *loop, int fd);
        ~Channel();

        // fd得到epoll通知后处理事件
        void handleEvent(Timestamp timestamp);

        // 设置回调函数对象
        void setReadCallback(ReadEventCallback cb) { readCallback_ = std::move(cb); }
        void setWriteCallback(EventCallback cb) { writeCallback_ = std::move(cb); }
        void setCloseCallback(EventCallback cb) { closeCallback_ = std::move(cb); }
        void setErrorCallback(EventCallback cb) { errorCallback_ = std::move(cb); }

        // 防止当前channel已经被手动remove，channel还在执行回调
        void tie(const std::shared_ptr<void> &);

        int fd() const { return fd_; }
        int events() const { return events_; }
        void set_revents(int revt) { revents_ = revt; }

        // 设置fd监听与否的事件
        void enableReading()
        {
            events_ |= KReadEvent;
            update();
        }
        void disableReading()
        {
            events_ &= ~KReadEvent;
            update();
        }
        void enableWriting()
        {
            events_ |= KWriteEvent;
            update();
        }
        void disableWriting()
        {
            events_ &= ~KWriteEvent;
            update();
        }
        void disableAll()
        {
            events_ = KNoneEvent;
            update();
        }

        // 返回事件监听状态
        bool isNoneEvent() const { return events_ == KNoneEvent; }
        bool isWriting() const { return events_ & KWriteEvent; }
        bool isReading() const { return events_ & KReadEvent; }

        int index() { return index_; }
        void set_index(int idx) { index_ = idx; }

        EventLoop *ownerLoop() { return loop_; }
        void remove();

    private:
        void update();
        void handleEventWithGuard(Timestamp receiveTime);

        static const int KNoneEvent;
        static const int KReadEvent;
        static const int KWriteEvent;

        EventLoop *loop_; // 事件循环
        const int fd_;    // fd
        int events_;      // 注册fd感兴趣的事件
        int revents_;     // epoll返回具体发生的事件
        int index_;

        std::weak_ptr<void> tie_;
        bool tied_;

        // 由于channel通道能够获知触发的事件revents_，所有它负责调用具体事件的回调
        ReadEventCallback readCallback_;
        EventCallback writeCallback_;
        EventCallback closeCallback_;
        EventCallback errorCallback_;
    };
} // namespace MyKVRaft

#pragma once

//#include "NonCopyable.h"
#include <cstdint>
#include <mutex>
#include "util/NonCopyable.h"

namespace MyKVRaft{
namespace Net{

    class EventLoop;

    //包装fd的基类
    class File:noncopyable
    {
    public:
        class Register:noncopyable{
        public:
            Register(Net::EventLoop& eventEventLoop,File& file,uint32_t fileEvents);
            virtual ~Register();

            //取消该fd所有注册的事件
            void disableForever();
            //修改或者注册新的事件
            void setEvents(uint32_t events);

            Net::EventLoop& eventEventLoop_;
        private:
            std::mutex mutex_;
            File* file_;
        };
        
        explicit File(int fd);
        virtual ~File();

        //fd对应事件触发时执行的回调操作
        virtual void handleFileEvent(uint32_t events) = 0;

        int fd()const{return fd_;}
    private:
        int fd_;
    };
    

} // namespace Net
} // namespace MyKVRaft

#include <sys/epoll.h>
#include <cstring>
#include <unistd.h>

#include "net/File.h"
#include "net/EventLoop.h"
#include "util/Logger.h"

using namespace MyKVRaft;
using namespace MyKVRaft::Net;

//// class File::Resgiter ////
File::Register::Register(EventLoop& eventEventLoop,File& file,uint32_t fileEvents):eventEventLoop_(eventEventLoop),mutex_(),file_(&file)
{
    //std::lock_guard<std::mutex> lock(mutex_);
    struct epoll_event event;
    memset(&event, 0, sizeof(event));
    event.events = fileEvents;
    event.data.ptr = this->file_;
    int r = epoll_ctl(eventEventLoop.epollfd_, EPOLL_CTL_ADD,
                      this->file_->fd(), &event);
    if (r != 0) {
        LOG_ERROR("File::Resgiter::Resgiter() error!");
    }
}

File::Register::~Register()
{
    disableForever();
}

void File::Register::disableForever()
{
    std::lock_guard<std::mutex> lock(mutex_);
    if(file_==nullptr)
    {
        return;
    }
    //TODO:唤醒Event EventLoop wakeupfd

    int r = epoll_ctl(eventEventLoop_.epollfd_, EPOLL_CTL_DEL, file_->fd(), NULL);
    if (r != 0) {
        LOG_ERROR("Removing file %d event with epoll_ctl failed: %s",
              file_->fd(), strerror(errno));
    }
    file_ = nullptr;
}
//// class File ////

File::File(int fd)
    : fd_(fd)
{
}

File::~File()
{
    ::close(fd_);
}
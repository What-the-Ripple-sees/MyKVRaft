#include "net/Connector.h"
#include "net/Channel.h"
#include "net/EventLoop.h"
#include "net/Socket.h"
#include <algorithm>
#include <cerrno>
#include <sys/socket.h>
#include <unistd.h>

namespace MyKVRaft
{
    // 当前 epoll 批次可能仍持有 Channel 裸指针，等分发结束再释放。
    static int detachChannel(std::shared_ptr<Channel> channel)
    {
        int fd = channel->fd();
        channel->remove();
        channel->ownerLoop()->queueInLoop([channel] {});
        return fd;
    }

    Connector::Connector(EventLoop *loop, const InetAddress &serverAddr)
        : loop_(loop), serverAddr_(serverAddr)
    {
    }

    Connector::~Connector()
    {
        if (timer_)
            timer_->cancel();
        if (channel_)
        {
            // 若循环退出后不再处理任务，任务析构也会释放 fd。
            auto socket = std::make_shared<Socket>(channel_->fd());
            loop_->runInLoop([channel = std::move(channel_), socket] {
                detachChannel(channel);
            });
        }
    }

    void Connector::start()
    {
        loop_->runInLoop([self = shared_from_this()] { self->startInLoop(); });
    }

    void Connector::stop()
    {
        loop_->runInLoop([self = shared_from_this()] { self->stopInLoop(); });
    }

    void Connector::restart()
    {
        loop_->runInLoop([self = shared_from_this()] {
            self->stopInLoop();
            self->startInLoop();
        });
    }

    void Connector::stopInLoop()
    {
        if (timer_)
        {
            timer_->cancel();
            timer_.reset();
        }
        if (channel_)
            ::close(detachChannel(std::move(channel_)));
        state_ = kDisconnected;
        retryDelayMs_ = kInitialDelayMs;
    }

    void Connector::startInLoop()
    {
        if (state_ != kDisconnected || timer_)
            return;

        int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
        if (fd < 0)
        {
            retry(errno);
            return;
        }

        const auto *addr = reinterpret_cast<const sockaddr *>(serverAddr_.getSocketAddr());
        int error = ::connect(fd, addr, sizeof(sockaddr_in)) == 0 ? 0 : errno;
        if (error != 0 && error != EINPROGRESS && error != EINTR && error != EISCONN)
        {
            ::close(fd);
            retry(error);
            return;
        }

        state_ = kConnecting;
        channel_ = std::make_shared<Channel>(loop_, fd);
        channel_->tie(shared_from_this());
        // 同一次 epoll 通知可能包含 HUP、ERR 和 OUT，旧事件不能影响下一次尝试。
        auto ready = [this, source = channel_.get()] {
            if (source == channel_.get())
                finishConnect(0);
        };
        channel_->setWriteCallback(ready);
        channel_->setErrorCallback(ready);
        channel_->setCloseCallback(ready);
        channel_->enableWriting();
        timer_ = loop_->runAfter(kConnectTimeoutMs, [weak = weak_from_this()] {
            if (auto self = weak.lock())
                self->finishConnect(ETIMEDOUT);
        });
    }

    void Connector::finishConnect(int error)
    {
        timer_->cancel();
        timer_.reset();
        int fd = detachChannel(std::move(channel_));
        socklen_t len = sizeof(error);
        if (!error && ::getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &len) < 0)
            error = errno;

        // 目标端口未监听时，本地临时端口可能恰好等于目标端口，导致自连接。
        sockaddr_in local{};
        if (!error)
        {
            len = sizeof(local);
            const auto *peer = serverAddr_.getSocketAddr();
            if (::getsockname(fd, reinterpret_cast<sockaddr *>(&local), &len) < 0)
                error = errno;
            else if (local.sin_port == peer->sin_port && local.sin_addr.s_addr == peer->sin_addr.s_addr)
                error = EADDRNOTAVAIL;
        }
        if (error)
        {
            ::close(fd);
            retry(error);
            return;
        }

        state_ = kConnected;
        retryDelayMs_ = kInitialDelayMs;
        if (newConnectionCallback_)
            newConnectionCallback_(fd, InetAddress(local));
        else
        {
            ::close(fd);
            state_ = kDisconnected;
        }
    }

    void Connector::retry(int error)
    {
        state_ = kDisconnected;
        timer_ = loop_->runAfter(retryDelayMs_, [weak = weak_from_this()] {
            if (auto self = weak.lock())
            {
                self->timer_.reset();
                self->startInLoop();
            }
        });
        retryDelayMs_ = std::min(retryDelayMs_ * 2, kMaxDelayMs);
        if (errorCallback_)
            errorCallback_(error);
    }
} // namespace MyKVRaft

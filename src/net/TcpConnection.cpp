#include "net/TcpConnection.h"
#include "util/Logger.h"
#include "net/Socket.h"
#include "net/Channel.h"
#include "net/EventLoop.h"
#include <errno.h>
#include <sys/types.h>
#include <sys/socket.h>

using namespace MyKVRaft;
static EventLoop *CheckLoopNotNull(EventLoop *loop)
{
    if (loop == nullptr)
    {
        LOG_FATAL("%s:%s;%d TcpConnection Loop is nullptr! \n", __FILE__, __FUNCTION__, __LINE__);
    }
    return loop;
}

TcpConnection::TcpConnection(EventLoop *loop,
                             const std::string name,
                             int sockfd,
                             const InetAddress &localAddr,
                             const InetAddress &peerAddr)
    : loop_(CheckLoopNotNull(loop)),
      name_(name),
      state_(kConnecting),
      reading_(true),
      socket_(new Socket(sockfd)),
      channel_(new Channel(loop, sockfd)),
      localAddr_(localAddr),
      peerAddr_(peerAddr),
      highWaterMark_(64 * 1024 * 1024)

{
    channel_->setReadCallback(std::bind(&TcpConnection::handleRead, this, std::placeholders::_1));
    channel_->setWriteCallback(std::bind(&TcpConnection::handleWrite, this));
    channel_->setCloseCallback(std::bind(&TcpConnection::handleClose, this));
    channel_->setErrorCallback(std::bind(&TcpConnection::handleError, this));

    LOG_INFO("TcpConnection::ctor [%s] at fd=%d \n", name_.c_str(), sockfd);
    socket_->setKeepAlive(true);
}
TcpConnection::~TcpConnection()
{
    LOG_INFO("TcpConnection::dtor [%s] at fd=%d,state=%d \n", name_.c_str(), channel_->fd(), (int)state_);
}

void TcpConnection::send(const std::string &buf)
{
    if (!connected() || buf.empty())
        return;
    if (loop_->isInLoopThread())
        sendInLoop(buf.data(), buf.size());
    else
    {
        // 调用方返回后，连接和消息都必须存活到所属线程执行任务。
        loop_->queueInLoop([self = shared_from_this(), buf] {
            self->sendInLoop(buf.data(), buf.size());
        });
    }
}

// 对端断开时避免 SIGPIPE。临时不可写时由 EPOLLOUT 继续发送。
static ssize_t sendBytes(int fd, const void *data, size_t len)
{
    ssize_t n;
    do
    {
        n = ::send(fd, data, len, MSG_NOSIGNAL);
    } while (n < 0 && errno == EINTR);
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
        return 0;
    return n;
}

void TcpConnection::sendInLoop(const void *data, size_t len)
{
    if (!connected())
        return;

    size_t written = 0;
    if (!channel_->isWriting() && outputBuffer_.readableBytes() == 0)
    {
        ssize_t n = sendBytes(channel_->fd(), data, len);
        if (n < 0)
        {
            handleClose();
            return;
        }
        written = static_cast<size_t>(n);
        if (written == len)
        {
            if (writeCompleteCallback_)
                loop_->queueInLoop(std::bind(writeCompleteCallback_, shared_from_this()));
            return;
        }
    }

    // 保留未发送的数据，监听可写事件，跨过高水位线时通知上层。
    size_t oldLen = outputBuffer_.readableBytes();
    size_t remaining = len - written;
    if (oldLen + remaining >= highWaterMark_ && oldLen < highWaterMark_ && highWaterMarkCallback_)
        loop_->queueInLoop(std::bind(highWaterMarkCallback_, shared_from_this(), oldLen + remaining));
    outputBuffer_.append(static_cast<const char *>(data) + written, remaining);
    if (!channel_->isWriting())
        channel_->enableWriting();
}

void TcpConnection::connectEstablished()
{
    setState(kConnected);
    channel_->tie(shared_from_this());
    channel_->enableReading();
    if (connectionCallback_)
        connectionCallback_(shared_from_this());
}

void TcpConnection::connectDestoryed()
{
    if (connected() || state_ == kDisconnecting)
    {
        setState(kDisconnected);
        channel_->disableAll();
        if (connectionCallback_)
            connectionCallback_(shared_from_this());
    }
    channel_->remove();
}

void TcpConnection::shutdown()
{
    if (!connected())
        return;
    // 在同一线程内变更状态，保证此前已排队的 send 先执行。
    loop_->runInLoop([self = shared_from_this()] {
        if (self->connected())
        {
            self->setState(kDisconnecting);
            self->shutdownInLoop();
        }
    });
}

void TcpConnection::forceClose()
{
    if (disconnected())
        return;
    loop_->runInLoop([self = shared_from_this()] {
        if (!self->disconnected())
        {
            ::shutdown(self->channel_->fd(), SHUT_RDWR);
            self->handleClose();
        }
    });
}

void TcpConnection::shutdownInLoop()
{
    if (!channel_->isWriting())
        socket_->shutdownWrite();
}

void TcpConnection::handleRead(Timestamp receiveTime)
{
    if (disconnected())
        return;
    int saveErrno = 0;
    ssize_t n = inputBuffer_.readFd(channel_->fd(), &saveErrno);
    if (n > 0)
    {
        if (messageCallback_)
            messageCallback_(shared_from_this(), &inputBuffer_, receiveTime);
        else
            inputBuffer_.retrieveAll();
    }
    else if (n == 0)
        handleClose();
    else if (saveErrno != EAGAIN && saveErrno != EWOULDBLOCK && saveErrno != EINTR)
    {
        LOG_ERROR("TcpConnection::handleRead errno=%d", saveErrno);
        handleClose();
    }
}

void TcpConnection::handleWrite()
{
    if (!channel_->isWriting() || disconnected())
        return;
    ssize_t n = sendBytes(channel_->fd(), outputBuffer_.peek(), outputBuffer_.readableBytes());
    if (n < 0)
    {
        handleClose();
        return;
    }
    outputBuffer_.retrieve(n);
    if (outputBuffer_.readableBytes() == 0)
    {
        channel_->disableWriting();
        if (writeCompleteCallback_)
            loop_->queueInLoop(std::bind(writeCompleteCallback_, shared_from_this()));
        if (state_ == kDisconnecting)
            shutdownInLoop();
    }
}

void TcpConnection::handleClose()
{
    if (disconnected())
        return;
    LOG_INFO("TcpConnection::handleClose fd=%d,state=%d\n", channel_->fd(), (int)state_);
    setState(kDisconnected);
    channel_->disableAll();

    TcpConnectionPtr connPtr(shared_from_this());
    if (connectionCallback_)
        connectionCallback_(connPtr);
    if (closeCallback_)
        closeCallback_(connPtr);
}

void TcpConnection::handleError()
{
    if (disconnected())
        return;
    int err = 0;
    socklen_t len = sizeof err;
    if (::getsockopt(channel_->fd(), SOL_SOCKET, SO_ERROR, &err, &len) < 0)
        err = errno;
    LOG_ERROR("TcpConnection::handleError name:%s -SO_ERROR:%d \n", name_.c_str(), err);
    handleClose();
}

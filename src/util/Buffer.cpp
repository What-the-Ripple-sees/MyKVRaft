#include "util/Buffer.h"
#include <errno.h>
#include <sys/uio.h>
#include <unistd.h>

using namespace MyKVRaft;
// 从fd读取数据
// buffer是有大小的，但从fd读取数据时，不知道tcp数据的最终大小
ssize_t Buffer::readFd(int fd, int *saveErrno)
{
    char extraBuf[65536] = {0}; // 栈上空间,64K
    struct iovec vec[2];
    const size_t writeable = writeableBytes(); // Buffer剩余可写入空间

    vec[0].iov_base = begin() + writeIndex_;
    vec[0].iov_len = writeable;
    vec[1].iov_base = extraBuf;
    vec[1].iov_len = sizeof extraBuf;

    const int iovcnt = (writeable < sizeof extraBuf) ? 2 : 1;
    const ssize_t n = ::readv(fd, vec, iovcnt);

    if (n < 0)
    {
        *saveErrno = errno;
    }
    else if (n <= writeable)
    {
        writeIndex_ += n;
    }
    else
    {
        writeIndex_ = buffer_.size();
        append(extraBuf, n - writeable);
    }
    return n;
}

ssize_t Buffer::writeFd(int fd, int *saveErrno)
{
    ssize_t n = ::write(fd, peek(), readableBytes());
    if (n < 0)
    {
        *saveErrno = errno;
    }
    return n;
}
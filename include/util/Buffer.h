#pragma once

// #include <cstddef>
#include <vector>
#include <cstddef>
#include <string>
#include <algorithm>

namespace MyKVRaft
{
    // 网络底层的缓冲区定义
    class Buffer
    {
    public:
        static const size_t kCheapPrepend = 8;
        static const size_t kInitialSize = 1024;

        explicit Buffer(size_t initialSize = kInitialSize)
            : buffer_(kCheapPrepend + initialSize),
              readIndex_(kCheapPrepend),
              writeIndex_(kCheapPrepend)
        {
        }

        ~Buffer() = default;

        size_t readableBytes() const
        {
            return writeIndex_ - readIndex_;
        }

        size_t writeableBytes() const
        {
            return buffer_.size() - writeIndex_;
        }

        size_t prependableBytes() const
        {
            return readIndex_;
        }

        const char *peek() const // 返回缓冲区可读数据的起始地址
        {
            return begin() + readIndex_;
        }

        void retrieve(size_t len) // 读取数据后对缓冲区相关成员变量更新
        {
            if (len < readableBytes())
            {
                readIndex_ += len;
            }
            else
                retrieveAll();
        }
        void retrieveAll()
        {
            readIndex_ = writeIndex_ = kCheapPrepend;
        }
        std::string retrieveAllAsString() // 把onMessage函数上报的buffer数据转成string类型
        {
            return retrieveAsString(readableBytes());
        }
        std::string retrieveAsString(size_t len)
        {
            std::string result(peek(), len);
            retrieve(len);
            return result;
        }

        // 检查可写空间是否足够
        void ensureWriteableBytes(size_t len)
        {
            if (writeableBytes() < len)
            {
                makeSpace(len);
            }
        }

        char *beginWrite()
        {
            return begin() + writeIndex_;
        }
        const char *beginWrite() const
        {
            return begin() + writeIndex_;
        }

        void append(const char *data, size_t len)
        {
            ensureWriteableBytes(len);
            std::copy(data, data + len, beginWrite());
            writeIndex_ += len;
        }

        ssize_t readFd(int fd, int *saveErrno);
        ssize_t writeFd(int fd, int *saveErrno);

    private:
        char *begin()
        {
            return &(*buffer_.begin()); // vector首元素起始地址
        }
        const char *begin() const
        {
            return &(*buffer_.begin());
        }

        void makeSpace(size_t len)
        {
            if (writeableBytes() + prependableBytes() < len + kCheapPrepend)
            {
                buffer_.resize(writeIndex_ + len);
            }
            else
            {
                size_t readable = readableBytes();
                std::copy(begin() + readIndex_, begin() + writeIndex_, begin() + kCheapPrepend);
                readIndex_ = kCheapPrepend;
                writeIndex_ = readIndex_ + readable;
            }
        }

        std::vector<char> buffer_;
        size_t readIndex_;
        size_t writeIndex_;
    };

} // namespace MyKVRaft

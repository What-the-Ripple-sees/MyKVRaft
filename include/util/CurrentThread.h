#pragma once

#include <unistd.h>
#include <sys/syscall.h>

namespace MyKVRaft
{
    /*
    muduo 网络库中获取的线程 ID 与 C++11 的 std::this_thread::get_id() 在本质上是两种完全不同层面的标识符。
    核心区别在于，muduo 获取的是操作系统内核视角的、全局唯一的整数 TID，而 C++11 返回的是C++标准库视角的、用于语言层面抽象的不透明标识。
    */
    namespace CurrentThread
    {
        extern __thread int t_cacheTid;

        void cacheTid();

        inline int tid()
        {
            if (__builtin_expect(t_cacheTid == 0, 0))
            {
                cacheTid();
            }
            return t_cacheTid;
        }
    }
    // namespace CurrentThread
} // namespace MyKVRaft

#include "util/CurrentThread.h"
namespace MyKVRaft
{
    namespace CurrentThread
    {
        __thread int t_cacheTid = 0;

        void cacheTid()
        {
            if (t_cacheTid == 0)
            {
                t_cacheTid = static_cast<pid_t>(::syscall(SYS_gettid)); // 使用Linux系统调用
            }
        }
    }
} // namespace MyKVRaft

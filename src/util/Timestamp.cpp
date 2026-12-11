#include "util/Timestamp.h"
#include <time.h>
namespace MyKVRaft
{
    Timestamp::Timestamp() : microSecondSinceEpoch_(0) {}

    Timestamp::Timestamp(int64_t microSecondSinceEpoch) : microSecondSinceEpoch_(microSecondSinceEpoch) {}

    Timestamp Timestamp::now()
    {
        return Timestamp(time(nullptr));
    }

    std::string Timestamp::toString() const
    {
        char buf[28] = {0};
        tm *tm_time = localtime(&microSecondSinceEpoch_);
        snprintf(buf, 128, "%4d/%02d/%02d %02d:%02d:%02d",
                 tm_time->tm_year + 1990,
                 tm_time->tm_mon + 1,
                 tm_time->tm_mday,
                 tm_time->tm_hour,
                 tm_time->tm_min,
                 tm_time->tm_sec);
        return buf;
    }
}

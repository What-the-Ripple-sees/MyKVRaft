#include "util/Timestamp.h"
#include <chrono>
#include <ctime>
namespace MyKVRaft
{
    Timestamp::Timestamp() : microSecondSinceEpoch_(0) {}

    Timestamp::Timestamp(int64_t microSecondSinceEpoch) : microSecondSinceEpoch_(microSecondSinceEpoch) {}

    Timestamp Timestamp::now()
    {
        using namespace std::chrono;
        return Timestamp(duration_cast<microseconds>(system_clock::now().time_since_epoch()).count());
    }

    std::string Timestamp::toString() const
    {
        char buf[28] = {0};
        const time_t seconds = microSecondSinceEpoch_ / 1000000;
        tm local{};
        if (localtime_r(&seconds, &local))
            strftime(buf, sizeof(buf), "%Y/%m/%d %H:%M:%S", &local);
        return buf;
    }
}

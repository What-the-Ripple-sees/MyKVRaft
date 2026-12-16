#pragma once

#include <cstdint>
#include <string>
namespace MyKVRaft
{
    class Timestamp
    {
    public:
        Timestamp();
        explicit Timestamp(int64_t microSecondSinceEpoch);
        static Timestamp now();
        int64_t microSecondsSinceEpoch() const { return microSecondSinceEpoch_; }
        std::string toString() const;

    private:
        int64_t microSecondSinceEpoch_;
    };
}

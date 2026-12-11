#include "util/Logger.h"
#include "util/Timestamp.h"
#include <iostream>


using namespace MyKVRaft;
// 获取类唯一对象
Logger& Logger::instance()
{
    static Logger logger;
    return logger;
}

// 设置日志级别
void Logger::setLogLevel(int level)
{
    logLevel_=level;
}
// 写日志
void Logger::log(std::string message)
{
    switch (logLevel_)
    {
    case INFO:
        std::cout<<"[INFO]";
        break;
    case ERROR:
        std::cout<<"[ERROR]";
        break;
    case FATAL:
        std::cout<<"[FATAL]";
        break;
    case DEBUG:
        std::cout<<"[DEBUG]";
        break;
    default:
        break;
    }
    //打印时间和消息
    std::cout<<Timestamp::now().toString()<<":"<<message<<std::endl;
    //std::cout<<message<<std::endl;
}
#include "net/TcpServer.h"
#include "util/Logger.h"
#include <string>

using namespace MyKVRaft;
class Echoserver
{
private:
    void onConnection(const TcpConnectionPtr &conn)
    {
        if(conn->connected())
        {
            LOG_INFO("Connection UP :%s",conn->peerAddress().toIpPort().c_str());
        }
        else
        {
            LOG_INFO("Connection Down :%s",conn->peerAddress().toIpPort().c_str());
        }
    }
    void onMessage(const TcpConnectionPtr& conn,Buffer* buf,Timestamp time)
    {
        std::string msg=buf->retrieveAllAsString();
        conn->send(msg);
        conn->shutdown();
    }

    EventLoop* loop_;
    TcpServer server_;
public:
    Echoserver(EventLoop* loop,const InetAddress &addr,const std::string& name)
    :server_(loop,addr,name),loop_(loop)
    {
        server_.setConnectionCallback(std::bind(&Echoserver::onConnection,this,std::placeholders::_1));
        server_.setMessageCallback(std::bind(&Echoserver::onMessage,this,std::placeholders::_1,std::placeholders::_2,std::placeholders::_3));
        server_.setThreadNum(4);
    }
    ~Echoserver()=default;

    void start()
    {
        server_.start();
    }
};



int main()
{
    EventLoop loop;
    InetAddress addr(8000);
    Echoserver server(&loop,addr,"EchoServer-01");
    server.start();
    loop.loop();
    return 0;
}
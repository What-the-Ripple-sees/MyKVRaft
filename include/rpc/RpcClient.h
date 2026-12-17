#pragma once
#include "net/TcpClient.h"
#include "net/EventLoop.h"
#include "rpc/RpcProtocol.h"
#include <chrono>

namespace MyKVRaft::rpc {
struct RpcController {
    using Clock = std::chrono::steady_clock;
    uint64_t id;
    Clock::time_point deadline;
    std::string peer;
    Error error = Error::OK;
    std::string message;
    bool canceled() const { return error == Error::CANCELED; }
};

// EventLoop 必须比通道活得更久。在所属线程构造和销毁，调用与取消可跨线程。
class RpcChannel : noncopyable {
public:
    using Done = std::function<void(RpcController, std::string)>;
    RpcChannel(EventLoop *, const InetAddress &, size_t limit = 1024);
    virtual ~RpcChannel();
    void connect(std::function<void(bool)> onChange = {});
    void stop();
    void cancel(uint64_t id);
    bool connected() const;
    size_t pending() const;
    uint64_t call(Method, std::string, Done, uint32_t timeoutMs,
                  Error localError = Error::OK);
private:
    struct State;
    std::shared_ptr<State> state_;
};

class RpcClient : public RpcChannel {
public:
    using RpcChannel::RpcChannel;
    template<class Response, class Request, class Callback>
    uint64_t asyncCall(Method method, const Request &input, Callback callback,
                       uint32_t timeoutMs = 3000) {
        std::string body;
        bool ok = RpcCodec::pack(input, body);
        return call(method, std::move(body),
            [callback = std::move(callback)](RpcController ctl, std::string bytes) {
                Response result;
                if (ctl.error == Error::OK && !result.ParseFromArray(bytes.data(), int(bytes.size()))) {
                    ctl.error = Error::DESERIALIZE_ERROR;
                    ctl.message = "invalid response payload";
                    result.Clear();
                }
                callback(std::move(ctl), std::move(result));
            }, timeoutMs, ok ? Error::OK : Error::SERIALIZE_ERROR);
    }
};
} // namespace MyKVRaft::rpc

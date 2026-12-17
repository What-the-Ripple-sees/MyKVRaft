#pragma once
#include "util/Buffer.h"
#include <cstdint>
#include <google/protobuf/message_lite.h>

namespace MyKVRaft::rpc {
enum class RpcError : uint32_t {
    OK, SERVICE_NOT_FOUND, METHOD_NOT_FOUND, SERIALIZE_ERROR, DESERIALIZE_ERROR,
    TIMEOUT, CONNECTION_CLOSED, CONNECTION_FAILED, INVALID_REQUEST, SERVER_ERROR,
    CANCELED, OVERLOADED
};
using Error = RpcError;
struct Method {
    uint16_t service, id;
    uint32_t key() const { return (uint32_t(service) << 16) | id; }
};
inline constexpr Method Vote{1,1}, Entries{1,2}, Snapshot{1,3};
inline constexpr Method Get{2,1}, Put{2,2}, Append{2,3}, Add{3,1}, Echo{3,2};

struct Frame {
    bool response = false;
    uint64_t id = 0;
    Method method{};
    Error error = Error::OK;
    std::string body;
};

struct RpcCodec {
    static constexpr size_t Header = 28, MaxBody = 16 * 1024 * 1024;
    enum Result { Incomplete, Invalid, Ready };
    static Result next(Buffer &input, Frame &frame);
    static std::string encode(const Frame &frame);
    static bool pack(const google::protobuf::MessageLite &msg, std::string &out) {
        return msg.ByteSizeLong() <= MaxBody && msg.SerializeToString(&out);
    }
};
} // namespace MyKVRaft::rpc

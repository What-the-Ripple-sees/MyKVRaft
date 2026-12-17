#include "rpc/RpcProtocol.h"

namespace MyKVRaft::rpc {
namespace {
// 帧头按网络字节序逐字节处理，避免未对齐访问和结构体填充。
void put(std::string &s, uint64_t n, int bytes) {
    while (bytes) s.push_back(static_cast<char>(n >> (8 * --bytes)));
}
uint64_t get(const char *s, int bytes) {
    uint64_t n = 0;
    while (bytes--) n = (n << 8) | static_cast<unsigned char>(*s++);
    return n;
}
constexpr uint32_t magic = 0x4d4b5250; // MKRP
}

std::string RpcCodec::encode(const Frame &f) {
    if (f.body.size() > MaxBody) return {};
    std::string wire;
    wire.reserve(Header + f.body.size());
    put(wire, magic, 4);
    put(wire, 1, 1);
    put(wire, f.response ? 2 : 1, 1);
    put(wire, 0, 2);
    put(wire, f.id, 8);
    put(wire, f.method.key(), 4);
    put(wire, static_cast<uint32_t>(f.error), 4);
    put(wire, f.body.size(), 4);
    wire.append(f.body);
    return wire;
}

RpcCodec::Result RpcCodec::next(Buffer &in, Frame &f) {
    if (in.readableBytes() < Header) return Incomplete;
    const char *p = in.peek();
    const auto status = get(p + 20, 4), len = get(p + 24, 4);
    if (get(p,4) != magic || p[4] != 1 || (p[5] != 1 && p[5] != 2) ||
        get(p + 6,2) || len > MaxBody || status > uint32_t(Error::OVERLOADED) ||
        (status && (p[5] == 1 || len))) return Invalid;
    // 半包不能提前消费，下一次读取时仍从帧头开始。
    if (in.readableBytes() - Header < len) return Incomplete;
    f.response = p[5] == 2;
    f.id = get(p + 8,8);
    f.method = {uint16_t(get(p + 16,2)), uint16_t(get(p + 18,2))};
    f.error = Error(status);
    f.body.assign(p + Header, len);
    in.retrieve(Header + len);
    return Ready;
}
} // namespace MyKVRaft::rpc

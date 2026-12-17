#include "kv/KvService.h"
#include <arpa/inet.h>
#include <charconv>
#include <iostream>
#include <stdexcept>

using namespace MyKVRaft;

namespace {
template<class T>
T number(const std::string &s) {
    T n{};
    auto end = s.data() + s.size();
    auto result = std::from_chars(s.data(), end, n);
    if (result.ec != std::errc() || result.ptr != end || n == 0)
        throw std::invalid_argument("expected a positive number");
    return n;
}

InetAddress address(const std::string &s) {
    auto split = s.find(':');
    std::string ip = s.substr(0, split);
    in_addr addr{};
    if (split == std::string::npos || inet_pton(AF_INET, ip.c_str(), &addr) != 1)
        throw std::invalid_argument("expected IPv4:port");
    return InetAddress(number<uint16_t>(s.substr(split+1)), ip);
}

int runNode(int argc, char **argv) {
    // 所有进程使用相同的地址列表，位置从 1 开始，作为稳定节点编号。
    auto id = number<raft::Id>(argv[2]);
    raft::Cluster config;
    for (int i = 3; i < argc; ++i) config.emplace(i-2, address(argv[i]));
    EventLoop loop;
    auto state = std::make_shared<kv::KvState>();
    auto node = std::make_shared<raft::RaftService>(&loop, id, config.at(id), state);
    if (!kv::KvService::bind(node)) return 1;
    node->start(config);
    loop.loop();
    return 0;
}

int runClient(const std::string &op, char **argv) {
    EventLoop loop;
    rpc::RpcClient client(&loop, address(argv[2]));
    kv::KvStub stub{client};
    int code = 1;
    bool sent = false;
    auto done = [&](rpc::RpcController ctl, mykvraft::kv::Reply reply) {
        if (ctl.error != rpc::Error::OK) std::cerr << ctl.message << '\n';
        else {
            std::cout << "RESULT " << mykvraft::kv::Result_Name(reply.result())
                      << " " << reply.value() << std::endl;
            if (reply.result() == mykvraft::kv::OK) code = 0;
        }
        loop.quit();
    };
    loop.runAfter(5000, [&] { std::cerr << "connection timeout\n"; loop.quit(); });
    client.connect([&](bool up) {
        if (!up || sent) return;
        sent = true;
        if (op == "get") {
            mykvraft::kv::GetRequest r;
            r.set_key(argv[3]);
            stub.get(r, done);
        } else {
            mykvraft::kv::WriteRequest r;
            r.set_key(argv[3]);
            r.set_value(argv[4]);
            r.set_client_id(number<uint64_t>(argv[5]));
            r.set_sequence(number<uint64_t>(argv[6]));
            if (op == "put") stub.put(r,done);
            else stub.append(r,done);
        }
    });
    loop.loop();
    return code;
}
}

int main(int argc, char **argv) {
    try {
        std::string op = argc > 1 ? argv[1] : "";
        if (op == "node" && argc >= 4) return runNode(argc,argv);
        if ((op == "get" && argc == 4) ||
            ((op == "put" || op == "append") && argc == 7)) return runClient(op,argv);
        std::cerr << "kv_demo node ID IP:PORT [IP:PORT ...]\n"
                  << "kv_demo get IP:PORT KEY\n"
                  << "kv_demo put|append IP:PORT KEY VALUE CLIENT_ID SEQUENCE\n";
    } catch (const std::exception &e) {
        std::cerr << e.what() << '\n';
    }
    return 2;
}

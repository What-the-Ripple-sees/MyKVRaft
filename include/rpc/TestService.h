#pragma once
#include "rpc/RpcClient.h"
#include "rpc/RpcServer.h"
#include "test_service.pb.h"

namespace MyKVRaft::rpc {
namespace test = mykvraft::test;
inline bool registerTestService(RpcDispatcher &d) {
    return d.bind<test::AddRequest, test::AddResponse>(Add, [](auto in, auto done) {
        test::AddResponse response;
        response.set_sum(int64_t(in.a()) + in.b());
        done(std::move(response));
    }) && d.bind<test::EchoRequest, test::EchoResponse>(Echo, [](auto in, auto done) {
        test::EchoResponse response;
        response.mutable_data()->swap(*in.mutable_data());
        done(std::move(response));
    });
}

struct TestStub {
    RpcClient &client;
    template<class F>
    uint64_t add(const test::AddRequest &r, F cb, uint32_t ms = 3000) {
        return client.asyncCall<test::AddResponse>(Add, r, std::move(cb), ms);
    }
    template<class F>
    uint64_t echo(const test::EchoRequest &r, F cb, uint32_t ms = 3000) {
        return client.asyncCall<test::EchoResponse>(Echo, r, std::move(cb), ms);
    }
};
} // namespace MyKVRaft::rpc

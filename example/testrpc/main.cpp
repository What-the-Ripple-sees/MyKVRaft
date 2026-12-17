#include "rpc/TestService.h"
#include <iostream>
using namespace MyKVRaft;
using namespace MyKVRaft::rpc;

int main() {
    EventLoop loop;
    RpcServer server(&loop, InetAddress(0));
    if (!registerTestService(server.dispatcher())) return 1;
    server.start();
    RpcClient client(&loop, InetAddress(server.port()));
    TestStub stub{client};
    int passed = 0;
    loop.runAfter(5000, [&] { loop.quit(); });
    client.connect([&](bool up) {
        if (!up) return;
        test::AddRequest req;
        req.set_a(10);
        req.set_b(20);
        stub.add(req, [&](auto ctl, auto result) {
            if (ctl.error == Error::OK && result.sum() == 30) {
                std::cout << "Add(10, 20) = " << result.sum() << '\n';
                if (++passed == 2) loop.quit();
            }
        });
        test::EchoRequest echo;
        echo.set_data("a\0b", 3);
        stub.echo(echo, [&](auto ctl, auto result) {
            if (ctl.error == Error::OK && result.data() == std::string("a\0b", 3)) {
                std::cout << "Echo: " << result.data().size() << " bytes\n";
                if (++passed == 2) loop.quit();
            }
        });
    });
    loop.loop();
    return passed == 2 ? 0 : 1;
}

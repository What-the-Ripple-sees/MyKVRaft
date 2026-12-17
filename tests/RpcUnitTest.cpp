#include "rpc/TestService.h"
#include "raft.pb.h"
#undef NDEBUG
#include <cassert>
#include <limits>
using namespace MyKVRaft;
using namespace MyKVRaft::rpc;

template<class T>
T roundTrip(const T &src) {
    T parsed;
    std::string bytes;
    assert(RpcCodec::pack(src, bytes));
    assert(parsed.ParseFromArray(bytes.data(), int(bytes.size())));
    return parsed;
}

void messages() {
    test::AddRequest add;
    add.set_a(INT32_MIN);
    add.set_b(INT32_MAX);
    auto value = roundTrip(add);
    assert(value.a() == INT32_MIN && value.b() == INT32_MAX);
    test::EchoRequest echo;
    assert(roundTrip(echo).data().empty());
    echo.set_data("a\0b", 3);
    assert(roundTrip(echo).data() == echo.data());

    // 模拟新版本新增字段 2，旧版解析后仍保留未知字段。
    std::string newer = echo.SerializeAsString() + "\x10\x07";
    assert(echo.ParseFromString(newer));
    auto old = roundTrip(echo);
    auto &fields = old.GetReflection()->GetUnknownFields(old);
    assert(fields.field_count() == 1 && fields.field(0).number() == 2);
    assert(fields.field(0).varint() == 7);
    mykvraft::raft::AppendRequest batch;
    batch.add_entries()->set_command("x\0",2);
    assert(roundTrip(batch).entries(0).command().size() == 2);
}

void codec() {
    Frame f{false,0x0102030405060708ULL, Echo, Error::OK, std::string("a\0b",3)};
    auto bytes = RpcCodec::encode(f);
    assert(bytes.size() == 31 && bytes[8] == 1 && bytes[15] == 8 && bytes[27] == 3);
    Buffer b;
    Frame out;
    for (size_t i = 0; i + 1 < bytes.size(); ++i) {
        b.append(bytes.data()+i,1);
        assert(RpcCodec::next(b,out) == RpcCodec::Incomplete && b.readableBytes() == i+1);
    }
    b.append(&bytes.back(),1);
    b.append(bytes.data(),bytes.size());
    b.append(bytes.data(),10);
    for (int i=0; i<2; ++i) {
        assert(RpcCodec::next(b,out)==RpcCodec::Ready);
        assert(out.body == f.body && out.id == f.id && out.method.key() == Echo.key());
    }
    assert(RpcCodec::next(b,out)==RpcCodec::Incomplete && b.readableBytes()==10);
    for (int pos : {0,4,5,6,20,24}) {
        b.retrieveAll();
        auto bad = bytes;
        bad[pos] = char(0xff);
        b.append(bad.data(),bad.size());
        assert(RpcCodec::next(b,out)==RpcCodec::Invalid);
    }
    for (size_t n : {size_t(0),RpcCodec::MaxBody}) {
        b.retrieveAll();
        f.body.resize(n);
        auto wire=RpcCodec::encode(f);
        b.append(wire.data(),wire.size());
        assert(RpcCodec::next(b,out)==RpcCodec::Ready && out.body==f.body);
    }
    f.body.push_back('x');
    assert(RpcCodec::encode(f).empty());
}

void dispatch() {
    RpcDispatcher d;
    assert(registerTestService(d) && !registerTestService(d));
    Frame reply;
    int count=0;
    auto invoke=[&](Method m,std::string input,Error expected) {
        int before=count;
        d.dispatch({false,1,m,Error::OK,input},[&](Frame r){reply=std::move(r); ++count;});
        assert(count==before+1 && reply.error==expected && reply.response);
    };
    invoke({5,1},"",Error::SERVICE_NOT_FOUND);
    invoke({3,9},"",Error::METHOD_NOT_FOUND);
    invoke(Echo,"\x0a\x05x",Error::DESERIALIZE_ERROR);
    test::AddRequest in;
    in.set_a(INT32_MAX);
    in.set_b(1);
    invoke(Add,in.SerializeAsString(),Error::OK);
    test::AddResponse out;
    assert(out.ParseFromString(reply.body) && out.sum()==int64_t(INT32_MAX)+1);
    invoke(Echo,"",Error::OK);
    assert(reply.body.empty());
}

int main(int argc,char **argv) {
    assert(argc==2);
    std::string which=argv[1];
    if (which=="messages") messages();
    else if (which=="codec") codec();
    else dispatch();
}

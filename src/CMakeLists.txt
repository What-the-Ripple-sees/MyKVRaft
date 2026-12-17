file(GLOB NET_SRC net/*.cpp util/*.cpp)
add_library(mynet SHARED ${NET_SRC})
target_link_libraries(mynet PUBLIC Threads::Threads)

add_library(myrpc STATIC rpc/RpcWorkerPool.cpp rpc/RpcProtocol.cpp rpc/RpcClient.cpp rpc/RpcServer.cpp)
target_link_libraries(myrpc PUBLIC mynet myproto)

add_library(myraft STATIC raft/RaftService.cpp raft/RaftThread.cpp raft/Replication.cpp raft/Snapshot.cpp)
target_link_libraries(myraft PUBLIC myrpc)

add_library(mykv STATIC kv/KvService.cpp)
target_link_libraries(mykv PUBLIC myraft)

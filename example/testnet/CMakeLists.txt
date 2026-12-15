add_executable(testnet testServer.cpp)
target_link_libraries(testnet PRIVATE mynet)